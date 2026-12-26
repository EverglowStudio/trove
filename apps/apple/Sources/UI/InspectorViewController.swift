import UIKit

/// Pure UIKit Right Inspector & Action Bar scoped to a single View Pane.
/// Strictly renders Rust `InspectorSnapshot` and `ActionCenterSnapshot` and dispatches
/// typed `InspectorIntent` / `ActionIntent` commands without maintaining local business truth.
@MainActor
final class InspectorViewController: UIViewController {
    let host: UiHostController
    let paneId: String

    /// Invoked when the user taps Preview or a member row to open media.
    var onOpenMember: ((InspectorMemberSummary) -> Void)?
    /// Invoked when the user triggers Reload after an OCC conflict prompt.
    var onReloadRequested: (() -> Void)?

    private var inspectorToken: UUID?
    private var writeRejectedToken: UUID?
    private var actionToken: UUID?
    private var conflictToken: UUID?

    private(set) var currentSnapshot: InspectorSnapshot = .init()
    private(set) var currentActionCenter: ActionCenterSnapshot = .init()
    private(set) var activeConflict: ConflictRequiresReloadFact?
    private(set) var inFlightUndoOriginalCommandId: String?
    private(set) var inFlightUndoNewCommandId: String?
    /// Exact newly added/updated member/file IDs highlighted when inspecting a D06 batch view row.
    var highlightedMemberIds: Set<String> = [] {
        didSet {
            if highlightedMemberIds != oldValue, let detail = currentSnapshot.detail {
                renderMembers(detail.members)
            }
        }
    }

    private let scrollView = UIScrollView()
    private let contentStack = UIStackView()

    // Status & banners
    private let emptyLabel = UILabel()
    private let bannerContainer = UIView()
    private let bannerLabel = UILabel()

    // Header
    private let titleLabel = UILabel()
    private let metaLabel = UILabel()
    private let lockedBadgeLabel = UILabel()

    // Multi-Work Disambiguation Picker (A07)
    private let disambiguationCard = UIView()
    private let disambiguationTitle = UILabel()
    private let disambiguationButtonsStack = UIStackView()

    // Rating control (A06)
    private let ratingSection = UIView()
    private let ratingHeaderLabel = UILabel()
    private let ratingValueLabel = UILabel()
    private let starsStack = UIStackView()
    private var starButtons: [UIButton] = []
    private let clearRatingButton = UIButton(type: .system)
    private let ratingBlockedLabel = UILabel()
    #if TROVE_UI_SMOKE
    private let reconcileButton = UIButton(type: .system)

    private var unknownRatingID: String? {
        guard currentActionCenter.unresolvedCount == 1,
              let work = resolvedWorkIdForWrite,
              let id = currentActionCenter.activeByEntity[work],
              let command = currentActionCenter.commands[id],
              command.commandId == id, command.targetEntityId == work,
              command.actionKey == "work.rate", command.idempotentReconcilable,
              case .unknownAwaitingReconcile = command.status else { return nil }
        return id
    }

    private func refreshReconcileButton() {
        reconcileButton.isHidden = unknownRatingID == nil
        reconcileButton.accessibilityIdentifier = unknownRatingID.map { "trove.smoke.reconcile.\($0)" }
    }

    @objc private func reconcileRating() {
        guard let id = unknownRatingID else { return }
        Task { @MainActor [weak self] in
            guard let self, self.unknownRatingID == id else { return }
            _ = await self.host.dispatchAction(.reconcilePending)
        }
    }
    #endif

    // Metadata fields, relations & members
    private let fieldsStack = UIStackView()
    private let relationsStack = UIStackView()
    private let membersStack = UIStackView()

    // Undo toast & Conflict prompt (fixed bottom bar)
    private let feedbackBar = UIStackView()
    private let undoRow = UIView()
    private let undoLabel = UILabel()
    private let undoButton = UIButton(type: .system)
    private let conflictRow = UIView()
    private let conflictLabel = UILabel()
    private let conflictReloadButton = UIButton(type: .system)

    init(host: UiHostController, paneId: String) {
        self.host = host
        self.paneId = paneId
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        let host = self.host
        let paneId = self.paneId
        let iTok = inspectorToken
        let wrTok = writeRejectedToken
        let aTok = actionToken
        let cTok = conflictToken
        Task { @MainActor in
            if let iTok { host.removeInspectorObserver(paneId: paneId, token: iTok) }
            if let wrTok { host.removeInspectorWriteRejectedObserver(paneId: paneId, token: wrTok) }
            if let aTok { host.removeActionCenterObserver(aTok) }
            if let cTok { host.removeConflictObserver(cTok) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .secondarySystemBackground
        view.accessibilityIdentifier = "trove.inspector.\(paneId)"

        buildHierarchy()

        _ = try? host.ensureInspectorSession(paneId: paneId)
        inspectorToken = host.observeInspector(paneId: paneId) { [weak self] snapshot in
            self?.applyInspectorSnapshot(snapshot)
        }
        writeRejectedToken = host.observeInspectorWriteRejected(paneId: paneId) { [weak self] _, reason in
            guard let self else { return }
            self.ratingBlockedLabel.isHidden = false
            self.ratingBlockedLabel.text = reason
        }
        actionToken = host.observeActionCenter { [weak self] snapshot in
            self?.applyActionCenterSnapshot(snapshot)
        }
        conflictToken = host.observeConflict { [weak self] fact in
            self?.applyConflict(fact)
        }
    }

    // MARK: - Public Inspection / Programmatic Controls (Also Used by Keyboard & Tests)

    var isRatingInteractive: Bool {
        currentSnapshot.canRate && resolvedWorkIdForWrite != nil
    }

    /// Reads the authoritative Rust-resolved Work ID from `InspectorSnapshot` (3A-P0-7 & 3A-P1-10).
    var resolvedWorkIdForWrite: String? {
        currentSnapshot.resolvedWorkId
    }

    var resolvedArtifactIdForWrite: String? {
        currentSnapshot.resolvedArtifactId
    }

    var resolvedBindingIdForWrite: String? {
        currentSnapshot.resolvedBindingId
    }

    var isDisambiguationPending: Bool {
        if case let .ambiguousMultiWork(_, _, chosenWorkId, _, _) = currentSnapshot.detail?.disambiguation {
            return chosenWorkId == nil
        }
        return false
    }

    var displayedRatingStatusText: String {
        ratingValueLabel.text ?? ""
    }

    var isDisambiguationPickerVisible: Bool {
        !disambiguationCard.isHidden
    }

    var isOrphanPreviewBannerVisible: Bool {
        guard let detail = currentSnapshot.detail else { return false }
        if case .orphanFile = detail.disambiguation {
            return !bannerContainer.isHidden
        }
        return false
    }

    var isUndoToastVisible: Bool {
        !undoRow.isHidden
    }

    var isUndoButtonEnabled: Bool {
        undoButton.isEnabled && !undoRow.isHidden
    }

    var isConflictPromptVisible: Bool {
        !conflictRow.isHidden
    }

    /// Triggers rating `1..=5` stars or `0` (clear) strictly through Rust `InspectorIntent.prepareWriteAction` (3A-P0-7).
    @discardableResult
    func dispatchRating(stars: UInt8) -> Bool {
        guard isRatingInteractive else {
            return false
        }
        let targetStars: UInt8? = (stars == 0) ? nil : stars
        Task { @MainActor in
            await host.requestInspectorRating(paneId: paneId, stars: targetStars)
        }
        return true
    }

    func selectDisambiguatedWork(workId: String) {
        Task { @MainActor in
            _ = await host.dispatchInspector(paneId: paneId, .selectDisambiguatedWork(workId: workId))
        }
    }

    /// Active undo token gated on `ActionCenter.latestUndo` and filtered by Rust `InspectorSession` (P1-7 / Sink 9a).
    private var activeUndoToken: UndoToken? {
        guard let latest = currentActionCenter.latestUndo,
              !currentSnapshot.consumedUndoCommandIds.contains(latest.originalCommandId)
        else { return nil }
        if let rustToken = currentSnapshot.activeUndoToken,
           rustToken.originalCommandId == latest.originalCommandId
        {
            return rustToken
        }
        return latest
    }

    @discardableResult
    func triggerUndo() -> Bool {
        guard let token = activeUndoToken,
              inFlightUndoOriginalCommandId == nil
        else { return false }
        let cmdId = UUIDv7.generate()
        inFlightUndoOriginalCommandId = token.originalCommandId
        inFlightUndoNewCommandId = cmdId
        undoButton.isEnabled = false
        undoButton.alpha = 0.45
        Task { @MainActor [weak self] in
            await self?.executeUndo(token: token, newCommandId: cmdId)
        }
        return true
    }

    /// Awaited Undo trigger ensuring the token stays disabled while Pending/Queued and is consumed once terminal (A06 / P1-7 / Sink 9a).
    @discardableResult
    func triggerUndoAndAwait() async -> Bool {
        guard let token = activeUndoToken,
              inFlightUndoOriginalCommandId == nil
        else { return false }
        let cmdId = UUIDv7.generate()
        inFlightUndoOriginalCommandId = token.originalCommandId
        inFlightUndoNewCommandId = cmdId
        undoButton.isEnabled = false
        undoButton.alpha = 0.45
        return await executeUndo(token: token, newCommandId: cmdId)
    }

    @discardableResult
    private func executeUndo(token: UndoToken, newCommandId: String) async -> Bool {
        let updated = await host.dispatchAction(.dispatchUndo(newCommandId: newCommandId, undoToken: token))
        let snap = updated ?? currentActionCenter
        applyActionCenterSnapshot(snap)

        // P1-7: Real Rust `ActionCenter.dispatchUndo` enqueues async work and returns a Pending/Queued snapshot
        // while keeping `latestUndo` populated until terminal receipt! Keep `inFlightUndoOriginalCommandId` armed
        // (and `undoButton` disabled!) until a subsequent terminal snapshot clears/settles the Undo command.
        if let record = snap.commands[newCommandId], !record.status.isTerminal {
            return true
        }

        let stillHasSameToken = snap.latestUndo?.originalCommandId == token.originalCommandId
        if inFlightUndoOriginalCommandId == token.originalCommandId {
            inFlightUndoOriginalCommandId = nil
            inFlightUndoNewCommandId = nil
        }
        let succeeded = {
            if let record = snap.commands[newCommandId], case .succeeded = record.status { return true }
            return false
        }()
        if !stillHasSameToken || succeeded {
            if let nextInspector = await host.dispatchInspector(
                paneId: paneId,
                .markUndoConsumed(originalCommandId: token.originalCommandId)
            ) {
                currentSnapshot = nextInspector
            }
            refreshUndoBar()
            return true
        }
        refreshUndoBar()
        return false
    }

    // MARK: - UI Construction

    private func buildHierarchy() {
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        scrollView.alwaysBounceVertical = true
        view.addSubview(scrollView)

        contentStack.axis = .vertical
        contentStack.spacing = 12
        contentStack.layoutMargins = UIEdgeInsets(top: 12, left: 12, bottom: 12, right: 12)
        contentStack.isLayoutMarginsRelativeArrangement = true
        contentStack.translatesAutoresizingMaskIntoConstraints = false
        scrollView.addSubview(contentStack)

        emptyLabel.text = "Select an item to inspect"
        emptyLabel.font = .systemFont(ofSize: 13)
        emptyLabel.textColor = .secondaryLabel
        emptyLabel.textAlignment = .center
        emptyLabel.numberOfLines = 0
        emptyLabel.accessibilityIdentifier = "trove.inspector.empty"

        bannerContainer.layer.cornerRadius = 8
        bannerContainer.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
        bannerContainer.isHidden = true
        bannerContainer.accessibilityIdentifier = "trove.inspector.banner"
        bannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        bannerLabel.textColor = .systemOrange
        bannerLabel.numberOfLines = 0
        bannerLabel.translatesAutoresizingMaskIntoConstraints = false
        bannerContainer.addSubview(bannerLabel)
        NSLayoutConstraint.activate([
            bannerLabel.topAnchor.constraint(equalTo: bannerContainer.topAnchor, constant: 8),
            bannerLabel.bottomAnchor.constraint(equalTo: bannerContainer.bottomAnchor, constant: -8),
            bannerLabel.leadingAnchor.constraint(equalTo: bannerContainer.leadingAnchor, constant: 10),
            bannerLabel.trailingAnchor.constraint(equalTo: bannerContainer.trailingAnchor, constant: -10),
        ])

        titleLabel.font = .systemFont(ofSize: 15, weight: .semibold)
        titleLabel.textColor = .label
        titleLabel.numberOfLines = 3
        titleLabel.accessibilityIdentifier = "trove.inspector.title"

        metaLabel.font = .systemFont(ofSize: 12)
        metaLabel.textColor = .secondaryLabel
        metaLabel.numberOfLines = 2
        metaLabel.accessibilityIdentifier = "trove.inspector.meta"

        lockedBadgeLabel.font = .systemFont(ofSize: 11, weight: .medium)
        lockedBadgeLabel.textColor = .systemPurple
        lockedBadgeLabel.numberOfLines = 2
        lockedBadgeLabel.isHidden = true
        lockedBadgeLabel.accessibilityIdentifier = "trove.inspector.locked-fields"

        // Multi-Work Disambiguation Picker Card
        disambiguationCard.layer.cornerRadius = 8
        disambiguationCard.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.14)
        disambiguationCard.layer.borderWidth = 1
        disambiguationCard.layer.borderColor = UIColor.systemYellow.withAlphaComponent(0.45).cgColor
        disambiguationCard.isHidden = true
        disambiguationCard.accessibilityIdentifier = "trove.inspector.disambiguation"

        disambiguationTitle.font = .systemFont(ofSize: 12, weight: .semibold)
        disambiguationTitle.textColor = .label
        disambiguationTitle.numberOfLines = 0
        disambiguationTitle.text = "Multiple Works match this file. Choose a Work before rating or editing:"

        disambiguationButtonsStack.axis = .vertical
        disambiguationButtonsStack.spacing = 6

        let disambigInner = UIStackView(arrangedSubviews: [disambiguationTitle, disambiguationButtonsStack])
        disambigInner.axis = .vertical
        disambigInner.spacing = 8
        disambigInner.translatesAutoresizingMaskIntoConstraints = false
        disambiguationCard.addSubview(disambigInner)
        NSLayoutConstraint.activate([
            disambigInner.topAnchor.constraint(equalTo: disambiguationCard.topAnchor, constant: 10),
            disambigInner.bottomAnchor.constraint(equalTo: disambiguationCard.bottomAnchor, constant: -10),
            disambigInner.leadingAnchor.constraint(equalTo: disambiguationCard.leadingAnchor, constant: 10),
            disambigInner.trailingAnchor.constraint(equalTo: disambiguationCard.trailingAnchor, constant: -10),
        ])

        // Rating Section
        ratingSection.layer.cornerRadius = 8
        ratingSection.backgroundColor = .tertiarySystemBackground
        ratingSection.accessibilityIdentifier = "trove.inspector.rating-section"

        ratingHeaderLabel.text = "Rating"
        ratingHeaderLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        ratingHeaderLabel.textColor = .secondaryLabel

        ratingValueLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .medium)
        ratingValueLabel.textColor = .label
        ratingValueLabel.accessibilityIdentifier = "trove.inspector.rating-value"

        let ratingHeaderRow = UIStackView(arrangedSubviews: [ratingHeaderLabel, UIView(), ratingValueLabel])
        ratingHeaderRow.axis = .horizontal
        ratingHeaderRow.alignment = .center

        starsStack.axis = .horizontal
        starsStack.spacing = 4
        starsStack.alignment = .center

        for star in 1...5 {
            let button = UIButton(type: .system)
            button.tag = star
            button.setImage(UIImage(systemName: "star"), for: .normal)
            button.tintColor = .systemYellow
            button.accessibilityIdentifier = "trove.inspector.star.\(star)"
            button.accessibilityLabel = "Rate \(star) stars"
            button.addTarget(self, action: #selector(handleStarTapped(_:)), for: .touchUpInside)
            button.widthAnchor.constraint(equalToConstant: 28).isActive = true
            button.heightAnchor.constraint(equalToConstant: 28).isActive = true
            starButtons.append(button)
            starsStack.addArrangedSubview(button)
        }

        clearRatingButton.setTitle("Clear", for: .normal)
        clearRatingButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .medium)
        clearRatingButton.accessibilityIdentifier = "trove.inspector.rating-clear"
        clearRatingButton.addTarget(self, action: #selector(handleClearRatingTapped), for: .touchUpInside)
        starsStack.addArrangedSubview(clearRatingButton)

        ratingBlockedLabel.font = .systemFont(ofSize: 11)
        ratingBlockedLabel.textColor = .secondaryLabel
        ratingBlockedLabel.numberOfLines = 0
        ratingBlockedLabel.isHidden = true
        ratingBlockedLabel.accessibilityIdentifier = "trove.inspector.rating-blocked"

        let ratingInner = UIStackView(arrangedSubviews: [ratingHeaderRow, starsStack, ratingBlockedLabel])
        #if TROVE_UI_SMOKE
        reconcileButton.setTitle("Reconcile rating", for: .normal)
        reconcileButton.addTarget(self, action: #selector(reconcileRating), for: .touchUpInside)
        ratingInner.addArrangedSubview(reconcileButton)
        refreshReconcileButton()
        #endif
        ratingInner.axis = .vertical
        ratingInner.spacing = 6
        ratingInner.translatesAutoresizingMaskIntoConstraints = false
        ratingSection.addSubview(ratingInner)
        NSLayoutConstraint.activate([
            ratingInner.topAnchor.constraint(equalTo: ratingSection.topAnchor, constant: 8),
            ratingInner.bottomAnchor.constraint(equalTo: ratingSection.bottomAnchor, constant: -8),
            ratingInner.leadingAnchor.constraint(equalTo: ratingSection.leadingAnchor, constant: 10),
            ratingInner.trailingAnchor.constraint(equalTo: ratingSection.trailingAnchor, constant: -10),
        ])

        fieldsStack.axis = .vertical
        fieldsStack.spacing = 6
        relationsStack.axis = .vertical
        relationsStack.spacing = 4
        membersStack.axis = .vertical
        membersStack.spacing = 4

        for subview in [
            emptyLabel,
            bannerContainer,
            titleLabel,
            metaLabel,
            lockedBadgeLabel,
            disambiguationCard,
            ratingSection,
            fieldsStack,
            relationsStack,
            membersStack,
        ] {
            contentStack.addArrangedSubview(subview)
        }

        // Fixed bottom feedback bar for Undo toast & Conflict prompt.
        feedbackBar.axis = .vertical
        feedbackBar.spacing = 6
        feedbackBar.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(feedbackBar)

        configureUndoRow()
        configureConflictRow()
        feedbackBar.addArrangedSubview(undoRow)
        feedbackBar.addArrangedSubview(conflictRow)

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.topAnchor),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: feedbackBar.topAnchor),

            contentStack.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor),
            contentStack.leadingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.leadingAnchor),
            contentStack.trailingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.trailingAnchor),
            contentStack.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor),
            contentStack.widthAnchor.constraint(equalTo: scrollView.frameLayoutGuide.widthAnchor),

            feedbackBar.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 8),
            feedbackBar.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -8),
            feedbackBar.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -8),
        ])
    }

    private func configureUndoRow() {
        undoRow.layer.cornerRadius = 8
        undoRow.backgroundColor = .label
        undoRow.isHidden = true
        undoRow.accessibilityIdentifier = "trove.inspector.undo-toast"

        undoLabel.font = .systemFont(ofSize: 12, weight: .medium)
        undoLabel.textColor = .systemBackground
        undoLabel.text = "Rating saved"
        undoLabel.translatesAutoresizingMaskIntoConstraints = false

        undoButton.setTitle("Undo", for: .normal)
        undoButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .semibold)
        undoButton.tintColor = .systemYellow
        undoButton.accessibilityIdentifier = "trove.inspector.undo-button"
        undoButton.addTarget(self, action: #selector(handleUndoTapped), for: .touchUpInside)
        undoButton.translatesAutoresizingMaskIntoConstraints = false

        undoRow.addSubview(undoLabel)
        undoRow.addSubview(undoButton)
        NSLayoutConstraint.activate([
            undoLabel.leadingAnchor.constraint(equalTo: undoRow.leadingAnchor, constant: 10),
            undoLabel.topAnchor.constraint(equalTo: undoRow.topAnchor, constant: 8),
            undoLabel.bottomAnchor.constraint(equalTo: undoRow.bottomAnchor, constant: -8),
            undoButton.trailingAnchor.constraint(equalTo: undoRow.trailingAnchor, constant: -10),
            undoButton.centerYAnchor.constraint(equalTo: undoRow.centerYAnchor),
            undoLabel.trailingAnchor.constraint(lessThanOrEqualTo: undoButton.leadingAnchor, constant: -8),
        ])
    }

    private func configureConflictRow() {
        conflictRow.layer.cornerRadius = 8
        conflictRow.backgroundColor = UIColor.systemRed.withAlphaComponent(0.16)
        conflictRow.layer.borderWidth = 1
        conflictRow.layer.borderColor = UIColor.systemRed.withAlphaComponent(0.5).cgColor
        conflictRow.isHidden = true
        conflictRow.accessibilityIdentifier = "trove.inspector.conflict-banner"

        conflictLabel.font = .systemFont(ofSize: 12, weight: .medium)
        conflictLabel.textColor = .systemRed
        conflictLabel.numberOfLines = 0
        conflictLabel.translatesAutoresizingMaskIntoConstraints = false

        conflictReloadButton.setTitle("Reload", for: .normal)
        conflictReloadButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .semibold)
        conflictReloadButton.tintColor = .systemRed
        conflictReloadButton.accessibilityIdentifier = "trove.inspector.conflict-reload"
        conflictReloadButton.addTarget(self, action: #selector(handleConflictReloadTapped), for: .touchUpInside)
        conflictReloadButton.translatesAutoresizingMaskIntoConstraints = false

        conflictRow.addSubview(conflictLabel)
        conflictRow.addSubview(conflictReloadButton)
        NSLayoutConstraint.activate([
            conflictLabel.leadingAnchor.constraint(equalTo: conflictRow.leadingAnchor, constant: 10),
            conflictLabel.topAnchor.constraint(equalTo: conflictRow.topAnchor, constant: 8),
            conflictLabel.bottomAnchor.constraint(equalTo: conflictRow.bottomAnchor, constant: -8),
            conflictReloadButton.trailingAnchor.constraint(equalTo: conflictRow.trailingAnchor, constant: -10),
            conflictReloadButton.centerYAnchor.constraint(equalTo: conflictRow.centerYAnchor),
            conflictLabel.trailingAnchor.constraint(lessThanOrEqualTo: conflictReloadButton.leadingAnchor, constant: -8),
        ])
    }

    // MARK: - Snapshot Application

    private func applyInspectorSnapshot(_ snapshot: InspectorSnapshot) {
        currentSnapshot = snapshot
        refreshUndoBar()

        switch snapshot.phase {
        case .empty:
            showDetailViews(false)
            emptyLabel.isHidden = false
            emptyLabel.text = "Select an item to inspect"
            bannerContainer.isHidden = true
            return
        case .loading:
            showDetailViews(false)
            emptyLabel.isHidden = false
            emptyLabel.text = "Loading details…"
            bannerContainer.isHidden = true
            return
        case .permissionDenied:
            showDetailViews(false)
            emptyLabel.isHidden = false
            emptyLabel.text = "Permission denied"
            bannerContainer.isHidden = true
            return
        case let .error(err):
            showDetailViews(false)
            emptyLabel.isHidden = false
            emptyLabel.text = "Inspector error: \(err.message)"
            bannerContainer.isHidden = true
            return
        case .closed:
            showDetailViews(false)
            emptyLabel.isHidden = false
            emptyLabel.text = "Inspector closed"
            bannerContainer.isHidden = true
            return
        case .ready:
            break
        }

        guard let detail = snapshot.detail else {
            showDetailViews(false)
            emptyLabel.isHidden = false
            return
        }

        emptyLabel.isHidden = true
        showDetailViews(true)

        titleLabel.text = detail.title
        var metaParts: [String] = []
        if let provider = detail.sourceProvider, !provider.isEmpty {
            metaParts.append("Source: \(provider)")
        }
        metaParts.append("\(detail.mediaCount) media")
        metaLabel.text = metaParts.joined(separator: " • ")

        if detail.lockedFields.isEmpty {
            lockedBadgeLabel.isHidden = true
        } else {
            lockedBadgeLabel.isHidden = false
            lockedBadgeLabel.text = "Locked fields: \(detail.lockedFields.joined(separator: ", "))"
        }

        renderDisambiguationAndBanner(detail: detail, snapshot: snapshot)
        renderRating(detail: detail, snapshot: snapshot)
        renderFields(detail.fields)
        renderRelations(detail.relations)
        renderMembers(detail.members)
    }

    private func showDetailViews(_ visible: Bool) {
        titleLabel.isHidden = !visible
        metaLabel.isHidden = !visible
        ratingSection.isHidden = !visible
        fieldsStack.isHidden = !visible
        relationsStack.isHidden = !visible
        membersStack.isHidden = !visible
        if !visible {
            lockedBadgeLabel.isHidden = true
            disambiguationCard.isHidden = true
        }
    }

    private func renderDisambiguationAndBanner(detail: InspectorDetail, snapshot: InspectorSnapshot) {
        disambiguationButtonsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }

        switch detail.disambiguation {
        case .orphanFile:
            disambiguationCard.isHidden = true
            bannerContainer.isHidden = false
            bannerLabel.text = "Preview-only file: not attached to a Work. Catalog writes and ratings are disabled."

        case .nonMediaEntity:
            disambiguationCard.isHidden = true
            bannerContainer.isHidden = false
            bannerLabel.text = "Catalog entry without direct media preview."

        case let .ambiguousMultiWork(_, candidates, chosenWorkId, _, _):
            bannerContainer.isHidden = true
            disambiguationCard.isHidden = false
            for candidate in candidates {
                let isChosen = candidate.workId == chosenWorkId
                var config = isChosen ? UIButton.Configuration.filled() : UIButton.Configuration.tinted()
                config.title = candidate.workTitle
                config.subtitle = candidate.rating100.map { Self.describeRating($0) } ?? "Unrated"
                config.contentInsets = NSDirectionalEdgeInsets(top: 6, leading: 10, bottom: 6, trailing: 10)
                let btn = UIButton(configuration: config)
                btn.contentHorizontalAlignment = .leading
                btn.accessibilityIdentifier = "trove.inspector.disambig.\(candidate.workId)"
                let workId = candidate.workId
                btn.addAction(UIAction { [weak self] _ in
                    self?.selectDisambiguatedWork(workId: workId)
                }, for: .touchUpInside)
                disambiguationButtonsStack.addArrangedSubview(btn)
            }

        case .singleWork, .none:
            disambiguationCard.isHidden = true
            bannerContainer.isHidden = true
        }
    }

    private func renderRating(detail: InspectorDetail, snapshot: InspectorSnapshot) {
        #if TROVE_UI_SMOKE
        refreshReconcileButton()
        #endif
        let rating = detail.rating100
        ratingValueLabel.text = Self.describeRating(rating)

        let filledStars: Int
        if let r = rating, r > 0 {
            filledStars = min(5, max(0, Int((r + 10) / 20)))
        } else {
            filledStars = 0
        }

        let interactive = isRatingInteractive
        for (idx, button) in starButtons.enumerated() {
            let starNum = idx + 1
            let symbol = starNum <= filledStars ? "star.fill" : "star"
            button.setImage(UIImage(systemName: symbol), for: .normal)
            button.isEnabled = interactive
            button.alpha = interactive ? 1.0 : 0.45
        }
        clearRatingButton.isEnabled = interactive && rating != nil
        clearRatingButton.alpha = clearRatingButton.isEnabled ? 1.0 : 0.45

        if !interactive {
            ratingBlockedLabel.isHidden = false
            ratingBlockedLabel.text = Self.humanReason(snapshot.ratingDisabledReason, disambiguation: detail.disambiguation)
        } else if detail.lockedFields.contains("rating") {
            ratingBlockedLabel.isHidden = false
            ratingBlockedLabel.text = "Rating field is locked by metadata rules."
        } else {
            ratingBlockedLabel.isHidden = true
        }
    }

    private func renderFields(_ fields: [RowFieldValue]) {
        fieldsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        for field in fields where field.key != "work.rating100" {
            let keyLabel = UILabel()
            keyLabel.text = field.key
            keyLabel.font = .systemFont(ofSize: 11, weight: .semibold)
            keyLabel.textColor = .secondaryLabel

            let valLabel = UILabel()
            valLabel.text = field.value.formattedShort
            valLabel.font = .systemFont(ofSize: 12)
            valLabel.textColor = .label
            valLabel.numberOfLines = 0

            let row = UIStackView(arrangedSubviews: [keyLabel, valLabel])
            row.axis = .vertical
            row.spacing = 2
            fieldsStack.addArrangedSubview(row)
        }
    }

    private func renderRelations(_ relations: [InspectorRelation]) {
        relationsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        guard !relations.isEmpty else { return }
        let header = UILabel()
        header.text = "Relations"
        header.font = .systemFont(ofSize: 12, weight: .semibold)
        header.textColor = .secondaryLabel
        relationsStack.addArrangedSubview(header)
        for rel in relations {
            let label = UILabel()
            label.text = "\(rel.relation): \(rel.label)"
            label.font = .systemFont(ofSize: 12)
            label.textColor = .label
            label.numberOfLines = 0
            relationsStack.addArrangedSubview(label)
        }
    }

    private func renderMembers(_ members: [InspectorMemberSummary]) {
        membersStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        guard !members.isEmpty else { return }
        let header = UILabel()
        header.text = "Members (\(members.count))"
        header.font = .systemFont(ofSize: 12, weight: .semibold)
        header.textColor = .secondaryLabel
        membersStack.addArrangedSubview(header)

        for member in members {
            let isBatchHighlighted = highlightedMemberIds.contains(member.fileId)
                || highlightedMemberIds.contains(member.bindingId)
            var config = isBatchHighlighted ? UIButton.Configuration.tinted() : UIButton.Configuration.plain()
            config.title = isBatchHighlighted ? "\(member.title)  •  New in batch" : member.title
            config.subtitle = isDisambiguationPending
                ? "\(member.mediaKind.rawValue.uppercased()) — Select Work above first"
                : member.mediaKind.rawValue.uppercased()
            config.contentInsets = NSDirectionalEdgeInsets(top: 4, leading: 6, bottom: 4, trailing: 6)
            let btn = UIButton(configuration: config)
            btn.contentHorizontalAlignment = UIControl.ContentHorizontalAlignment.leading
            btn.isEnabled = !isDisambiguationPending
            btn.accessibilityIdentifier = isBatchHighlighted
                ? "trove.inspector.member.highlighted.\(member.fileId)"
                : "trove.inspector.member.\(member.fileId)"
            btn.addAction(UIAction { [weak self] _ in
                guard let self, !self.isDisambiguationPending else { return }
                self.onOpenMember?(member)
            }, for: .touchUpInside)
            membersStack.addArrangedSubview(btn)
        }
    }

    private func applyActionCenterSnapshot(_ snapshot: ActionCenterSnapshot) {
        currentActionCenter = snapshot
        #if TROVE_UI_SMOKE
        refreshReconcileButton()
        #endif

        // P1-7 + Sink 9a: Track in-flight Undo strictly until terminal state or cleared/replaced `latestUndo`,
        // then record consumption in Rust `InspectorSession` (never in a local Swift Set!).
        if let origId = inFlightUndoOriginalCommandId {
            let tokenClearedOrReplaced = snapshot.latestUndo?.originalCommandId != origId
            let cmdRecord = inFlightUndoNewCommandId.flatMap { snapshot.commands[$0] }
            if tokenClearedOrReplaced {
                inFlightUndoOriginalCommandId = nil
                inFlightUndoNewCommandId = nil
                markUndoConsumedInRust(origId)
            } else if let cmdRecord, cmdRecord.status.isTerminal {
                inFlightUndoOriginalCommandId = nil
                inFlightUndoNewCommandId = nil
                if case .succeeded = cmdRecord.status {
                    markUndoConsumedInRust(origId)
                }
            }
        }

        if let undo = snapshot.latestUndo {
            if !currentSnapshot.consumedUndoCommandIds.contains(undo.originalCommandId),
               currentSnapshot.activeUndoToken?.originalCommandId != undo.originalCommandId
            {
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    _ = await self.host.dispatchInspector(paneId: self.paneId, .offerUndoToken(token: undo))
                }
            }
        } else {
            inFlightUndoOriginalCommandId = nil
            inFlightUndoNewCommandId = nil
            if let staleActive = currentSnapshot.activeUndoToken {
                markUndoConsumedInRust(staleActive.originalCommandId)
            }
        }

        refreshUndoBar()
    }

    private func markUndoConsumedInRust(_ originalCommandId: String) {
        guard !currentSnapshot.consumedUndoCommandIds.contains(originalCommandId) else { return }
        Task { @MainActor [weak self] in
            guard let self else { return }
            _ = await self.host.dispatchInspector(
                paneId: self.paneId,
                .markUndoConsumed(originalCommandId: originalCommandId)
            )
        }
    }

    private func refreshUndoBar() {
        if let undo = activeUndoToken {
            undoRow.isHidden = false
            undoLabel.text = "Updated rating (\(undo.workId))"
            let inFlight = (inFlightUndoOriginalCommandId == undo.originalCommandId)
            undoButton.isEnabled = !inFlight
            undoButton.alpha = inFlight ? 0.45 : 1.0
        } else {
            undoRow.isHidden = true
            undoButton.isEnabled = false
            undoButton.alpha = 0.45
        }
    }

    private func applyConflict(_ fact: ConflictRequiresReloadFact) {
        if let newCmdId = inFlightUndoNewCommandId, fact.commandId == newCmdId {
            inFlightUndoOriginalCommandId = nil
            inFlightUndoNewCommandId = nil
        }
        activeConflict = fact
        conflictRow.isHidden = false
        conflictLabel.text = "Conflict on \(fact.targetEntityId): \(fact.reason)"
    }

    // MARK: - Actions

    @objc private func handleStarTapped(_ sender: UIButton) {
        _ = dispatchRating(stars: UInt8(max(1, min(5, sender.tag))))
    }

    @objc private func handleClearRatingTapped() {
        _ = dispatchRating(stars: 0)
    }

    @objc private func handleUndoTapped() {
        _ = triggerUndo()
    }

    @objc private func handleConflictReloadTapped() {
        conflictRow.isHidden = true
        activeConflict = nil
        onReloadRequested?()
    }

    // MARK: - Formatting

    static func describeRating(_ rating100: Int64?) -> String {
        guard let score = rating100 else {
            return "Unrated"
        }
        if score == 0 {
            return "0 (Historical)"
        }
        if score % 20 == 0 && (20...100).contains(score) {
            let stars = score / 20
            return "\(stars) ★ (\(score)/100)"
        }
        return "\(score)/100"
    }

    private static func humanReason(_ code: String?, disambiguation: DisambiguationState) -> String {
        if case let .ambiguousMultiWork(_, _, chosen, _, _) = disambiguation, chosen == nil {
            return "Select a target Work above to enable rating."
        }
        if case .orphanFile = disambiguation {
            return "Orphan files are preview-only and cannot be rated."
        }
        switch code {
        case "disambiguation_required":
            return "Select a target Work above to enable rating."
        case "orphan_preview_only":
            return "Orphan files are preview-only and cannot be rated."
        case "locked":
            return "Rating is locked."
        default:
            return code ?? "Rating unavailable for this selection."
        }
    }
}
