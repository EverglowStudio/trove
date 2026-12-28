import UIKit

/// Pure UIKit Right Inspector & Action Bar scoped to a single View Pane.
/// Strictly renders Rust `InspectorSnapshot` and `ActionCenterSnapshot` and dispatches
/// typed `InspectorIntent` / `ActionIntent` commands without maintaining local business truth.
@MainActor
final class InspectorViewController: UIViewController {
    /// Dynamic warm gold for filled rating stars with legible contrast in both Light and Dark appearances.
    static let warmGoldStarColor = UIColor { traits in
        traits.userInterfaceStyle == .dark
            ? UIColor(red: 0.96, green: 0.69, blue: 0.14, alpha: 1.0)
            : UIColor(red: 0.85, green: 0.52, blue: 0.02, alpha: 1.0)
    }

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
    private var targetStatusToken: UUID?
    private var thumbnailImageToken: UUID?

    private(set) var currentSnapshot: InspectorSnapshot = .init()
    private(set) var currentActionCenter: ActionCenterSnapshot = .init()
    private(set) var activeConflict: ConflictRequiresReloadFact?
    private(set) var inFlightUndoOriginalCommandId: String?
    private(set) var inFlightUndoNewCommandId: String?
    private(set) var currentCoverThumbnailKey: ThumbnailKey?
    private var coverViewportPaneId: String { "\(paneId)-inspector-cover" }
    /// Cached human-readable titles by work ID so Undo/Conflict banners never expose raw UUIDs.
    private var workTitlesById: [String: String] = [:]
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

    // Top 4:3 Cover Preview Header Card
    private let coverPreviewCard = UIView()
    private let coverImageContainer = UIView()
    let coverImageView = UIImageView()
    private let coverPlaceholderIcon = UIImageView()
    private let coverKindBadgeLabel = UILabel()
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

    // Undo toast & Conflict prompt (floating elevated bottom bar with zero layout jump)
    private let feedbackBar = UIStackView()
    private let undoRow = UIView()
    private let undoCardSurface = UIView()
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
        let coverPaneId = "\(paneId)-inspector-cover"
        let iTok = inspectorToken
        let wrTok = writeRejectedToken
        let aTok = actionToken
        let cTok = conflictToken
        let tsTok = targetStatusToken
        let thumbTok = thumbnailImageToken
        Task { @MainActor in
            if let iTok { host.removeInspectorObserver(paneId: paneId, token: iTok) }
            if let wrTok { host.removeInspectorWriteRejectedObserver(paneId: paneId, token: wrTok) }
            if let aTok { host.removeActionCenterObserver(aTok) }
            if let cTok { host.removeConflictObserver(cTok) }
            if let tsTok { host.removeTargetStatusObserver(tsTok) }
            if let thumbTok { host.removeThumbnailImageObserver(thumbTok) }
            await host.clearGalleryThumbnailViewport(paneId: coverPaneId)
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
            self.ratingBlockedLabel.text = self.host.humanizeRatingDisabledReason(reason)
        }
        actionToken = host.observeActionCenter { [weak self] snapshot in
            self?.applyActionCenterSnapshot(snapshot)
        }
        conflictToken = host.observeConflict { [weak self] fact in
            self?.applyConflict(fact)
        }
        targetStatusToken = host.observeTargetStatus { [weak self] _ in
            guard let self, let detail = self.currentSnapshot.detail else { return }
            self.renderRating(detail: detail, snapshot: self.currentSnapshot)
        }
        thumbnailImageToken = host.observeThumbnailImage { [weak self] key, image in
            guard let self, self.currentCoverThumbnailKey == key else { return }
            self.applyCoverThumbnailImage(image)
        }
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        coverPreviewCard.layer.borderColor = UIColor.separator.withAlphaComponent(0.45).cgColor
        undoCardSurface.layer.borderColor = UIColor.separator.withAlphaComponent(0.75).cgColor
        conflictRow.layer.borderColor = UIColor.systemRed.withAlphaComponent(0.5).cgColor
        disambiguationCard.layer.borderColor = Self.warmGoldStarColor.withAlphaComponent(0.4).cgColor
    }

    // MARK: - Public Inspection / Programmatic Controls (Also Used by Keyboard & Tests)

    var isRatingInteractive: Bool {
        !host.isReadOnlyEnforced && currentSnapshot.canRate && resolvedWorkIdForWrite != nil
    }

    var isCoverPreviewVisible: Bool {
        !coverPreviewCard.isHidden && !coverImageContainer.isHidden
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
    func dispatchRating(stars: UInt8, toggleClearIfActive: Bool = false) -> Bool {
        guard isRatingInteractive else {
            return false
        }
        let effectiveStars: UInt8?
        if stars == 0 {
            effectiveStars = nil
        } else if toggleClearIfActive,
                  let currentRating = currentSnapshot.detail?.rating100,
                  currentRating == Int64(stars) * 20
        {
            effectiveStars = nil
        } else {
            effectiveStars = stars
        }
        Task { @MainActor in
            await host.requestInspectorRating(paneId: paneId, stars: effectiveStars)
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

        // Top 4:3 Cover Preview Header Card
        coverPreviewCard.layer.cornerRadius = 10
        coverPreviewCard.layer.cornerCurve = .continuous
        coverPreviewCard.backgroundColor = .tertiarySystemBackground
        coverPreviewCard.layer.borderWidth = 0.5
        coverPreviewCard.layer.borderColor = UIColor.separator.withAlphaComponent(0.45).cgColor
        coverPreviewCard.clipsToBounds = true
        coverPreviewCard.accessibilityIdentifier = "trove.inspector.cover-card"

        coverImageContainer.backgroundColor = .tertiarySystemFill
        coverImageContainer.layer.cornerRadius = 8
        coverImageContainer.layer.cornerCurve = .continuous
        coverImageContainer.clipsToBounds = true
        coverImageContainer.translatesAutoresizingMaskIntoConstraints = false
        coverImageContainer.accessibilityIdentifier = "trove.inspector.cover-preview"
        let coverTap = UITapGestureRecognizer(target: self, action: #selector(handleCoverTapped))
        coverImageContainer.addGestureRecognizer(coverTap)

        coverImageView.contentMode = .scaleAspectFill
        coverImageView.clipsToBounds = true
        coverImageView.translatesAutoresizingMaskIntoConstraints = false
        coverImageView.accessibilityIdentifier = "trove.inspector.cover-image"
        coverImageContainer.addSubview(coverImageView)

        let placeholderCfg = UIImage.SymbolConfiguration(pointSize: 28, weight: .light)
        coverPlaceholderIcon.image = UIImage(systemName: "photo.on.rectangle", withConfiguration: placeholderCfg)
        coverPlaceholderIcon.tintColor = .tertiaryLabel
        coverPlaceholderIcon.contentMode = .scaleAspectFit
        coverPlaceholderIcon.translatesAutoresizingMaskIntoConstraints = false
        coverPlaceholderIcon.accessibilityIdentifier = "trove.inspector.cover-placeholder"
        coverImageContainer.addSubview(coverPlaceholderIcon)

        coverKindBadgeLabel.font = .monospacedDigitSystemFont(ofSize: 10.5, weight: .semibold)
        coverKindBadgeLabel.textColor = .white
        coverKindBadgeLabel.backgroundColor = UIColor(white: 0.06, alpha: 0.74)
        coverKindBadgeLabel.layer.cornerRadius = 6
        coverKindBadgeLabel.layer.cornerCurve = .continuous
        coverKindBadgeLabel.clipsToBounds = true
        coverKindBadgeLabel.isHidden = true
        coverKindBadgeLabel.translatesAutoresizingMaskIntoConstraints = false
        coverKindBadgeLabel.accessibilityIdentifier = "trove.inspector.cover-badge"
        coverImageContainer.addSubview(coverKindBadgeLabel)

        let aspectConstraint = coverImageContainer.heightAnchor.constraint(
            equalTo: coverImageContainer.widthAnchor,
            multiplier: 0.75
        )
        aspectConstraint.priority = .defaultHigh

        NSLayoutConstraint.activate([
            aspectConstraint,
            coverImageView.topAnchor.constraint(equalTo: coverImageContainer.topAnchor),
            coverImageView.leadingAnchor.constraint(equalTo: coverImageContainer.leadingAnchor),
            coverImageView.trailingAnchor.constraint(equalTo: coverImageContainer.trailingAnchor),
            coverImageView.bottomAnchor.constraint(equalTo: coverImageContainer.bottomAnchor),

            coverPlaceholderIcon.centerXAnchor.constraint(equalTo: coverImageContainer.centerXAnchor),
            coverPlaceholderIcon.centerYAnchor.constraint(equalTo: coverImageContainer.centerYAnchor),

            coverKindBadgeLabel.trailingAnchor.constraint(equalTo: coverImageContainer.trailingAnchor, constant: -6),
            coverKindBadgeLabel.bottomAnchor.constraint(equalTo: coverImageContainer.bottomAnchor, constant: -6),
            coverKindBadgeLabel.heightAnchor.constraint(equalToConstant: 20),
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

        let coverCardInner = UIStackView(arrangedSubviews: [coverImageContainer, titleLabel, metaLabel, lockedBadgeLabel])
        coverCardInner.axis = .vertical
        coverCardInner.spacing = 6
        coverCardInner.translatesAutoresizingMaskIntoConstraints = false
        coverPreviewCard.addSubview(coverCardInner)
        NSLayoutConstraint.activate([
            coverCardInner.topAnchor.constraint(equalTo: coverPreviewCard.topAnchor, constant: 8),
            coverCardInner.leadingAnchor.constraint(equalTo: coverPreviewCard.leadingAnchor, constant: 8),
            coverCardInner.trailingAnchor.constraint(equalTo: coverPreviewCard.trailingAnchor, constant: -8),
            coverCardInner.bottomAnchor.constraint(equalTo: coverPreviewCard.bottomAnchor, constant: -10),
        ])

        // Multi-Work Disambiguation Picker Card
        disambiguationCard.layer.cornerRadius = 8
        disambiguationCard.backgroundColor = Self.warmGoldStarColor.withAlphaComponent(0.12)
        disambiguationCard.layer.borderWidth = 1
        disambiguationCard.layer.borderColor = Self.warmGoldStarColor.withAlphaComponent(0.4).cgColor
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

        let starSymbol = UIImage.SymbolConfiguration(pointSize: 15, weight: .regular)
        for star in 1...5 {
            let button = UIButton(type: .system)
            button.tag = star
            button.setImage(UIImage(systemName: "star", withConfiguration: starSymbol), for: .normal)
            button.tintColor = .tertiaryLabel
            button.accessibilityIdentifier = "trove.inspector.star.\(star)"
            button.accessibilityLabel = "Rate \(star) stars"
            button.addTarget(self, action: #selector(handleStarTapped(_:)), for: .touchUpInside)
            button.widthAnchor.constraint(equalToConstant: 28).isActive = true
            button.heightAnchor.constraint(equalToConstant: 28).isActive = true
            starButtons.append(button)
            starsStack.addArrangedSubview(button)
        }

        var clearConfig = UIButton.Configuration.plain()
        clearConfig.title = "Clear Rating"
        clearConfig.image = UIImage(
            systemName: "star.slash",
            withConfiguration: UIImage.SymbolConfiguration(pointSize: 11, weight: .medium)
        )
        clearConfig.imagePadding = 4
        clearConfig.baseForegroundColor = .secondaryLabel
        clearConfig.contentInsets = NSDirectionalEdgeInsets(top: 3, leading: 6, bottom: 3, trailing: 6)
        clearConfig.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 11.5, weight: .medium)
            return attrs
        }
        clearRatingButton.configuration = clearConfig
        clearRatingButton.tintColor = .secondaryLabel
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
            coverPreviewCard,
            disambiguationCard,
            ratingSection,
            fieldsStack,
            relationsStack,
            membersStack,
        ] {
            contentStack.addArrangedSubview(subview)
        }

        // Floating bottom feedback bar for Undo toast & Conflict prompt (zero scroll-view layout jump).
        scrollView.contentInset.bottom = 68
        feedbackBar.axis = .vertical
        feedbackBar.spacing = 8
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
            scrollView.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            contentStack.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor),
            contentStack.leadingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.leadingAnchor),
            contentStack.trailingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.trailingAnchor),
            contentStack.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor),
            contentStack.widthAnchor.constraint(equalTo: scrollView.frameLayoutGuide.widthAnchor),

            feedbackBar.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 10),
            feedbackBar.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -10),
            feedbackBar.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -10),
        ])
    }

    private func configureUndoRow() {
        undoRow.backgroundColor = .clear
        undoRow.layer.shadowColor = UIColor.black.cgColor
        undoRow.layer.shadowOpacity = 0.18
        undoRow.layer.shadowRadius = 10
        undoRow.layer.shadowOffset = CGSize(width: 0, height: 3)
        undoRow.isHidden = true
        undoRow.accessibilityIdentifier = "trove.inspector.undo-toast"

        undoCardSurface.layer.cornerRadius = 10
        undoCardSurface.layer.cornerCurve = .continuous
        undoCardSurface.clipsToBounds = true
        undoCardSurface.layer.borderWidth = 0.5
        undoCardSurface.layer.borderColor = UIColor.separator.withAlphaComponent(0.75).cgColor
        undoCardSurface.backgroundColor = .secondarySystemGroupedBackground
        undoCardSurface.translatesAutoresizingMaskIntoConstraints = false
        undoRow.addSubview(undoCardSurface)

        undoLabel.font = .systemFont(ofSize: 12.5, weight: .medium)
        undoLabel.textColor = .label
        undoLabel.numberOfLines = 2
        undoLabel.lineBreakMode = .byTruncatingTail
        undoLabel.text = "Rating saved"
        undoLabel.accessibilityIdentifier = "trove.inspector.undo-label"
        undoLabel.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        undoLabel.translatesAutoresizingMaskIntoConstraints = false

        var undoConfig = UIButton.Configuration.filled()
        undoConfig.title = "Undo"
        undoConfig.baseBackgroundColor = .tintColor
        undoConfig.baseForegroundColor = .white
        undoConfig.cornerStyle = .capsule
        undoConfig.contentInsets = NSDirectionalEdgeInsets(top: 5, leading: 12, bottom: 5, trailing: 12)
        undoConfig.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 12, weight: .semibold)
            return attrs
        }
        undoButton.configuration = undoConfig
        undoButton.accessibilityIdentifier = "trove.inspector.undo-button"
        undoButton.addTarget(self, action: #selector(handleUndoTapped), for: .touchUpInside)
        undoButton.setContentCompressionResistancePriority(.required, for: .horizontal)
        undoButton.setContentHuggingPriority(.required, for: .horizontal)
        undoButton.translatesAutoresizingMaskIntoConstraints = false

        undoCardSurface.addSubview(undoLabel)
        undoCardSurface.addSubview(undoButton)
        NSLayoutConstraint.activate([
            undoCardSurface.topAnchor.constraint(equalTo: undoRow.topAnchor),
            undoCardSurface.leadingAnchor.constraint(equalTo: undoRow.leadingAnchor),
            undoCardSurface.trailingAnchor.constraint(equalTo: undoRow.trailingAnchor),
            undoCardSurface.bottomAnchor.constraint(equalTo: undoRow.bottomAnchor),

            undoLabel.leadingAnchor.constraint(equalTo: undoCardSurface.leadingAnchor, constant: 12),
            undoLabel.topAnchor.constraint(equalTo: undoCardSurface.topAnchor, constant: 10),
            undoLabel.bottomAnchor.constraint(equalTo: undoCardSurface.bottomAnchor, constant: -10),
            undoButton.trailingAnchor.constraint(equalTo: undoCardSurface.trailingAnchor, constant: -10),
            undoButton.centerYAnchor.constraint(equalTo: undoCardSurface.centerYAnchor),
            undoLabel.trailingAnchor.constraint(lessThanOrEqualTo: undoButton.leadingAnchor, constant: -10),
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
        cacheWorkTitles(from: snapshot)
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
        if let primaryKind = detail.members.first?.mediaKind {
            metaParts.append(primaryKind.displayLabel)
        }
        if let provider = detail.sourceProvider, !provider.isEmpty {
            metaParts.append("Source: \(provider)")
        }
        let itemWord = detail.mediaCount == 1 ? "item" : "items"
        metaParts.append("\(detail.mediaCount) \(itemWord)")
        metaLabel.text = metaParts.joined(separator: " • ")

        updateCoverPreview(detail: detail, snapshot: snapshot)

        if detail.lockedFields.isEmpty {
            lockedBadgeLabel.isHidden = true
        } else {
            lockedBadgeLabel.isHidden = false
            let readableLocked = detail.lockedFields.map { host.humanizeFieldLabel($0).label }
            lockedBadgeLabel.text = "Locked fields: \(readableLocked.joined(separator: ", "))"
        }

        renderDisambiguationAndBanner(detail: detail, snapshot: snapshot)
        renderRating(detail: detail, snapshot: snapshot)
        renderFields(detail.fields)
        renderRelations(detail.relations)
        renderMembers(detail.members)
    }

    private func showDetailViews(_ visible: Bool) {
        coverPreviewCard.isHidden = !visible
        titleLabel.isHidden = !visible
        metaLabel.isHidden = !visible
        ratingSection.isHidden = !visible
        fieldsStack.isHidden = !visible
        relationsStack.isHidden = !visible
        membersStack.isHidden = !visible
        if !visible {
            lockedBadgeLabel.isHidden = true
            disambiguationCard.isHidden = true
            clearCoverPreviewThumbnail()
        }
    }

    private func updateCoverPreview(detail: InspectorDetail, snapshot: InspectorSnapshot) {
        let primaryMember = detail.members.first
        let mediaKind = primaryMember?.mediaKind
        let symbolName = mediaKind?.sfSymbolName ?? "photo.on.rectangle"
        let placeholderCfg = UIImage.SymbolConfiguration(pointSize: 28, weight: .light)
        coverPlaceholderIcon.image = UIImage(systemName: symbolName, withConfiguration: placeholderCfg)

        if let kind = mediaKind {
            let countSuffix = detail.mediaCount > 1 ? " · \(detail.mediaCount)" : ""
            coverKindBadgeLabel.text = "  \(kind.displayLabel)\(countSuffix)  "
            coverKindBadgeLabel.isHidden = false
        } else if detail.mediaCount > 0 {
            coverKindBadgeLabel.text = "  \(detail.mediaCount) media  "
            coverKindBadgeLabel.isHidden = false
        } else {
            coverKindBadgeLabel.isHidden = true
        }

        let request: ThumbnailRequest?
        if let member = primaryMember, !member.expectedHash.isEmpty {
            let deriv: ThumbnailDerivationKind
            switch member.mediaKind {
            case .video: deriv = .videoPoster
            case .comic: deriv = .comicCover
            default: deriv = .imagePreview
            }
            request = ThumbnailRequest(
                key: ThumbnailKey(fileHash: member.expectedHash, derivationKind: deriv, pixelTier: .medium),
                fileId: member.fileId,
                expectedSize: member.expectedSize
            )
        } else if let target = snapshot.target,
                  let fileId = target.fileId,
                  let hash = target.expectedHash, !hash.isEmpty
        {
            request = ThumbnailRequest(
                key: ThumbnailKey(fileHash: hash, derivationKind: .imagePreview, pixelTier: .medium),
                fileId: fileId,
                expectedSize: target.expectedSize ?? 0
            )
        } else {
            request = nil
        }

        guard let request else {
            clearCoverPreviewThumbnail()
            return
        }
        let changed = currentCoverThumbnailKey != request.key
        currentCoverThumbnailKey = request.key
        applyCoverThumbnailImage(host.decodedThumbnail(for: request.key))
        if changed {
            let coverPane = coverViewportPaneId
            Task { @MainActor [weak self] in
                guard let self else { return }
                await self.host.updateGalleryThumbnailViewport(
                    paneId: coverPane,
                    visible: [request],
                    prefetch: []
                )
            }
        }
    }

    private func clearCoverPreviewThumbnail() {
        let hadKey = currentCoverThumbnailKey != nil
        currentCoverThumbnailKey = nil
        applyCoverThumbnailImage(nil)
        if hadKey {
            let coverPane = coverViewportPaneId
            Task { @MainActor [weak self] in
                await self?.host.clearGalleryThumbnailViewport(paneId: coverPane)
            }
        }
    }

    func applyCoverThumbnailImage(_ image: UIImage?) {
        coverImageView.image = image
        coverPlaceholderIcon.isHidden = (image != nil)
    }

    @objc private func handleCoverTapped() {
        guard !isDisambiguationPending, let firstMember = currentSnapshot.detail?.members.first else { return }
        onOpenMember?(firstMember)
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
        let filledSymbol = UIImage.SymbolConfiguration(pointSize: 15, weight: .medium)
        let emptySymbol = UIImage.SymbolConfiguration(pointSize: 15, weight: .regular)
        for (idx, button) in starButtons.enumerated() {
            let starNum = idx + 1
            let isFilled = starNum <= filledStars
            let symbol = isFilled ? "star.fill" : "star"
            button.setImage(UIImage(systemName: symbol, withConfiguration: isFilled ? filledSymbol : emptySymbol), for: .normal)
            button.tintColor = isFilled ? Self.warmGoldStarColor : .tertiaryLabel
            button.isEnabled = interactive
            button.alpha = interactive ? 1.0 : 0.45
        }
        clearRatingButton.isEnabled = interactive && rating != nil
        clearRatingButton.alpha = clearRatingButton.isEnabled ? 1.0 : 0.45

        if !interactive {
            ratingBlockedLabel.isHidden = false
            if host.isReadOnlyEnforced {
                ratingBlockedLabel.text = host.humanizeRatingDisabledReason("read_only_ceiling")
            } else {
                ratingBlockedLabel.text = Self.humanReason(
                    snapshot.ratingDisabledReason,
                    disambiguation: detail.disambiguation,
                    host: host
                )
            }
        } else if detail.lockedFields.contains("rating") || detail.lockedFields.contains("rating100") {
            ratingBlockedLabel.isHidden = false
            ratingBlockedLabel.text = host.humanizeRatingDisabledReason("rating100_locked")
        } else {
            ratingBlockedLabel.isHidden = true
        }
    }

    private func renderFields(_ fields: [RowFieldValue]) {
        fieldsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        let duplicateRatingKeys: Set<String> = ["work.rating100", "dir.rating100", "search.rating100"]
        for field in fields {
            let presentation = host.humanizeFieldLabel(field.key)
            if duplicateRatingKeys.contains(field.key) || presentation.hiddenWhenRedundant {
                continue
            }
            let keyLabel = UILabel()
            keyLabel.text = presentation.label
            keyLabel.font = .systemFont(ofSize: 11, weight: .semibold)
            keyLabel.textColor = .secondaryLabel

            let valLabel = UILabel()
            valLabel.text = field.value.formattedShort
            valLabel.font = .systemFont(ofSize: 12)
            valLabel.textColor = (field.value == .empty) ? .tertiaryLabel : .label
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
            let title = resolvedWorkTitle(for: undo.workId)
            let command = currentActionCenter.commands[undo.originalCommandId]
            let isClear: Bool = {
                if let command {
                    return command.actionKey == "work.clearRating" || command.actionKey == "work.clear_rating"
                }
                if resolvedWorkIdForWrite == undo.workId {
                    return currentSnapshot.detail?.rating100 == nil
                }
                return false
            }()
            let actionKey = command?.actionKey ?? (isClear ? "work.clearRating" : "work.rate")
            let newRating100: Int64? = isClear ? nil : (resolvedWorkIdForWrite == undo.workId ? currentSnapshot.detail?.rating100 : nil)
            if let summary = host.formatUndoSummary(
                actionKey: actionKey,
                workTitle: title,
                newRating100: newRating100
            ) {
                undoLabel.text = summary.message
            } else if let title {
                undoLabel.text = isClear ? "Cleared rating for \"\(title)\"" : "Rated \"\(title)\""
            } else {
                undoLabel.text = isClear ? "Rating cleared" : "Rating saved"
            }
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
        let title = resolvedWorkTitle(for: fact.targetEntityId)
        if let summary = host.formatConflictSummary(entityTitle: title, reason: fact.reason) {
            conflictLabel.text = summary.message
        } else {
            let reason = fact.reason.trimmingCharacters(in: .whitespacesAndNewlines)
            if let title {
                conflictLabel.text = reason.isEmpty
                    ? "Conflict on \"\(title)\" — reload to update."
                    : "Conflict on \"\(title)\": \(reason)"
            } else {
                conflictLabel.text = reason.isEmpty
                    ? "Item changed elsewhere — reload to update."
                    : "Conflict detected: \(reason)"
            }
        }
    }

    private func cacheWorkTitles(from snapshot: InspectorSnapshot) {
        guard let detail = snapshot.detail else { return }
        let title = detail.title.trimmingCharacters(in: .whitespacesAndNewlines)
        if let workId = snapshot.resolvedWorkId, !title.isEmpty, !Self.isRawUuid(title) {
            workTitlesById[workId] = title
        }
        switch detail.disambiguation {
        case let .singleWork(workId, workTitle, _, _, _):
            let clean = workTitle.trimmingCharacters(in: .whitespacesAndNewlines)
            if !clean.isEmpty, !Self.isRawUuid(clean) {
                workTitlesById[workId] = clean
            }
        case let .ambiguousMultiWork(_, candidates, _, _, _):
            for candidate in candidates {
                let clean = candidate.workTitle.trimmingCharacters(in: .whitespacesAndNewlines)
                if !clean.isEmpty, !Self.isRawUuid(clean) {
                    workTitlesById[candidate.workId] = clean
                }
            }
        case .orphanFile, .nonMediaEntity, .none:
            break
        }
    }

    private func resolvedWorkTitle(for workId: String) -> String? {
        if resolvedWorkIdForWrite == workId,
           let detailTitle = currentSnapshot.detail?.title.trimmingCharacters(in: .whitespacesAndNewlines),
           !detailTitle.isEmpty, !Self.isRawUuid(detailTitle)
        {
            return detailTitle
        }
        if let cached = workTitlesById[workId], !cached.isEmpty, !Self.isRawUuid(cached) {
            return cached
        }
        if let tabs = host.workspaceSnapshot?.tabs.values {
            for tab in tabs {
                for pane in tab.root.collectPanes() {
                    if case let .view(vs) = pane.kind,
                       let row = host.viewSnapshot(for: vs.sessionId)?.rows.first(where: { $0.workId == workId })
                    {
                        let clean = row.title.trimmingCharacters(in: .whitespacesAndNewlines)
                        if !clean.isEmpty, !Self.isRawUuid(clean) {
                            workTitlesById[workId] = clean
                            return clean
                        }
                    }
                }
            }
        }
        return nil
    }

    static func isRawUuid(_ value: String) -> Bool {
        let trimmed = value.trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.count == 36 && UUID(uuidString: trimmed) != nil
    }

    static func humanLabel(forFieldKey key: String) -> String {
        switch key {
        case "work.title", "item.title", "file.title", "search.title": return "Title"
        case "work.source", "work.sourceProvider", "item.sourceProvider", "search.sourceProvider": return "Source"
        case "work.rating100", "dir.rating100", "search.rating100", "rating": return "Rating"
        case "work.latestImport", "file.latestImport": return "Imported"
        case "work.importDay": return "Import Date"
        case "work.publishedAt": return "Published"
        case "work.contentCreated": return "Created"
        case "work.mediaCount": return "Media Count"
        case "work.durationMs": return "Duration"
        case "work.authors": return "Authors"
        case "work.tags": return "Tags"
        case "work.collection": return "Collection"
        case "work.hasVideo": return "Has Video"
        case "work.hasImage": return "Has Image"
        case "work.isPaid": return "Paid"
        case "work.visibility": return "Visibility"
        case "work.summary": return "Summary"
        case "work.userNote": return "Notes"
        case "work.members": return "Members"
        case "work.cover": return "Cover"
        case "dir.name": return "Name"
        case "dir.kind", "item.kind", "search.kind": return "Kind"
        case "dir.path": return "Path"
        case "dir.mtime", "item.recordModified": return "Modified"
        case "dir.fileSize", "item.fileSize", "fileSize": return "File Size"
        case "dir.mime", "item.mime": return "Format"
        case "dir.mediaKind", "search.mediaKind", "mediaKind", "target.mediaKind": return "Media Type"
        case "dir.workTitle", "search.workTitle": return "Work"
        case "item.types": return "Types"
        case "item.fileHash": return "File Hash"
        case "clusterKey": return "Cluster"
        case "algoVersion": return "Algorithm"
        case "clarityRank": return "Clarity Rank"
        case "clarityScore": return "Clarity Score"
        case "clarityGrade": return "Clarity Grade"
        case "effectiveResolution": return "Resolution"
        case "reclaimableBytes": return "Reclaimable Size"
        case "similarity": return "Similarity"
        case "savingsBand": return "Savings Band"
        default:
            let parts = key.split(separator: ".").map(String.init)
            let stripped: [String]
            if parts.count > 1, ["work", "item", "file", "dir", "search", "view"].contains(parts[0]) {
                stripped = Array(parts.dropFirst())
            } else {
                stripped = parts
            }
            let words = stripped.flatMap { segment -> [String] in
                let cleaned = segment.replacingOccurrences(of: "rating100", with: "rating")
                return cleaned
                    .replacingOccurrences(of: "_", with: " ")
                    .replacingOccurrences(of: "-", with: " ")
                    .replacingOccurrences(of: "([a-z0-9])([A-Z])", with: "$1 $2", options: .regularExpression)
                    .split(separator: " ")
                    .map { $0.prefix(1).uppercased() + $0.dropFirst().lowercased() }
            }
            return words.isEmpty ? key : words.joined(separator: " ")
        }
    }

    // MARK: - Actions

    @objc private func handleStarTapped(_ sender: UIButton) {
        _ = dispatchRating(stars: UInt8(max(1, min(5, sender.tag))), toggleClearIfActive: true)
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

    private static func humanReason(
        _ code: String?,
        disambiguation: DisambiguationState,
        host: UiHostController? = nil
    ) -> String {
        if case let .ambiguousMultiWork(_, _, chosen, _, _) = disambiguation, chosen == nil {
            return host?.humanizeRatingDisabledReason("select_work_to_disambiguate")
                ?? "Select a target Work above to enable rating."
        }
        if case .orphanFile = disambiguation {
            return host?.humanizeRatingDisabledReason("orphan_file_no_work")
                ?? "Orphan files are preview-only and cannot be rated."
        }
        if let code, !code.isEmpty {
            if let host {
                let humanized = host.humanizeRatingDisabledReason(code)
                if humanized != code {
                    return humanized
                }
            }
            switch code {
            case "disambiguation_required":
                return "Select a target Work above to enable rating."
            case "orphan_preview_only":
                return "Orphan files are preview-only and cannot be rated."
            case "locked":
                return "Rating is locked."
            default:
                return code
            }
        }
        return "Rating unavailable for this selection."
    }
}
