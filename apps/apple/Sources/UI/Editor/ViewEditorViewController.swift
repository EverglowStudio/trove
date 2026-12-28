import TroveFfiApple
import UIKit

/// Pure-UIKit P3 View Editor driven exclusively by Rust `TroveUiViewEditor` (`UiViewEditorDriver`).
/// Owns zero business validation, mount digest math, or conflict detection: it renders immutable
/// `ViewEditorSnapshot`s and dispatches typed `ViewEditorIntent`s over JSON.
@MainActor
final class ViewEditorViewController: UIViewController, UIAdaptivePresentationControllerDelegate {
    static let sourceOptions: [(title: String, source: ViewSource)] = [
        ("Works", .works),
        ("Similar", .similar),
        ("Directory", .directory(viewId: nil, subroot: [])),
        ("Items", .items(types: [])),
        ("Subscriptions", .subscriptions),
        ("Jobs", .jobs),
    ]

    let host: UiHostController
    let driver: any UiViewEditorDriver

    private(set) var currentSnapshot: ViewEditorSnapshot?
    private(set) var currentConnection: ConnectionSnapshot?
    private(set) var presentedMountDiffController: MountDiffConfirmationViewController?
    private(set) var isClosed = false

    private var watermark = EnvelopeWatermark()
    private var streamTasks: [Task<Void, Never>] = []
    private var connectionToken: UUID?
    private var editorInvalidatorToken: UUID?
    private var pendingMountDiffPresentation = false
    private var saveAfterMountConfirm = false
    private var preparingSaveAs = false
    private var expectedSaveAsCommand: String?
    private var presentedMountDiffProposedDigest: String?
    private var presentedMountDiffBaseDigest: String?
    private var initialLoadedSpec: ViewSpec?
    private var isApplyingSnapshot = false

    /// Callbacks invoked when Rust confirms a Save, Save-As, or Cancel/Close.
    var onSavedInPlace: ((String, ViewSpec) -> Void)?
    var onSavedAsNewView: ((ViewRecord, Bool) -> Void)?
    var onDismissed: (() -> Void)?

    // MARK: - Exposed UI Controls (Accessible & Inspectable in XCTest)

    let syncStatusBadgeLabel = UILabel()
    let previewButton = UIButton(type: .system)
    let saveAsButton = UIButton(type: .system)
    let saveButton = UIButton(type: .system)
    let cancelButton = UIButton(type: .system)

    let validationBannerView = UIView()
    let validationBannerLabel = UILabel()

    let conflictBannerView = UIView()
    let conflictComparisonLabel = UILabel()
    let conflictRebaseRetryButton = UIButton(type: .system)
    let conflictMergeRetryButton = UIButton(type: .system)
    let conflictSaveAsButton = UIButton(type: .system)
    let conflictDiscardButton = UIButton(type: .system)

    let sourceImpactBannerView = UIView()
    let sourceImpactLabel = UILabel()
    let stripInvalidForSourceButton = UIButton(type: .system)

    let pendingSaveAsBannerView = UIView()
    let pendingSaveAsLabel = UILabel()
    let retryPendingSaveAsButton = UIButton(type: .system)

    let nameTextField = UITextField()
    let sourceSegmentedControl = UISegmentedControl(items: ViewEditorViewController.sourceOptions.map(\.title))

    let filtersListStack = UIStackView()
    let minStarsStepper = UIStepper()
    let minStarsButton = UIButton(type: .system)
    let unratedFilterButton = UIButton(type: .system)
    let hasVideoFilterButton = UIButton(type: .system)
    let hasImageFilterButton = UIButton(type: .system)
    let clearFiltersButton = UIButton(type: .system)
    let customFilterFieldInput = UITextField()
    let customFilterOpControl = UISegmentedControl(items: [
        FieldOp.eq.naturalLanguageLabel,
        FieldOp.gte.naturalLanguageLabel,
        FieldOp.contains.naturalLanguageLabel,
        FieldOp.present.naturalLanguageLabel,
        FieldOp.missing.naturalLanguageLabel,
    ])
    let customFilterValueInput = UITextField()
    let addCustomFilterButton = UIButton(type: .system)

    let groupsListStack = UIStackView()
    let addGroupButton = UIButton(type: .system)

    let ordersTableView = UITableView(frame: .zero, style: .plain)
    private var ordersTableHeightConstraint: NSLayoutConstraint!
    let addFieldOrderButton = UIButton(type: .system)
    let addRandomOrderButton = UIButton(type: .system)
    let rerandomizeNoticeLabel = UILabel()

    let layoutSegmentedControl = UISegmentedControl(items: ["List", "Gallery", "Column"])
    let presentationFieldsStack = UIStackView()
    let inspectorFieldsStack = UIStackView()
    let actionsListStack = UIStackView()

    let mountPublishSwitch = UISwitch()
    let mountPermissionReasonLabel = UILabel()
    let mountSubrootField = UITextField()
    let mountStatusLabel = UILabel()
    let reviewMountDiffButton = UIButton(type: .system)

    let previewHeaderLabel = UILabel()
    let previewMountDiffSummaryLabel = UILabel()
    let previewTableView = UITableView(frame: .zero, style: .plain)

    private let mainSplitStack = UIStackView()
    private let formScrollView = UIScrollView()
    private let formStack = UIStackView()
    private let previewContainer = UIView()

    init(host: UiHostController, driver: any UiViewEditorDriver) {
        self.host = host
        self.driver = driver
        super.init(nibName: nil, bundle: nil)
        title = "View Editor"
        modalPresentationStyle = .pageSheet
        preferredContentSize = CGSize(width: 980, height: 720)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        streamTasks.forEach { $0.cancel() }
        let host = self.host
        let token = connectionToken
        let invToken = editorInvalidatorToken
        Task { @MainActor in
            if let token { host.removeConnectionObserver(token) }
            if let invToken { host.unregisterActiveViewEditorInvalidator(invToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.view-editor"

        configureNavigationChrome()
        buildLayout()
        startDriverStreams()

        connectionToken = host.observeConnection { [weak self] conn in
            self?.applyConnection(conn)
        }
        editorInvalidatorToken = host.registerActiveViewEditorInvalidator { [weak self] in
            await self?.closeEditorAndDismiss()
        }
    }

    override func viewWillAppear(_ animated: Bool) {
        super.viewWillAppear(animated)
        // 3B-P1-19: Ensure interactive swipe-down dismissal routes through `closeEditorAndDismiss()`.
        (navigationController?.presentationController ?? presentationController)?.delegate = self
    }

    func presentationControllerDidDismiss(_ presentationController: UIPresentationController) {
        Task { @MainActor [weak self] in
            await self?.closeEditorAndDismiss()
        }
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        let shouldBeHorizontal = view.bounds.width >= 760
        let targetAxis: NSLayoutConstraint.Axis = shouldBeHorizontal ? .horizontal : .vertical
        if mainSplitStack.axis != targetAxis {
            mainSplitStack.axis = targetAxis
        }
    }

    // MARK: - Public Programmatic / Interactive Dispatch API

    @discardableResult
    func dispatch(_ intent: ViewEditorIntent) async -> ViewEditorSnapshot? {
        guard !isClosed else { return currentSnapshot }
        do {
            let envelope: UiSnapshotEnvelope
            switch intent {
            case .saveAs, .reconcilePendingSaveAs, .retryPendingSaveAs:
                guard !preparingSaveAs else { return currentSnapshot }
                preparingSaveAs = true
                defer { preparingSaveAs = false }
                switch intent {
                case .reconcilePendingSaveAs:
                    envelope = try await driver.reconcilePendingSaveAs()
                case .retryPendingSaveAs:
                    envelope = try await driver.retryPendingSaveAs()
                default:
                    envelope = try await driver.dispatchJson(intentJson: UiJson.encode(intent))
                }
                if let snap = try? UiJson.decode(ViewEditorSnapshot.self, from: envelope.json),
                   let command = snap.pendingSaveAs?.commandId ?? snap.savedAsReceipt?.commandId
                {
                    expectedSaveAsCommand = command
                }
            default:
                envelope = try await driver.dispatchJson(intentJson: UiJson.encode(intent))
            }
            applyEnvelope(envelope)
            return currentSnapshot
        } catch {
            validationBannerView.isHidden = false
            validationBannerLabel.text = "Editor dispatch error: \(error.localizedDescription)"
            return currentSnapshot
        }
    }

    /// Programmatic & drag-and-drop reorder entry point for scoped ordering rules.
    func reorderOrder(from fromIndex: Int, to toIndex: Int) async {
        guard fromIndex != toIndex else { return }
        _ = await dispatch(.reorderOrder(fromIndex: fromIndex, toIndex: toIndex))
    }

    /// Explicit Re-randomize trigger for a single random order rule (G02 — never invoked automatically!).
    func triggerRerandomize(orderIndex: Int, newSeed: String? = nil) async {
        _ = await dispatch(.reRandomize(orderIndex: orderIndex, newSeed: newSeed))
    }

    /// Primary Save flow respecting Rust's `mount_confirmation_required` gate (F01 / A05 / 3B-P0-3).
    func triggerSave(commandId: String = UUIDv7.generate()) async {
        guard let snap = currentSnapshot else { return }
        if snap.mountConfirmationRequired {
            saveAfterMountConfirm = true
            if case .previewing = snap.phase {
                pendingMountDiffPresentation = true
                return
            }
            if let diff = snap.preview?.mountDiff {
                presentMountDiffConfirmation(diff: diff, snapshot: snap)
            } else {
                pendingMountDiffPresentation = true
                _ = await dispatch(.requestPreview)
                if let updated = currentSnapshot, let diff = updated.preview?.mountDiff, pendingMountDiffPresentation {
                    pendingMountDiffPresentation = false
                    presentMountDiffConfirmation(diff: diff, snapshot: updated)
                }
            }
            return
        }
        _ = await dispatch(.save(commandId: commandId))
    }

    private func hasPendingSaveAs() -> Bool {
        if currentSnapshot?.pendingSaveAs != nil {
            return true
        }
        if let json = try? driver.pendingSaveAsJson(),
           !json.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        {
            return true
        }
        return false
    }

    func triggerSaveAs(newName: String) async {
        let trimmed = newName.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }
        guard !host.isReadOnlyEnforced else { return }
        // P1-01: When an unresolved Save-As is already tracked in the shared ledger, an explicit
        // user Save-As action retries the preserved `command_id` instead of minting a duplicate view.
        if hasPendingSaveAs() {
            await triggerRetryPendingSaveAs()
            return
        }
        _ = await dispatch(.saveAs(newName: trimmed))
    }

    /// Performs Rust's strictly read-only receipt check for an unresolved Save-As command retained
    /// across timeout/cancel/reopen (P1-01). NEVER auto-creates a view; unapplied entries remain
    /// pending until an explicit user-triggered `triggerRetryPendingSaveAs()`.
    func triggerReconcilePendingSaveAs() async {
        guard !isClosed else { return }
        guard host.permissionsInitialized, !host.isAuthorizationRevoked else { return }
        _ = await dispatch(.reconcilePendingSaveAs)
    }

    /// Explicitly retries an unresolved Save-As command reusing its preserved `command_id` under
    /// live write authorization (P1-01 — ONLY invoked on explicit user confirmation, NEVER on reopen!).
    func triggerRetryPendingSaveAs() async {
        guard !isClosed else { return }
        guard host.permissionsInitialized,
              !host.isReadOnlyEnforced,
              currentSnapshot?.permissions.canWriteViews != false,
              hasPendingSaveAs()
        else { return }
        _ = await dispatch(.retryPendingSaveAs)
    }

    /// Explicit "Overwrite Remote with Local" resolution (3B-P1-10).
    func triggerConflictRebaseRetry(commandId: String = UUIDv7.generate()) async {
        guard let snap = currentSnapshot else { return }
        _ = await dispatch(.resolveConflictRebaseRetry(commandId: commandId, resolvedSpec: snap.draft))
    }

    /// Explicit "Merge Remote Base + Local Changes" resolution preserving untouched remote sections (3B-P1-10).
    func triggerConflictMergeRetry(commandId: String = UUIDv7.generate()) async {
        guard let snap = currentSnapshot, case let .conflict(resolution) = snap.phase else { return }
        let merged = Self.mergeConflictDraft(
            base: initialLoadedSpec,
            local: resolution.localDraft,
            remote: resolution.currentRemote.spec
        )
        _ = await dispatch(.resolveConflictRebaseRetry(commandId: commandId, resolvedSpec: merged))
    }

    func triggerConflictDiscard() async {
        _ = await dispatch(.cancel)
        await closeEditorAndDismiss()
    }

    func closeEditorAndDismiss() async {
        guard !isClosed else { return }
        isClosed = true
        dismissMountDiffSheet()
        streamTasks.forEach { $0.cancel() }
        streamTasks.removeAll()
        if let invToken = editorInvalidatorToken {
            editorInvalidatorToken = nil
            host.unregisterActiveViewEditorInvalidator(invToken)
        }
        _ = try? await driver.close()
        // 3B-P1-19: Invoke and clear callbacks to guarantee zero retained references after close.
        let dismissed = onDismissed
        onDismissed = nil
        onSavedInPlace = nil
        onSavedAsNewView = nil
        dismissed?()
        if let nav = navigationController, nav.presentingViewController != nil {
            nav.dismiss(animated: true)
        } else if presentingViewController != nil {
            dismiss(animated: true)
        }
    }

    // MARK: - Streams & Fact Handling

    private func startDriverStreams() {
        if let initial = try? driver.snapshot() {
            applyEnvelope(initial)
        }
        let states = driver.states()
        streamTasks.append(Task { @MainActor [weak self] in
            do {
                for try await env in states {
                    guard let self, !Task.isCancelled else { break }
                    self.applyEnvelope(env)
                    if let receipt = self.currentSnapshot?.savedAsReceipt {
                        await self.finishSaveAs(receipt, openUnpinnedTab: true)
                    }
                }
            } catch {}
        })
        let facts = driver.facts()
        streamTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in facts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleFact(fact)
                }
            } catch {}
        })
        // P1-01: On reopen, run ONLY Rust's strictly read-only receipt check for any preserved
        // pending Save-As command. Unapplied/unknown entries remain unresolved until an explicit
        // user-triggered retry (`triggerRetryPendingSaveAs()`), NEVER auto-executing `SaveAsView`.
        if host.permissionsInitialized,
           !host.isAuthorizationRevoked,
           (currentSnapshot?.pendingSaveAs?.awaitingReconcile == true || hasPendingSaveAs())
        {
            streamTasks.append(Task { @MainActor [weak self] in
                await self?.triggerReconcilePendingSaveAs()
            })
        }
    }

    private func applyEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard watermark.shouldAccept(envelope) else {
            return
        }
        guard let decoded = try? UiJson.decode(ViewEditorSnapshot.self, from: envelope.json) else {
            return
        }
        if initialLoadedSpec == nil {
            initialLoadedSpec = decoded.draft
        }
        currentSnapshot = decoded
        // 3B-P0-3: If an open mount confirmation sheet was superseded by a newer mount edit or base version change, dismiss it immediately!
        if presentedMountDiffController != nil {
            let currentProposed = decoded.previewProposedMountDigest ?? decoded.preview?.mountDiff?.proposedDigest
            if decoded.preview?.mountDiff == nil
                || currentProposed != presentedMountDiffProposedDigest
                || decoded.baseVersionDigest != presentedMountDiffBaseDigest
            {
                dismissMountDiffSheet()
            }
        }
        renderSnapshot(decoded)

        if pendingMountDiffPresentation, case .previewing = decoded.phase {
            return
        }
        if pendingMountDiffPresentation, let diff = decoded.preview?.mountDiff {
            pendingMountDiffPresentation = false
            presentMountDiffConfirmation(diff: diff, snapshot: decoded)
        }
    }

    private func finishSaveAs(_ receipt: SavedAsReceipt, openUnpinnedTab: Bool) async {
        guard !isClosed, receipt.commandId == expectedSaveAsCommand else { return }
        expectedSaveAsCommand = nil
        await host.reloadViewsCatalog()
        guard !isClosed, !host.isAuthorizationRevoked else { return }
        let record = receipt.record
        if openUnpinnedTab {
            let tabId = "tab-saveas-\(record.itemId)-\(UUIDv7.generate().prefix(8))"
            _ = await host.dispatchWorkspace(.addViewTab(
                tabId: tabId,
                viewId: record.itemId,
                title: record.spec.name,
                layout: record.spec.presentation.layout,
                select: true
            ))
        }
        onSavedAsNewView?(record, openUnpinnedTab)
        await closeEditorAndDismiss()
    }

    private func handleFact(_ fact: UiFactEvent) async {
        guard let decoded = try? UiJson.decode(ViewEditorFactEvent.self, from: fact.json) else { return }
        switch decoded {
        case let .savedInPlace(itemId, spec, _):
            // 3B-P1-11: Propagate saved ViewSpec to every open ViewSession instance before dismissing!
            await host.reloadViewsCatalog()
            await host.propagateSavedViewDefinition(viewId: itemId, spec: spec)
            onSavedInPlace?(itemId, spec)
            await closeEditorAndDismiss()

        case let .savedAsNewView(commandId, itemId, record, openUnpinnedTab):
            guard itemId == record.itemId else { return }
            await finishSaveAs(SavedAsReceipt(commandId: commandId, record: record), openUnpinnedTab: openUnpinnedTab)

        case .mountConfirmationRequired:
            if let snap = currentSnapshot, let diff = snap.preview?.mountDiff {
                presentMountDiffConfirmation(diff: diff, snapshot: snap)
            } else {
                pendingMountDiffPresentation = true
                _ = await dispatch(.requestPreview)
            }

        case let .validationBlocked(errors):
            validationBannerView.isHidden = false
            validationBannerLabel.text = errors.joined(separator: "\n")

        case .cancelled:
            await closeEditorAndDismiss()

        case .unknown:
            break
        }
    }

    private func presentMountDiffConfirmation(diff: MountDiffPreview, snapshot: ViewEditorSnapshot) {
        // 3B-P0-3: Capture the EXACT reviewed proposed_digest & base_version_digest shown in this confirmation sheet!
        let reviewedProposedDigest = snapshot.previewProposedMountDigest ?? diff.proposedDigest
        let reviewedBaseDigest = snapshot.baseVersionDigest
        presentedMountDiffProposedDigest = reviewedProposedDigest
        presentedMountDiffBaseDigest = reviewedBaseDigest

        let sheet = MountDiffConfirmationViewController(
            diff: diff,
            proposedSubroot: snapshot.draft.mount?.subroot ?? [],
            proposedPublish: snapshot.draft.mount?.publish ?? false,
            onConfirm: { [weak self] in
                guard let self else { return }
                let shouldSave = self.saveAfterMountConfirm
                self.saveAfterMountConfirm = false
                self.dismissMountDiffSheet()

                // Reject stale/superseded confirmation before dispatching.
                if let live = self.currentSnapshot {
                    let liveProposed = live.previewProposedMountDigest ?? live.preview?.mountDiff?.proposedDigest
                    if live.preview?.mountDiff == nil
                        || liveProposed != reviewedProposedDigest
                        || live.baseVersionDigest != reviewedBaseDigest
                    {
                        self.validationBannerView.isHidden = false
                        self.validationBannerLabel.text = "Mount diff was superseded by newer edits. Please preview again."
                        return
                    }
                }

                Task { @MainActor in
                    _ = await self.dispatch(.confirmMountChanges(
                        proposedDigest: reviewedProposedDigest,
                        baseVersionDigest: reviewedBaseDigest
                    ))
                    if shouldSave, let updated = self.currentSnapshot, !updated.mountConfirmationRequired {
                        _ = await self.dispatch(.save(commandId: UUIDv7.generate()))
                    }
                }
            },
            onCancel: { [weak self] in
                self?.saveAfterMountConfirm = false
                self?.dismissMountDiffSheet()
            }
        )
        presentedMountDiffController = sheet
        let nav = UINavigationController(rootViewController: sheet)
        nav.modalPresentationStyle = .formSheet
        if presentedViewController == nil && view.window != nil {
            present(nav, animated: true)
        }
    }

    private func dismissMountDiffSheet() {
        let sheet = presentedMountDiffController
        presentedMountDiffController = nil
        presentedMountDiffProposedDigest = nil
        presentedMountDiffBaseDigest = nil
        if let nav = sheet?.navigationController, nav.presentingViewController != nil {
            nav.dismiss(animated: true)
        } else if sheet?.presentingViewController != nil {
            sheet?.dismiss(animated: true)
        }
    }

    // MARK: - Rendering Immutable Snapshots

    private func applyConnection(_ connection: ConnectionSnapshot) {
        currentConnection = connection
        syncStatusBadgeLabel.text = "  \(connection.badgeText)  "
        switch connection.phase {
        case .offline, .daemonUnavailable, .unauthorized:
            syncStatusBadgeLabel.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.2)
            syncStatusBadgeLabel.textColor = .systemOrange
        case .connecting, .reconnecting:
            syncStatusBadgeLabel.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.2)
            syncStatusBadgeLabel.textColor = .systemYellow
        case .connected:
            let badge = connection.badgeText
            if badge == "Sync Conflict" {
                syncStatusBadgeLabel.backgroundColor = UIColor.systemRed.withAlphaComponent(0.2)
                syncStatusBadgeLabel.textColor = .systemRed
            } else if badge == "Pending Sync" || badge == "Local Saved" {
                syncStatusBadgeLabel.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.18)
                syncStatusBadgeLabel.textColor = .systemBlue
            } else {
                syncStatusBadgeLabel.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.18)
                syncStatusBadgeLabel.textColor = .systemGreen
            }
        }
    }

    private func renderSnapshot(_ snap: ViewEditorSnapshot) {
        isApplyingSnapshot = true
        defer { isApplyingSnapshot = false }

        let baseTitle = snap.originalItemId == nil ? "New View" : "Edit View"
        title = snap.dirty ? "\(baseTitle) •" : baseTitle

        // Validation & error banner
        var errorLines = snap.validationErrors
        if case let .error(err) = snap.phase {
            errorLines.append("[\(err.code.rawValue)] \(err.message)")
        }
        validationBannerView.isHidden = errorLines.isEmpty
        validationBannerLabel.text = errorLines.joined(separator: "\n")

        // OCC Conflict banner (3B-P1-10: real field-by-field diff + explicit resolution options)
        if case let .conflict(resolution) = snap.phase {
            conflictBannerView.isHidden = false
            let remoteVer = resolution.remoteVersion.map { "\($0.peerId):\($0.counter)" }.joined(separator: ",")
            let diffLines = Self.describeConflictDiff(local: resolution.localDraft, remote: resolution.currentRemote.spec)
            conflictComparisonLabel.text = """
            Concurrent edit detected on server (remote version: \(remoteVer)).
            Field-by-field differences (Local vs Remote):
            \(diffLines.joined(separator: "\n"))
            Choose an explicit resolution:
            """
        } else {
            conflictBannerView.isHidden = true
        }

        // Source change invalidation banner
        if !snap.sourceChangeImpact.isEmpty {
            sourceImpactBannerView.isHidden = false
            sourceImpactLabel.text = "Changing source invalidated existing rules:\n" + snap.sourceChangeImpact.summaryLines.joined(separator: "\n")
        } else {
            sourceImpactBannerView.isHidden = true
        }

        // Unresolved Pending Save-As banner (P1-01: explicit user retry required when not applied)
        if let pending = snap.pendingSaveAs {
            pendingSaveAsBannerView.isHidden = false
            if pending.reason == "confirmed_not_applied_awaiting_retry" {
                pendingSaveAsLabel.text = "Pending Save As \"\(pending.newName)\" was not created on the server. Confirm Retry Save As to retry with the original command ID."
            } else if let reason = pending.reason, !reason.isEmpty {
                pendingSaveAsLabel.text = "Pending Save As \"\(pending.newName)\" is unresolved (\(reason)). Confirm Retry Save As when ready."
            } else {
                pendingSaveAsLabel.text = "Pending Save As \"\(pending.newName)\" is awaiting confirmation."
            }
        } else {
            pendingSaveAsBannerView.isHidden = true
        }

        // Name & Source
        if nameTextField.text != snap.draft.name {
            nameTextField.text = snap.draft.name
        }
        if let srcIdx = Self.sourceOptions.firstIndex(where: { $0.source.kind == snap.draft.source.kind }) {
            sourceSegmentedControl.selectedSegmentIndex = srcIdx
        }

        // Filters
        renderFilters(snap.draft.query.predicate)

        // Groups
        renderGroups(snap.draft.query.groups, source: snap.draft.source.kind)

        // Scoped Orders
        ordersTableView.reloadData()
        let orderRowsHeight = CGFloat(max(1, snap.draft.query.orders.count)) * 56.0
        ordersTableHeightConstraint.constant = min(320, orderRowsHeight)
        if let rerandScope = snap.lastRerandomizedScope {
            rerandomizeNoticeLabel.isHidden = false
            let scopeStr = rerandScope.isEmpty ? "Root []" : "[\(rerandScope.joined(separator: ", "))]"
            rerandomizeNoticeLabel.text = "Last explicitly re-randomized scope: \(scopeStr)"
        } else {
            rerandomizeNoticeLabel.isHidden = true
        }

        // Layout, Fields & Actions
        switch snap.draft.presentation.layout {
        case .list: layoutSegmentedControl.selectedSegmentIndex = 0
        case .gallery: layoutSegmentedControl.selectedSegmentIndex = 1
        case .column: layoutSegmentedControl.selectedSegmentIndex = 2
        }
        renderPresentationFields(snap)
        renderInspectorFields(snap)
        renderActions(snap)

        // Finder Mount Publication
        let mount = snap.draft.mount
        mountPublishSwitch.isOn = mount?.publish ?? false
        let canTogglePublish = snap.permissions.canPublishMounts && mount != nil
        mountPublishSwitch.isEnabled = canTogglePublish
        if !snap.permissions.canPublishMounts {
            mountPermissionReasonLabel.isHidden = false
            mountPermissionReasonLabel.text = "Disabled: this workspace/account does not have Finder mount publish permission."
        } else if mount == nil {
            mountPermissionReasonLabel.isHidden = false
            mountPermissionReasonLabel.text = "No mount specification attached to this view (app presentation view only)."
        } else {
            mountPermissionReasonLabel.isHidden = true
        }
        let subrootText = mount?.subroot.joined(separator: "/") ?? ""
        if mountSubrootField.text != subrootText {
            mountSubrootField.text = subrootText
        }
        mountSubrootField.isEnabled = mount != nil

        if snap.mountConfirmationRequired {
            mountStatusLabel.text = "Mount changes require diff confirmation before Save."
            mountStatusLabel.textColor = .systemOrange
        } else if snap.mountChangesConfirmed {
            mountStatusLabel.text = "Mount changes confirmed and ready to Save."
            mountStatusLabel.textColor = .systemGreen
        } else if snap.mountPlanChanged {
            mountStatusLabel.text = "Mount plan modified."
            mountStatusLabel.textColor = .systemOrange
        } else {
            mountStatusLabel.text = "Mount plan unchanged."
            mountStatusLabel.textColor = .secondaryLabel
        }
        // Save & preview button states (3B-P0-3: disable Review/Confirm while previewing!)
        let isBusy: Bool
        switch snap.phase {
        case .saving, .previewing: isBusy = true
        default: isBusy = false
        }
        reviewMountDiffButton.isEnabled = !isBusy && mount != nil
        saveButton.isEnabled = !isBusy && snap.permissions.canWriteViews && snap.validationErrors.isEmpty
        saveAsButton.isEnabled = !isBusy
        retryPendingSaveAsButton.isEnabled = !isBusy && !host.isReadOnlyEnforced && snap.permissions.canWriteViews && snap.pendingSaveAs != nil
        previewButton.isEnabled = !isBusy

        // Isolated Live Preview
        renderPreview(snap)
    }

    private func humanizedFieldLabel(_ key: String) -> String {
        host.humanizeFieldLabel(key).label
    }

    private func humanizedActionLabel(_ key: String) -> String {
        host.humanizeActionLabel(key).label
    }

    private func naturalLanguageFilterSummary(for clause: AppPredicate) -> String {
        switch clause {
        case let .all(children):
            return children.map { naturalLanguageFilterSummary(for: $0) }.joined(separator: " and ")
        case let .any(children):
            return children.map { naturalLanguageFilterSummary(for: $0) }.joined(separator: " or ")
        case let .not(child):
            return "Not (\(naturalLanguageFilterSummary(for: child)))"
        case let .timeRange(range):
            let fieldName = humanizedFieldLabel(range.field)
            let startText = range.start.map { bound -> String in
                switch bound {
                case let .instantMs(ms):
                    return Date(timeIntervalSince1970: TimeInterval(ms) / 1000.0)
                        .formatted(date: .abbreviated, time: .omitted)
                case let .civilDay(y, m, d):
                    return String(format: "%04d-%02d-%02d", y, m, d)
                }
            }
            let endText = range.end.map { bound -> String in
                switch bound {
                case let .instantMs(ms):
                    return Date(timeIntervalSince1970: TimeInterval(ms) / 1000.0)
                        .formatted(date: .abbreviated, time: .omitted)
                case let .civilDay(y, m, d):
                    return String(format: "%04d-%02d-%02d", y, m, d)
                }
            }
            switch (startText, endText) {
            case let (s?, e?): return "\(fieldName) is between \(s) and \(e)"
            case let (s?, nil): return "\(fieldName) is on or after \(s)"
            case let (nil, e?): return "\(fieldName) is before \(e)"
            case (nil, nil): return "\(fieldName) is any date"
            }
        case let .field(fp):
            let fieldName = humanizedFieldLabel(fp.field)
            let opLabel = fp.op.naturalLanguageLabel
            switch fp.op {
            case .missing, .present:
                return "\(fieldName) \(opLabel)"
            default:
                let formattedValue: String
                if let val = fp.value {
                    switch val {
                    case let .bool(b):
                        formattedValue = b ? "Yes" : "No"
                    case let .int(i):
                        if fp.field.lowercased().contains("rating") {
                            formattedValue = host.formatRating100Label(i)
                        } else {
                            formattedValue = "\(i)"
                        }
                    case let .double(d):
                        formattedValue = "\(d)"
                    case let .string(s):
                        formattedValue = "\"\(s)\""
                    default:
                        formattedValue = (try? UiJson.encode(val)) ?? ""
                    }
                } else {
                    formattedValue = "None"
                }
                return "\(fieldName) \(opLabel) \(formattedValue)"
            }
        }
    }

    private func renderFilters(_ predicate: AppPredicate?) {
        filtersListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        let clauses = predicate?.flattenedClauses ?? []
        if clauses.isEmpty {
            let empty = UILabel()
            empty.font = .systemFont(ofSize: 12)
            empty.textColor = .secondaryLabel
            empty.text = "No active filters (matches all items from this source)."
            filtersListStack.addArrangedSubview(empty)
            clearFiltersButton.isEnabled = false
            return
        }
        clearFiltersButton.isEnabled = true
        for (idx, clause) in clauses.enumerated() {
            let row = UIStackView()
            row.axis = .horizontal
            row.spacing = 8
            row.alignment = .center

            let label = UILabel()
            label.font = .systemFont(ofSize: 13, weight: .regular)
            label.textColor = .label
            label.text = naturalLanguageFilterSummary(for: clause)
            label.numberOfLines = 0
            label.accessibilityIdentifier = "trove.editor.filter.\(idx)"

            let removeBtn = UIButton(type: .system)
            removeBtn.setImage(UIImage(systemName: "xmark.circle"), for: .normal)
            removeBtn.tintColor = .systemRed
            removeBtn.accessibilityIdentifier = "trove.editor.filter.remove.\(idx)"
            removeBtn.addAction(UIAction { [weak self] _ in
                guard let self else { return }
                var next = clauses
                guard next.indices.contains(idx) else { return }
                next.remove(at: idx)
                Task { @MainActor in
                    _ = await self.dispatch(.setPredicate(predicate: AppPredicate.combining(next)))
                }
            }, for: .touchUpInside)

            row.addArrangedSubview(label)
            row.addArrangedSubview(removeBtn)
            filtersListStack.addArrangedSubview(row)
        }
    }

    private func renderGroups(_ groups: [String], source: ViewSourceKind) {
        groupsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        if groups.isEmpty {
            let empty = UILabel()
            empty.font = .systemFont(ofSize: 12)
            empty.textColor = .secondaryLabel
            empty.text = "Flat list (no grouping)."
            groupsListStack.addArrangedSubview(empty)
        } else {
            for (idx, group) in groups.enumerated() {
                let row = UIStackView()
                row.axis = .horizontal
                row.spacing = 6
                row.alignment = .center

                let label = UILabel()
                label.font = .systemFont(ofSize: 13, weight: .medium)
                label.text = "Group \(idx + 1): \(humanizedFieldLabel(group))"
                label.accessibilityIdentifier = "trove.editor.group.\(idx)"

                let upBtn = UIButton(type: .system)
                upBtn.setImage(UIImage(systemName: "arrow.up"), for: .normal)
                upBtn.isEnabled = idx > 0
                upBtn.addAction(UIAction { [weak self] _ in
                    Task { @MainActor in
                        _ = await self?.dispatch(.reorderGroup(fromIndex: idx, toIndex: idx - 1))
                    }
                }, for: .touchUpInside)

                let downBtn = UIButton(type: .system)
                downBtn.setImage(UIImage(systemName: "arrow.down"), for: .normal)
                downBtn.isEnabled = idx + 1 < groups.count
                downBtn.addAction(UIAction { [weak self] _ in
                    Task { @MainActor in
                        _ = await self?.dispatch(.reorderGroup(fromIndex: idx, toIndex: idx + 1))
                    }
                }, for: .touchUpInside)

                let removeBtn = UIButton(type: .system)
                removeBtn.setImage(UIImage(systemName: "trash"), for: .normal)
                removeBtn.tintColor = .systemRed
                removeBtn.addAction(UIAction { [weak self] _ in
                    var next = groups
                    next.remove(at: idx)
                    Task { @MainActor in
                        _ = await self?.dispatch(.setGroups(groups: next))
                    }
                }, for: .touchUpInside)

                row.addArrangedSubview(label)
                row.addArrangedSubview(upBtn)
                row.addArrangedSubview(downBtn)
                row.addArrangedSubview(removeBtn)
                groupsListStack.addArrangedSubview(row)
            }
        }

        let groupable = ViewEditorCatalog.fields(for: source).filter { $0.groupable && !groups.contains($0.key) }
        addGroupButton.showsMenuAsPrimaryAction = true
        addGroupButton.isEnabled = !groupable.isEmpty
        addGroupButton.menu = UIMenu(
            title: "Add Group Level",
            children: groupable.map { opt in
                UIAction(title: humanizedFieldLabel(opt.key)) { [weak self] _ in
                    var next = groups
                    next.append(opt.key)
                    Task { @MainActor in
                        _ = await self?.dispatch(.setGroups(groups: next))
                    }
                }
            }
        )

        let sortable = ViewEditorCatalog.fields(for: source)
        addFieldOrderButton.showsMenuAsPrimaryAction = true
        addFieldOrderButton.menu = UIMenu(
            title: "Sort by Field",
            children: sortable.map { opt in
                let suffix = opt.isLive ? " (Live — Unsortable)" : ""
                return UIAction(title: "\(humanizedFieldLabel(opt.key))\(suffix)") { [weak self] _ in
                    let order = ScopedOrder(scope: groups, kind: .field(field: opt.key, direction: .desc))
                    Task { @MainActor in
                        _ = await self?.dispatch(.addOrder(order: order))
                    }
                }
            }
        )
    }

    private func renderPresentationFields(_ snap: ViewEditorSnapshot) {
        presentationFieldsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        let selectedKeys = Set(snap.draft.presentation.fields.map(\.key))
        let options = ViewEditorCatalog.fields(for: snap.draft.source.kind)

        for opt in options {
            let isSelected = selectedKeys.contains(opt.key)
            let isDenied = snap.permissions.deniedFieldKeys.contains(opt.key)
            let btn = makeChecklistButton(
                title: humanizedFieldLabel(opt.key) + (isDenied ? " (Restricted)" : ""),
                checked: isSelected,
                id: "trove.editor.field.\(opt.key)"
            ) { [weak self] in
                guard let self, let current = self.currentSnapshot else { return }
                var fields = current.draft.presentation.fields
                if let existingIdx = fields.firstIndex(where: { $0.key == opt.key }) {
                    fields.remove(at: existingIdx)
                } else {
                    fields.append(ViewFieldDisplay(key: opt.key, format: opt.defaultFormat))
                }
                let updated = ViewPresentation(
                    layout: current.draft.presentation.layout,
                    fields: fields,
                    inspector: current.draft.presentation.inspector
                )
                Task { @MainActor in
                    _ = await self.dispatch(.setPresentation(presentation: updated))
                }
            }
            presentationFieldsStack.addArrangedSubview(btn)
        }
    }

    private func renderInspectorFields(_ snap: ViewEditorSnapshot) {
        inspectorFieldsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        let selected = Set(snap.draft.presentation.inspector)
        let options = ViewEditorCatalog.fields(for: snap.draft.source.kind)
        for opt in options {
            let btn = makeChecklistButton(
                title: humanizedFieldLabel(opt.key),
                checked: selected.contains(opt.key),
                id: "trove.editor.inspector.\(opt.key)"
            ) { [weak self] in
                guard let self, let current = self.currentSnapshot else { return }
                var insp = current.draft.presentation.inspector
                if let idx = insp.firstIndex(of: opt.key) {
                    insp.remove(at: idx)
                } else {
                    insp.append(opt.key)
                }
                let updated = ViewPresentation(
                    layout: current.draft.presentation.layout,
                    fields: current.draft.presentation.fields,
                    inspector: insp
                )
                Task { @MainActor in
                    _ = await self.dispatch(.setPresentation(presentation: updated))
                }
            }
            inspectorFieldsStack.addArrangedSubview(btn)
        }
    }

    private func renderActions(_ snap: ViewEditorSnapshot) {
        actionsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        let selectedKeys = Set(snap.draft.actions.map(\.key))
        let options = ViewEditorCatalog.actions(for: snap.draft.source.kind)
        for opt in options {
            let btn = makeChecklistButton(
                title: humanizedActionLabel(opt.key),
                checked: selectedKeys.contains(opt.key),
                id: "trove.editor.action.\(opt.key)"
            ) { [weak self] in
                guard let self, let current = self.currentSnapshot else { return }
                var acts = current.draft.actions
                if let idx = acts.firstIndex(where: { $0.key == opt.key }) {
                    acts.remove(at: idx)
                } else {
                    acts.append(ViewActionSpec(key: opt.key, scope: opt.defaultScope, input: opt.defaultInput))
                }
                Task { @MainActor in
                    _ = await self.dispatch(.setActions(actions: acts))
                }
            }
            actionsListStack.addArrangedSubview(btn)
        }
    }

    private func renderPreview(_ snap: ViewEditorSnapshot) {
        if case .previewing = snap.phase {
            previewHeaderLabel.text = "Isolated Preview — Running query…"
        } else if let preview = snap.preview {
            previewHeaderLabel.text = "Isolated Preview — \(preview.totalRows) row(s), \(preview.sections.count) section(s)"
        } else {
            previewHeaderLabel.text = "Isolated Preview — Click Preview to inspect live results"
        }

        if let diff = snap.preview?.mountDiff {
            previewMountDiffSummaryLabel.isHidden = false
            previewMountDiffSummaryLabel.text = "Mount Diff: +\(diff.addedPaths.count) / -\(diff.removedPaths.count) / ~\(diff.renamedPaths.count) renamed · \(diff.conflicts.count) conflict(s)"
        } else {
            previewMountDiffSummaryLabel.isHidden = true
        }
        previewTableView.reloadData()
    }

    // MARK: - View Construction

    private func configureNavigationChrome() {
        syncStatusBadgeLabel.font = .systemFont(ofSize: 11, weight: .semibold)
        syncStatusBadgeLabel.layer.cornerRadius = 8
        syncStatusBadgeLabel.clipsToBounds = true
        syncStatusBadgeLabel.text = "  Connected  "
        syncStatusBadgeLabel.accessibilityIdentifier = "trove.editor.sync-badge"

        cancelButton.setTitle("Cancel", for: .normal)
        cancelButton.accessibilityIdentifier = "trove.editor.cancel"
        cancelButton.addTarget(self, action: #selector(handleCancelTapped), for: .touchUpInside)

        var previewCfg = UIButton.Configuration.tinted()
        previewCfg.title = "Preview"
        previewButton.configuration = previewCfg
        previewButton.accessibilityIdentifier = "trove.editor.preview"
        previewButton.addTarget(self, action: #selector(handlePreviewTapped), for: .touchUpInside)

        var saveAsCfg = UIButton.Configuration.tinted()
        saveAsCfg.title = "Save As…"
        saveAsButton.configuration = saveAsCfg
        saveAsButton.accessibilityIdentifier = "trove.editor.save-as"
        saveAsButton.addTarget(self, action: #selector(handleSaveAsTapped), for: .touchUpInside)

        var saveCfg = UIButton.Configuration.filled()
        saveCfg.title = "Save"
        saveButton.configuration = saveCfg
        saveButton.accessibilityIdentifier = "trove.editor.save"
        saveButton.addTarget(self, action: #selector(handleSaveTapped), for: .touchUpInside)

        navigationItem.leftBarButtonItem = UIBarButtonItem(customView: cancelButton)
        let rightStack = UIStackView(arrangedSubviews: [syncStatusBadgeLabel, previewButton, saveAsButton, saveButton])
        rightStack.axis = .horizontal
        rightStack.spacing = 8
        rightStack.alignment = .center
        navigationItem.rightBarButtonItem = UIBarButtonItem(customView: rightStack)
    }

    private func buildLayout() {
        mainSplitStack.axis = .horizontal
        mainSplitStack.spacing = 12
        mainSplitStack.distribution = .fill
        mainSplitStack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(mainSplitStack)

        formScrollView.translatesAutoresizingMaskIntoConstraints = false
        formStack.axis = .vertical
        formStack.spacing = 16
        formStack.translatesAutoresizingMaskIntoConstraints = false
        formScrollView.addSubview(formStack)

        previewContainer.translatesAutoresizingMaskIntoConstraints = false
        previewContainer.backgroundColor = .secondarySystemBackground
        previewContainer.layer.cornerRadius = 10
        previewContainer.accessibilityIdentifier = "trove.editor.preview-pane"

        mainSplitStack.addArrangedSubview(formScrollView)
        mainSplitStack.addArrangedSubview(previewContainer)

        NSLayoutConstraint.activate([
            mainSplitStack.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 8),
            mainSplitStack.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 12),
            mainSplitStack.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -12),
            mainSplitStack.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -8),

            formStack.topAnchor.constraint(equalTo: formScrollView.contentLayoutGuide.topAnchor, constant: 4),
            formStack.leadingAnchor.constraint(equalTo: formScrollView.frameLayoutGuide.leadingAnchor, constant: 4),
            formStack.trailingAnchor.constraint(equalTo: formScrollView.frameLayoutGuide.trailingAnchor, constant: -4),
            formStack.bottomAnchor.constraint(equalTo: formScrollView.contentLayoutGuide.bottomAnchor, constant: -16),

            previewContainer.widthAnchor.constraint(greaterThanOrEqualToConstant: 280),
        ])

        let previewWidthPref = previewContainer.widthAnchor.constraint(equalTo: mainSplitStack.widthAnchor, multiplier: 0.36)
        previewWidthPref.priority = .defaultHigh
        previewWidthPref.isActive = true

        buildBanners()
        buildIdentityCard()
        buildFiltersCard()
        buildGroupsCard()
        buildOrdersCard()
        buildPresentationCard()
        buildMountCard()
        buildPreviewPane()
    }

    private func buildBanners() {
        // Validation Banner
        validationBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.12)
        validationBannerView.layer.cornerRadius = 8
        validationBannerView.layer.borderWidth = 1
        validationBannerView.layer.borderColor = UIColor.systemRed.withAlphaComponent(0.4).cgColor
        validationBannerView.isHidden = true
        validationBannerView.accessibilityIdentifier = "trove.editor.validation-banner"
        validationBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        validationBannerLabel.textColor = .systemRed
        validationBannerLabel.numberOfLines = 0
        validationBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        validationBannerView.addSubview(validationBannerLabel)
        NSLayoutConstraint.activate([
            validationBannerLabel.topAnchor.constraint(equalTo: validationBannerView.topAnchor, constant: 10),
            validationBannerLabel.leadingAnchor.constraint(equalTo: validationBannerView.leadingAnchor, constant: 10),
            validationBannerLabel.trailingAnchor.constraint(equalTo: validationBannerView.trailingAnchor, constant: -10),
            validationBannerLabel.bottomAnchor.constraint(equalTo: validationBannerView.bottomAnchor, constant: -10),
        ])
        formStack.addArrangedSubview(validationBannerView)

        // OCC Conflict Banner
        conflictBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
        conflictBannerView.layer.cornerRadius = 8
        conflictBannerView.layer.borderWidth = 1
        conflictBannerView.layer.borderColor = UIColor.systemOrange.withAlphaComponent(0.5).cgColor
        conflictBannerView.isHidden = true
        conflictBannerView.accessibilityIdentifier = "trove.editor.conflict-banner"

        conflictComparisonLabel.font = .systemFont(ofSize: 12, weight: .medium)
        conflictComparisonLabel.numberOfLines = 0
        conflictComparisonLabel.accessibilityIdentifier = "trove.editor.conflict.comparison"

        var overwriteCfg = UIButton.Configuration.filled()
        overwriteCfg.title = "Overwrite Remote with Local"
        overwriteCfg.baseBackgroundColor = .systemOrange
        conflictRebaseRetryButton.configuration = overwriteCfg
        conflictRebaseRetryButton.accessibilityIdentifier = "trove.editor.conflict.rebase-retry"
        conflictRebaseRetryButton.addTarget(self, action: #selector(handleConflictRebaseRetry), for: .touchUpInside)

        var mergeCfg = UIButton.Configuration.tinted()
        mergeCfg.title = "Merge Remote Base + Local"
        conflictMergeRetryButton.configuration = mergeCfg
        conflictMergeRetryButton.accessibilityIdentifier = "trove.editor.conflict.merge-retry"
        conflictMergeRetryButton.addTarget(self, action: #selector(handleConflictMergeRetry), for: .touchUpInside)

        var saveAsCfg = UIButton.Configuration.tinted()
        saveAsCfg.title = "Save As New View"
        conflictSaveAsButton.configuration = saveAsCfg
        conflictSaveAsButton.accessibilityIdentifier = "trove.editor.conflict.save-as"
        conflictSaveAsButton.addTarget(self, action: #selector(handleConflictSaveAs), for: .touchUpInside)

        var discardCfg = UIButton.Configuration.plain()
        discardCfg.title = "Discard Local Changes"
        discardCfg.baseForegroundColor = .systemRed
        conflictDiscardButton.configuration = discardCfg
        conflictDiscardButton.accessibilityIdentifier = "trove.editor.conflict.discard"
        conflictDiscardButton.addTarget(self, action: #selector(handleConflictDiscard), for: .touchUpInside)

        let conflictBtns = UIStackView(arrangedSubviews: [
            conflictMergeRetryButton,
            conflictRebaseRetryButton,
            conflictSaveAsButton,
            conflictDiscardButton,
        ])
        conflictBtns.axis = .horizontal
        conflictBtns.spacing = 8

        let conflictStack = UIStackView(arrangedSubviews: [conflictComparisonLabel, conflictBtns])
        conflictStack.axis = .vertical
        conflictStack.spacing = 8
        conflictStack.translatesAutoresizingMaskIntoConstraints = false
        conflictBannerView.addSubview(conflictStack)
        NSLayoutConstraint.activate([
            conflictStack.topAnchor.constraint(equalTo: conflictBannerView.topAnchor, constant: 10),
            conflictStack.leadingAnchor.constraint(equalTo: conflictBannerView.leadingAnchor, constant: 10),
            conflictStack.trailingAnchor.constraint(equalTo: conflictBannerView.trailingAnchor, constant: -10),
            conflictStack.bottomAnchor.constraint(equalTo: conflictBannerView.bottomAnchor, constant: -10),
        ])
        formStack.addArrangedSubview(conflictBannerView)

        // Source Invalidation Banner
        sourceImpactBannerView.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.14)
        sourceImpactBannerView.layer.cornerRadius = 8
        sourceImpactBannerView.layer.borderWidth = 1
        sourceImpactBannerView.layer.borderColor = UIColor.systemOrange.withAlphaComponent(0.4).cgColor
        sourceImpactBannerView.isHidden = true
        sourceImpactBannerView.accessibilityIdentifier = "trove.editor.source-impact-banner"

        sourceImpactLabel.font = .systemFont(ofSize: 12)
        sourceImpactLabel.numberOfLines = 0

        var stripCfg = UIButton.Configuration.tinted()
        stripCfg.title = "Strip Invalid Rules"
        stripInvalidForSourceButton.configuration = stripCfg
        stripInvalidForSourceButton.accessibilityIdentifier = "trove.editor.source.strip-invalid"
        stripInvalidForSourceButton.addTarget(self, action: #selector(handleStripInvalidForSource), for: .touchUpInside)

        let impactStack = UIStackView(arrangedSubviews: [sourceImpactLabel, stripInvalidForSourceButton])
        impactStack.axis = .vertical
        impactStack.spacing = 8
        impactStack.alignment = .leading
        impactStack.translatesAutoresizingMaskIntoConstraints = false
        sourceImpactBannerView.addSubview(impactStack)
        NSLayoutConstraint.activate([
            impactStack.topAnchor.constraint(equalTo: sourceImpactBannerView.topAnchor, constant: 10),
            impactStack.leadingAnchor.constraint(equalTo: sourceImpactBannerView.leadingAnchor, constant: 10),
            impactStack.trailingAnchor.constraint(equalTo: sourceImpactBannerView.trailingAnchor, constant: -10),
            impactStack.bottomAnchor.constraint(equalTo: sourceImpactBannerView.bottomAnchor, constant: -10),
        ])
        formStack.addArrangedSubview(sourceImpactBannerView)

        // Unresolved Pending Save-As Banner (P1-01)
        pendingSaveAsBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.12)
        pendingSaveAsBannerView.layer.cornerRadius = 8
        pendingSaveAsBannerView.layer.borderWidth = 1
        pendingSaveAsBannerView.layer.borderColor = UIColor.systemBlue.withAlphaComponent(0.4).cgColor
        pendingSaveAsBannerView.isHidden = true
        pendingSaveAsBannerView.accessibilityIdentifier = "trove.editor.pending-save-as-banner"

        pendingSaveAsLabel.font = .systemFont(ofSize: 12, weight: .medium)
        pendingSaveAsLabel.numberOfLines = 0
        pendingSaveAsLabel.accessibilityIdentifier = "trove.editor.pending-save-as.label"

        var retrySaveAsCfg = UIButton.Configuration.filled()
        retrySaveAsCfg.title = "Retry Save As"
        retryPendingSaveAsButton.configuration = retrySaveAsCfg
        retryPendingSaveAsButton.accessibilityIdentifier = "trove.editor.retry-pending-save-as"
        retryPendingSaveAsButton.addTarget(self, action: #selector(handleRetryPendingSaveAs), for: .touchUpInside)

        let pendingSaveAsStack = UIStackView(arrangedSubviews: [pendingSaveAsLabel, retryPendingSaveAsButton])
        pendingSaveAsStack.axis = .vertical
        pendingSaveAsStack.spacing = 8
        pendingSaveAsStack.alignment = .leading
        pendingSaveAsStack.translatesAutoresizingMaskIntoConstraints = false
        pendingSaveAsBannerView.addSubview(pendingSaveAsStack)
        NSLayoutConstraint.activate([
            pendingSaveAsStack.topAnchor.constraint(equalTo: pendingSaveAsBannerView.topAnchor, constant: 10),
            pendingSaveAsStack.leadingAnchor.constraint(equalTo: pendingSaveAsBannerView.leadingAnchor, constant: 10),
            pendingSaveAsStack.trailingAnchor.constraint(equalTo: pendingSaveAsBannerView.trailingAnchor, constant: -10),
            pendingSaveAsStack.bottomAnchor.constraint(equalTo: pendingSaveAsBannerView.bottomAnchor, constant: -10),
        ])
        formStack.addArrangedSubview(pendingSaveAsBannerView)
    }

    private func buildIdentityCard() {
        nameTextField.borderStyle = .roundedRect
        nameTextField.placeholder = "View Name"
        nameTextField.accessibilityIdentifier = "trove.editor.name-field"
        nameTextField.addTarget(self, action: #selector(handleNameChanged), for: .editingChanged)

        sourceSegmentedControl.selectedSegmentIndex = 0
        sourceSegmentedControl.accessibilityIdentifier = "trove.editor.source-segment"
        sourceSegmentedControl.addTarget(self, action: #selector(handleSourceChanged), for: .valueChanged)

        formStack.addArrangedSubview(makeCard(title: "View Details & Source", views: [
            nameTextField,
            sourceSegmentedControl,
        ]))
    }

    private func buildFiltersCard() {
        filtersListStack.axis = .vertical
        filtersListStack.spacing = 6

        minStarsStepper.minimumValue = 1
        minStarsStepper.maximumValue = 5
        minStarsStepper.value = 4
        minStarsStepper.addTarget(self, action: #selector(handleMinStarsStepperChanged), for: .valueChanged)

        var starsCfg = UIButton.Configuration.tinted()
        starsCfg.title = "+ ≥ 4 ★"
        minStarsButton.configuration = starsCfg
        minStarsButton.accessibilityIdentifier = "trove.editor.filter.add-min-stars"
        minStarsButton.addTarget(self, action: #selector(handleAddMinStars), for: .touchUpInside)

        var unratedCfg = UIButton.Configuration.tinted()
        unratedCfg.title = "+ Unrated"
        unratedFilterButton.configuration = unratedCfg
        unratedFilterButton.accessibilityIdentifier = "trove.editor.filter.add-unrated"
        unratedFilterButton.addTarget(self, action: #selector(handleAddUnrated), for: .touchUpInside)

        var videoCfg = UIButton.Configuration.tinted()
        videoCfg.title = "+ Has Video"
        hasVideoFilterButton.configuration = videoCfg
        hasVideoFilterButton.accessibilityIdentifier = "trove.editor.filter.add-has-video"
        hasVideoFilterButton.addTarget(self, action: #selector(handleAddHasVideo), for: .touchUpInside)

        var imgCfg = UIButton.Configuration.tinted()
        imgCfg.title = "+ Has Image"
        hasImageFilterButton.configuration = imgCfg
        hasImageFilterButton.accessibilityIdentifier = "trove.editor.filter.add-has-image"
        hasImageFilterButton.addTarget(self, action: #selector(handleAddHasImage), for: .touchUpInside)

        clearFiltersButton.setTitle("Clear All", for: .normal)
        clearFiltersButton.tintColor = .systemRed
        clearFiltersButton.accessibilityIdentifier = "trove.editor.filter.clear-all"
        clearFiltersButton.addTarget(self, action: #selector(handleClearFilters), for: .touchUpInside)

        let quickRow = UIStackView(arrangedSubviews: [minStarsStepper, minStarsButton, unratedFilterButton, hasVideoFilterButton, hasImageFilterButton, clearFiltersButton])
        quickRow.axis = .horizontal
        quickRow.spacing = 6
        quickRow.alignment = .center

        customFilterFieldInput.borderStyle = .roundedRect
        customFilterFieldInput.placeholder = "Field (e.g. Source)"
        customFilterFieldInput.accessibilityIdentifier = "trove.editor.filter.custom-field"
        customFilterOpControl.selectedSegmentIndex = 0
        customFilterValueInput.borderStyle = .roundedRect
        customFilterValueInput.placeholder = "Value"
        customFilterValueInput.accessibilityIdentifier = "trove.editor.filter.custom-value"

        var addCustomCfg = UIButton.Configuration.bordered()
        addCustomCfg.title = "Add Rule"
        addCustomFilterButton.configuration = addCustomCfg
        addCustomFilterButton.accessibilityIdentifier = "trove.editor.filter.add-custom"
        addCustomFilterButton.addTarget(self, action: #selector(handleAddCustomFilter), for: .touchUpInside)

        let customRow = UIStackView(arrangedSubviews: [customFilterFieldInput, customFilterOpControl, customFilterValueInput, addCustomFilterButton])
        customRow.axis = .horizontal
        customRow.spacing = 6

        formStack.addArrangedSubview(makeCard(title: "Filter Rules", views: [
            filtersListStack,
            quickRow,
            customRow,
        ]))
    }

    private func buildGroupsCard() {
        groupsListStack.axis = .vertical
        groupsListStack.spacing = 6

        var addGroupCfg = UIButton.Configuration.tinted()
        addGroupCfg.title = "+ Add Group Level"
        addGroupButton.configuration = addGroupCfg
        addGroupButton.accessibilityIdentifier = "trove.editor.group.add"

        formStack.addArrangedSubview(makeCard(title: "Grouping", views: [
            groupsListStack,
            addGroupButton,
        ]))
    }

    private func buildOrdersCard() {
        ordersTableView.dataSource = self
        ordersTableView.delegate = self
        ordersTableView.dragDelegate = self
        ordersTableView.dropDelegate = self
        ordersTableView.dragInteractionEnabled = true
        ordersTableView.rowHeight = 56
        ordersTableView.layer.cornerRadius = 6
        ordersTableView.layer.borderColor = UIColor.separator.cgColor
        ordersTableView.layer.borderWidth = 0.5
        ordersTableView.translatesAutoresizingMaskIntoConstraints = false
        ordersTableView.accessibilityIdentifier = "trove.editor.orders-table"
        ordersTableView.register(ScopedOrderCell.self, forCellReuseIdentifier: ScopedOrderCell.reuseId)
        ordersTableHeightConstraint = ordersTableView.heightAnchor.constraint(equalToConstant: 112)
        ordersTableHeightConstraint.isActive = true

        var addFieldCfg = UIButton.Configuration.tinted()
        addFieldCfg.title = "+ Add Field Order"
        addFieldOrderButton.configuration = addFieldCfg
        addFieldOrderButton.accessibilityIdentifier = "trove.editor.order.add-field"

        var addRandCfg = UIButton.Configuration.tinted()
        addRandCfg.title = "+ Add Random Order"
        addRandomOrderButton.configuration = addRandCfg
        addRandomOrderButton.accessibilityIdentifier = "trove.editor.order.add-random"
        addRandomOrderButton.addTarget(self, action: #selector(handleAddRandomOrder), for: .touchUpInside)

        rerandomizeNoticeLabel.font = .systemFont(ofSize: 11, weight: .medium)
        rerandomizeNoticeLabel.textColor = .secondaryLabel
        rerandomizeNoticeLabel.isHidden = true
        rerandomizeNoticeLabel.accessibilityIdentifier = "trove.editor.order.rerandomize-notice"

        let orderButtons = UIStackView(arrangedSubviews: [addFieldOrderButton, addRandomOrderButton])
        orderButtons.axis = .horizontal
        orderButtons.spacing = 8

        formStack.addArrangedSubview(makeCard(title: "Sort Order (Drag to Reorder)", views: [
            ordersTableView,
            orderButtons,
            rerandomizeNoticeLabel,
        ]))
    }

    private func buildPresentationCard() {
        layoutSegmentedControl.selectedSegmentIndex = 0
        layoutSegmentedControl.accessibilityIdentifier = "trove.editor.layout-segment"
        layoutSegmentedControl.addTarget(self, action: #selector(handleLayoutChanged), for: .valueChanged)

        presentationFieldsStack.axis = .vertical
        presentationFieldsStack.spacing = 4
        inspectorFieldsStack.axis = .vertical
        inspectorFieldsStack.spacing = 4
        actionsListStack.axis = .vertical
        actionsListStack.spacing = 4

        let fieldsHeader = makeSubheader("Visible Columns")
        let inspectorHeader = makeSubheader("Inspector Details")
        let actionsHeader = makeSubheader("Available Actions")

        formStack.addArrangedSubview(makeCard(title: "Display & Actions", views: [
            layoutSegmentedControl,
            fieldsHeader,
            presentationFieldsStack,
            inspectorHeader,
            inspectorFieldsStack,
            actionsHeader,
            actionsListStack,
        ]))
    }

    private func buildMountCard() {
        let publishLabel = UILabel()
        publishLabel.font = .systemFont(ofSize: 13, weight: .medium)
        publishLabel.text = "Publish Finder Directory Mount"

        mountPublishSwitch.accessibilityIdentifier = "trove.editor.mount.publish-switch"
        mountPublishSwitch.addTarget(self, action: #selector(handleMountPublishToggled), for: .valueChanged)

        let publishRow = UIStackView(arrangedSubviews: [publishLabel, mountPublishSwitch])
        publishRow.axis = .horizontal
        publishRow.alignment = .center

        mountPermissionReasonLabel.font = .systemFont(ofSize: 11)
        mountPermissionReasonLabel.textColor = .systemOrange
        mountPermissionReasonLabel.numberOfLines = 0
        mountPermissionReasonLabel.accessibilityIdentifier = "trove.editor.mount.permission-reason"

        mountSubrootField.borderStyle = .roundedRect
        mountSubrootField.placeholder = "Mount subroot path (e.g. imported-files)"
        mountSubrootField.accessibilityIdentifier = "trove.editor.mount.subroot-field"
        mountSubrootField.addTarget(self, action: #selector(handleMountSubrootChanged), for: .editingDidEnd)

        mountStatusLabel.font = .systemFont(ofSize: 12, weight: .medium)
        mountStatusLabel.numberOfLines = 0
        mountStatusLabel.accessibilityIdentifier = "trove.editor.mount.status"

        var diffCfg = UIButton.Configuration.tinted()
        diffCfg.title = "Review Mount Diff…"
        reviewMountDiffButton.configuration = diffCfg
        reviewMountDiffButton.accessibilityIdentifier = "trove.editor.mount.review-diff"
        reviewMountDiffButton.addTarget(self, action: #selector(handleReviewMountDiff), for: .touchUpInside)

        formStack.addArrangedSubview(makeCard(title: "Finder Mount Publication", views: [
            publishRow,
            mountPermissionReasonLabel,
            mountSubrootField,
            mountStatusLabel,
            reviewMountDiffButton,
        ]))
    }

    private func buildPreviewPane() {
        previewHeaderLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        previewHeaderLabel.numberOfLines = 0
        previewHeaderLabel.translatesAutoresizingMaskIntoConstraints = false
        previewHeaderLabel.accessibilityIdentifier = "trove.editor.preview.header"

        previewMountDiffSummaryLabel.font = .systemFont(ofSize: 11, weight: .medium)
        previewMountDiffSummaryLabel.textColor = .systemOrange
        previewMountDiffSummaryLabel.numberOfLines = 0
        previewMountDiffSummaryLabel.isHidden = true
        previewMountDiffSummaryLabel.translatesAutoresizingMaskIntoConstraints = false

        previewTableView.dataSource = self
        previewTableView.delegate = self
        previewTableView.backgroundColor = .clear
        previewTableView.translatesAutoresizingMaskIntoConstraints = false
        previewTableView.accessibilityIdentifier = "trove.editor.preview.table"
        previewTableView.register(UITableViewCell.self, forCellReuseIdentifier: "PreviewRowCell")

        let stack = UIStackView(arrangedSubviews: [previewHeaderLabel, previewMountDiffSummaryLabel, previewTableView])
        stack.axis = .vertical
        stack.spacing = 8
        stack.translatesAutoresizingMaskIntoConstraints = false
        previewContainer.addSubview(stack)

        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: previewContainer.topAnchor, constant: 12),
            stack.leadingAnchor.constraint(equalTo: previewContainer.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: previewContainer.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: previewContainer.bottomAnchor, constant: -12),
        ])
    }

    private func makeCard(title: String, views: [UIView]) -> UIView {
        let card = UIView()
        card.backgroundColor = .secondarySystemBackground
        card.layer.cornerRadius = 12
        card.layer.cornerCurve = .continuous
        card.layer.borderWidth = 0.5
        card.layer.borderColor = UIColor.separator.withAlphaComponent(0.55).cgColor

        let titleLabel = UILabel()
        titleLabel.font = .systemFont(ofSize: 13.5, weight: .semibold)
        titleLabel.textColor = .label
        titleLabel.text = title

        let stack = UIStackView(arrangedSubviews: [titleLabel] + views)
        stack.axis = .vertical
        stack.spacing = 10
        stack.translatesAutoresizingMaskIntoConstraints = false
        card.addSubview(stack)

        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: card.topAnchor, constant: 14),
            stack.leadingAnchor.constraint(equalTo: card.leadingAnchor, constant: 14),
            stack.trailingAnchor.constraint(equalTo: card.trailingAnchor, constant: -14),
            stack.bottomAnchor.constraint(equalTo: card.bottomAnchor, constant: -14),
        ])
        return card
    }

    private func makeSubheader(_ text: String) -> UILabel {
        let label = UILabel()
        label.font = .systemFont(ofSize: 12, weight: .semibold)
        label.textColor = .secondaryLabel
        label.text = text
        return label
    }

    private func makeChecklistButton(title: String, checked: Bool, id: String, onTap: @escaping () -> Void) -> UIButton {
        let btn = UIButton(type: .system)
        var cfg = UIButton.Configuration.plain()
        cfg.title = title
        cfg.image = UIImage(systemName: checked ? "checkmark.square.fill" : "square")
        cfg.imagePadding = 6
        cfg.contentInsets = NSDirectionalEdgeInsets(top: 3, leading: 4, bottom: 3, trailing: 4)
        cfg.baseForegroundColor = checked ? .tintColor : .label
        btn.configuration = cfg
        btn.contentHorizontalAlignment = .leading
        btn.accessibilityIdentifier = id
        btn.addAction(UIAction { _ in onTap() }, for: .touchUpInside)
        return btn
    }

    // MARK: - Actions

    @objc private func handleCancelTapped() {
        Task { @MainActor in
            _ = await dispatch(.cancel)
            await closeEditorAndDismiss()
        }
    }

    @objc private func handlePreviewTapped() {
        Task { @MainActor in
            _ = await dispatch(.requestPreview)
        }
    }

    @objc private func handleSaveTapped() {
        Task { @MainActor in
            await triggerSave()
        }
    }

    @objc private func handleSaveAsTapped() {
        let defaultName = (currentSnapshot?.draft.name ?? "View") + " Copy"
        if view.window == nil {
            Task { @MainActor in await triggerSaveAs(newName: defaultName) }
            return
        }
        let alert = UIAlertController(
            title: "Save As New View",
            message: "Creates an independent view in an unpinned tab without Finder mount publication.",
            preferredStyle: .alert
        )
        alert.addTextField { tf in
            tf.text = defaultName
            tf.placeholder = "New View Name"
        }
        alert.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        alert.addAction(UIAlertAction(title: "Save As", style: .default) { [weak self] _ in
            let chosen = alert.textFields?.first?.text ?? defaultName
            Task { @MainActor in
                await self?.triggerSaveAs(newName: chosen)
            }
        })
        present(alert, animated: true)
    }

    @objc private func handleConflictRebaseRetry() {
        Task { @MainActor in
            await triggerConflictRebaseRetry()
        }
    }

    @objc private func handleConflictMergeRetry() {
        Task { @MainActor in
            await triggerConflictMergeRetry()
        }
    }

    private static func describeConflictDiff(local: ViewSpec, remote: ViewSpec) -> [String] {
        var diffs: [String] = []
        if local.name != remote.name {
            diffs.append("• Name: local \"\(local.name)\" vs remote \"\(remote.name)\"")
        }
        if local.source != remote.source {
            diffs.append("• Source: local \(local.source.kind.rawValue) vs remote \(remote.source.kind.rawValue)")
        }
        if local.query.predicate != remote.query.predicate {
            let l = local.query.predicate?.displaySummary ?? "(none)"
            let r = remote.query.predicate?.displaySummary ?? "(none)"
            diffs.append("• Filters: local [\(l)] vs remote [\(r)]")
        }
        if local.query.groups != remote.query.groups {
            diffs.append("• Groups: local [\(local.query.groups.joined(separator: ", "))] vs remote [\(remote.query.groups.joined(separator: ", "))]")
        }
        if local.query.orders != remote.query.orders {
            diffs.append("• Orders: local \(local.query.orders.count) rule(s) vs remote \(remote.query.orders.count) rule(s)")
        }
        if local.presentation.layout != remote.presentation.layout {
            diffs.append("• Layout: local \(local.presentation.layout.rawValue) vs remote \(remote.presentation.layout.rawValue)")
        }
        if local.presentation.fields != remote.presentation.fields {
            let lf = local.presentation.fields.map(\.key).joined(separator: ", ")
            let rf = remote.presentation.fields.map(\.key).joined(separator: ", ")
            diffs.append("• Fields: local [\(lf)] vs remote [\(rf)]")
        }
        if local.presentation.inspector != remote.presentation.inspector {
            diffs.append("• Inspector: local [\(local.presentation.inspector.joined(separator: ", "))] vs remote [\(remote.presentation.inspector.joined(separator: ", "))]")
        }
        if local.actions != remote.actions {
            let la = local.actions.map(\.key).joined(separator: ", ")
            let ra = remote.actions.map(\.key).joined(separator: ", ")
            diffs.append("• Actions: local [\(la)] vs remote [\(ra)]")
        }
        if local.mount != remote.mount {
            let lm = local.mount.map { "publish=\($0.publish), subroot=/\($0.subroot.joined(separator: "/"))" } ?? "none"
            let rm = remote.mount.map { "publish=\($0.publish), subroot=/\($0.subroot.joined(separator: "/"))" } ?? "none"
            diffs.append("• Mount: local (\(lm)) vs remote (\(rm))")
        }
        if diffs.isEmpty {
            diffs.append("• Identical fields (version metadata changed remotely).")
        }
        return diffs
    }

    private static func mergeConflictDraft(base: ViewSpec?, local: ViewSpec, remote: ViewSpec) -> ViewSpec {
        guard let base else {
            return ViewSpec(
                version: remote.version,
                name: local.name,
                source: local.source,
                query: local.query,
                presentation: local.presentation,
                actions: local.actions,
                mount: remote.mount ?? local.mount
            )
        }
        let mergedName = (local.name != base.name) ? local.name : remote.name
        let mergedSource = (local.source != base.source) ? local.source : remote.source
        let mergedPredicate = (local.query.predicate != base.query.predicate) ? local.query.predicate : remote.query.predicate
        let mergedGroups = (local.query.groups != base.query.groups) ? local.query.groups : remote.query.groups
        let mergedOrders = (local.query.orders != base.query.orders) ? local.query.orders : remote.query.orders
        let mergedGroupTz = (local.query.groupTz != base.query.groupTz) ? local.query.groupTz : remote.query.groupTz
        let mergedLayout = (local.presentation.layout != base.presentation.layout) ? local.presentation.layout : remote.presentation.layout
        let mergedFields = (local.presentation.fields != base.presentation.fields) ? local.presentation.fields : remote.presentation.fields
        let mergedInspector = (local.presentation.inspector != base.presentation.inspector) ? local.presentation.inspector : remote.presentation.inspector
        let mergedActions = (local.actions != base.actions) ? local.actions : remote.actions
        let mergedMount = (local.mount != base.mount) ? local.mount : remote.mount
        return ViewSpec(
            version: max(local.version, remote.version),
            name: mergedName,
            source: mergedSource,
            query: AppViewQuery(predicate: mergedPredicate, groups: mergedGroups, orders: mergedOrders, groupTz: mergedGroupTz),
            presentation: ViewPresentation(layout: mergedLayout, fields: mergedFields, inspector: mergedInspector),
            actions: mergedActions,
            mount: mergedMount
        )
    }

    @objc private func handleConflictSaveAs() {
        let name = (currentSnapshot?.draft.name ?? "View") + " (Local Copy)"
        Task { @MainActor in
            await triggerSaveAs(newName: name)
        }
    }

    @objc private func handleConflictDiscard() {
        Task { @MainActor in
            await triggerConflictDiscard()
        }
    }

    @objc private func handleStripInvalidForSource() {
        Task { @MainActor in
            _ = await dispatch(.stripInvalidForSource)
        }
    }

    @objc private func handleRetryPendingSaveAs() {
        Task { @MainActor in
            await triggerRetryPendingSaveAs()
        }
    }

    @objc private func handleNameChanged() {
        guard !isApplyingSnapshot else { return }
        let next = nameTextField.text ?? ""
        Task { @MainActor in
            _ = await dispatch(.setName(name: next))
        }
    }

    @objc private func handleSourceChanged() {
        guard !isApplyingSnapshot else { return }
        let idx = sourceSegmentedControl.selectedSegmentIndex
        guard Self.sourceOptions.indices.contains(idx) else { return }
        let source = Self.sourceOptions[idx].source
        Task { @MainActor in
            _ = await dispatch(.changeSource(source: source))
        }
    }

    @objc private func handleMinStarsStepperChanged() {
        let stars = Int(minStarsStepper.value)
        minStarsButton.configuration?.title = "+ ≥ \(stars) ★"
    }

    @objc private func handleAddMinStars() {
        let stars = UInt8(clamping: Int(minStarsStepper.value))
        Task { @MainActor in
            _ = await dispatch(.addMinStarsFilter(minStars: stars))
        }
    }

    @objc private func handleAddUnrated() {
        Task { @MainActor in
            _ = await dispatch(.addUnratedFilter)
        }
    }

    @objc private func handleAddHasVideo() {
        Task { @MainActor in
            _ = await dispatch(.addMediaPresenceFilter(field: "work.hasVideo", required: true))
        }
    }

    @objc private func handleAddHasImage() {
        Task { @MainActor in
            _ = await dispatch(.addMediaPresenceFilter(field: "work.hasImage", required: true))
        }
    }

    @objc private func handleClearFilters() {
        Task { @MainActor in
            _ = await dispatch(.setPredicate(predicate: nil))
        }
    }

    @objc private func handleAddCustomFilter() {
        let field = (customFilterFieldInput.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        guard !field.isEmpty else { return }
        let ops: [FieldOp] = [.eq, .gte, .contains, .present, .missing]
        let op = ops[safe: customFilterOpControl.selectedSegmentIndex] ?? .eq
        let rawValue = (customFilterValueInput.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let jsonValue: JSONValue?
        switch op {
        case .present, .missing:
            jsonValue = nil
        default:
            if rawValue == "true" { jsonValue = .bool(true) }
            else if rawValue == "false" { jsonValue = .bool(false) }
            else if let i = Int64(rawValue) { jsonValue = .int(i) }
            else { jsonValue = .string(rawValue) }
        }
        var clauses = currentSnapshot?.draft.query.predicate?.flattenedClauses ?? []
        clauses.append(.field(FieldPredicate(field: field, op: op, value: jsonValue)))
        Task { @MainActor in
            _ = await dispatch(.setPredicate(predicate: AppPredicate.combining(clauses)))
        }
    }

    @objc private func handleAddRandomOrder() {
        let scope = currentSnapshot?.draft.query.groups ?? []
        Task { @MainActor in
            _ = await dispatch(.addRandomOrder(scope: scope, seed: nil))
        }
    }

    @objc private func handleLayoutChanged() {
        guard !isApplyingSnapshot else { return }
        let layouts: [ViewLayout] = [.list, .gallery, .column]
        let layout = layouts[safe: layoutSegmentedControl.selectedSegmentIndex] ?? .list
        Task { @MainActor in
            _ = await dispatch(.setLayout(layout: layout))
        }
    }

    @objc private func handleMountPublishToggled() {
        guard !isApplyingSnapshot,
              let snap = currentSnapshot,
              snap.permissions.canPublishMounts,
              let mount = snap.draft.mount
        else { return }
        // 3B-P0-3: Immediately clear/dismiss any stale mount confirmation sheet on mount edit.
        pendingMountDiffPresentation = false
        dismissMountDiffSheet()
        let updated = mount.with(publish: mountPublishSwitch.isOn)
        Task { @MainActor in
            _ = await dispatch(.setMount(mount: updated))
        }
    }

    @objc private func handleMountSubrootChanged() {
        guard !isApplyingSnapshot, let mount = currentSnapshot?.draft.mount else { return }
        pendingMountDiffPresentation = false
        dismissMountDiffSheet()
        let raw = (mountSubrootField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let components = raw.isEmpty ? [] : raw.split(separator: "/").map(String.init)
        let updated = mount.with(subroot: components)
        Task { @MainActor in
            _ = await dispatch(.setMount(mount: updated))
        }
    }

    @objc private func handleReviewMountDiff() {
        guard let snap = currentSnapshot else { return }
        if case .previewing = snap.phase { return }
        saveAfterMountConfirm = false
        if let diff = snap.preview?.mountDiff {
            presentMountDiffConfirmation(diff: diff, snapshot: snap)
        } else {
            pendingMountDiffPresentation = true
            Task { @MainActor in
                _ = await dispatch(.requestPreview)
            }
        }
    }
}

// MARK: - UITableViewDataSource, Delegate & Native Drag/Drop Reorder

extension ViewEditorViewController: UITableViewDataSource, UITableViewDelegate, UITableViewDragDelegate, UITableViewDropDelegate {
    func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        if tableView === ordersTableView {
            return currentSnapshot?.draft.query.orders.count ?? 0
        }
        return currentSnapshot?.preview?.rows.count ?? 0
    }

    func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        if tableView === ordersTableView {
            guard let cell = tableView.dequeueReusableCell(withIdentifier: ScopedOrderCell.reuseId, for: indexPath) as? ScopedOrderCell,
                  let snap = currentSnapshot,
                  snap.draft.query.orders.indices.contains(indexPath.row)
            else {
                return UITableViewCell()
            }
            let idx = indexPath.row
            let order = snap.draft.query.orders[idx]
            let targetDesc = snap.orderTargets.first(where: { $0.orderIndex == idx })
            let groups = snap.draft.query.groups
            var validScopes: [[String]] = [[]]
            for depth in 0 ..< groups.count {
                validScopes.append(Array(groups.prefix(depth + 1)))
            }
            cell.configure(
                index: idx,
                order: order,
                targetDescription: targetDesc,
                validScopes: validScopes,
                humanizeField: { [weak self] key in
                    self?.humanizedFieldLabel(key) ?? key
                },
                onSelectScope: { [weak self] newScope in
                    Task { @MainActor in
                        _ = await self?.dispatch(.setOrderScope(index: idx, scope: newScope))
                    }
                },
                onToggleDirection: { [weak self] nextDir in
                    Task { @MainActor in
                        _ = await self?.dispatch(.setOrderDirection(index: idx, direction: nextDir))
                    }
                },
                onRerandomize: { [weak self] in
                    Task { @MainActor in
                        await self?.triggerRerandomize(orderIndex: idx)
                    }
                },
                onRemove: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.dispatch(.removeOrder(index: idx))
                    }
                }
            )
            return cell
        }

        let cell = tableView.dequeueReusableCell(withIdentifier: "PreviewRowCell", for: indexPath)
        var config = cell.defaultContentConfiguration()
        if let row = currentSnapshot?.preview?.rows[safe: indexPath.row] {
            config.text = row.title
            let badgesText = row.badges.map(\.label).joined(separator: " · ")
            config.secondaryText = [row.subtitle, badgesText.isEmpty ? nil : badgesText]
                .compactMap { $0 }
                .joined(separator: " — ")
        }
        cell.contentConfiguration = config
        cell.backgroundColor = .clear
        return cell
    }

    func tableView(_ tableView: UITableView, itemsForBeginning session: any UIDragSession, at indexPath: IndexPath) -> [UIDragItem] {
        guard tableView === ordersTableView else { return [] }
        let provider = NSItemProvider(object: "\(indexPath.row)" as NSString)
        let item = UIDragItem(itemProvider: provider)
        item.localObject = indexPath.row
        return [item]
    }

    func tableView(
        _ tableView: UITableView,
        dropSessionDidUpdate session: any UIDropSession,
        withDestinationIndexPath destinationIndexPath: IndexPath?
    ) -> UITableViewDropProposal {
        guard tableView === ordersTableView, session.localDragSession != nil else {
            return UITableViewDropProposal(operation: .forbidden)
        }
        return UITableViewDropProposal(operation: .move, intent: .insertAtDestinationIndexPath)
    }

    func tableView(_ tableView: UITableView, performDropWith coordinator: any UITableViewDropCoordinator) {
        guard tableView === ordersTableView,
              let dropItem = coordinator.items.first,
              let sourceIndex = dropItem.dragItem.localObject as? Int
        else { return }
        let count = currentSnapshot?.draft.query.orders.count ?? 0
        let destRow = min(max(0, coordinator.destinationIndexPath?.row ?? max(0, count - 1)), max(0, count - 1))
        Task { @MainActor in
            await reorderOrder(from: sourceIndex, to: destRow)
        }
    }
}

// MARK: - Scoped Order Cell

private final class ScopedOrderCell: UITableViewCell {
    static let reuseId = "TroveScopedOrderCell"

    private let titleLabel = UILabel()
    private let targetLabel = UILabel()
    private let scopeButton = UIButton(type: .system)
    private let actionButton = UIButton(type: .system)
    private let removeButton = UIButton(type: .system)

    private var onToggleDirection: ((OrderDirection) -> Void)?
    private var onRerandomize: (() -> Void)?
    private var onRemove: (() -> Void)?
    private var currentOrder: ScopedOrder?

    override init(style: UITableViewCell.CellStyle, reuseIdentifier: String?) {
        super.init(style: style, reuseIdentifier: reuseIdentifier)
        selectionStyle = .none

        titleLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        targetLabel.font = .systemFont(ofSize: 11)
        targetLabel.textColor = .secondaryLabel

        let textStack = UIStackView(arrangedSubviews: [titleLabel, targetLabel])
        textStack.axis = .vertical
        textStack.spacing = 2

        scopeButton.showsMenuAsPrimaryAction = true
        actionButton.addTarget(self, action: #selector(handlePrimaryAction), for: .touchUpInside)

        removeButton.setImage(UIImage(systemName: "minus.circle"), for: .normal)
        removeButton.tintColor = .systemRed
        removeButton.addTarget(self, action: #selector(handleRemove), for: .touchUpInside)

        let row = UIStackView(arrangedSubviews: [textStack, scopeButton, actionButton, removeButton])
        row.axis = .horizontal
        row.spacing = 8
        row.alignment = .center
        row.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(row)

        NSLayoutConstraint.activate([
            row.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 6),
            row.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 10),
            row.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -10),
            row.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -6),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        index: Int,
        order: ScopedOrder,
        targetDescription: OrderTargetDescription?,
        validScopes: [[String]],
        humanizeField: (String) -> String,
        onSelectScope: @escaping ([String]) -> Void,
        onToggleDirection: @escaping (OrderDirection) -> Void,
        onRerandomize: @escaping () -> Void,
        onRemove: @escaping () -> Void
    ) {
        self.currentOrder = order
        self.onToggleDirection = onToggleDirection
        self.onRerandomize = onRerandomize
        self.onRemove = onRemove

        let humanScope = order.scope.map(humanizeField)
        let scopeText = humanScope.isEmpty ? "All Items" : "Within \(humanScope.joined(separator: " › "))"
        scopeButton.setTitle(scopeText, for: .normal)
        scopeButton.menu = UIMenu(
            title: "Sort Scope",
            children: validScopes.map { candidate in
                let humanCandidate = candidate.map(humanizeField)
                let label = humanCandidate.isEmpty ? "All Items" : "Within \(humanCandidate.joined(separator: " › "))"
                return UIAction(title: label, state: candidate == order.scope ? .on : .off) { _ in
                    onSelectScope(candidate)
                }
            }
        )

        if let desc = targetDescription {
            targetLabel.text = desc.humanLabel
            targetLabel.textColor = desc.scopeValid ? .secondaryLabel : .systemRed
        } else {
            targetLabel.text = scopeText
            targetLabel.textColor = .secondaryLabel
        }

        switch order.kind {
        case let .field(field, direction):
            let dirText = direction == .asc ? "Ascending" : "Descending"
            titleLabel.text = "#\(index + 1) \(humanizeField(field)) (\(dirText))"
            actionButton.setTitle(direction == .asc ? "Ascending ↑" : "Descending ↓", for: .normal)
            actionButton.accessibilityIdentifier = "trove.editor.order.direction.\(index)"
        case .random:
            titleLabel.text = "#\(index + 1) Shuffled Order"
            actionButton.setTitle("Shuffle", for: .normal)
            actionButton.accessibilityIdentifier = "trove.editor.order.rerandomize.\(index)"
        }
        removeButton.accessibilityIdentifier = "trove.editor.order.remove.\(index)"
    }

    @objc private func handlePrimaryAction() {
        guard let order = currentOrder else { return }
        switch order.kind {
        case let .field(_, dir):
            onToggleDirection?(dir == .asc ? .desc : .asc)
        case .random:
            onRerandomize?()
        }
    }

    @objc private func handleRemove() {
        onRemove?()
    }
}

private extension Array {
    subscript(safe index: Int) -> Element? {
        indices.contains(index) ? self[index] : nil
    }
}
