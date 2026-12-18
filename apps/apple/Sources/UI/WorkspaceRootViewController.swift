import UIKit

/// Root pure-UIKit Workspace shell combining the 3-state `SidebarViewController`,
/// the arbitrary-tree `PaneTreeContainerViewController`, a Wave 3B management slot,
/// and the full `UIKeyCommand` responder chain with strict text-input suppression.
@MainActor
final class WorkspaceRootViewController: UIViewController {
    let host: UiHostController
    let sidebarController: SidebarViewController
    let paneTreeController: PaneTreeContainerViewController

    private var workspaceToken: UUID?
    private var currentWorkspace: WorkspaceSnapshot?

    private let sidebarContainer = UIView()
    private let sidebarDivider = UIView()
    private let mainContainer = UIView()
    private let managementOverlayContainer = UIView()
    private var mountedManagementController: UIViewController?
    private let managementPlaceholderLabel = UILabel()
    private var mountedManagementSection: ManagementSection?

    private(set) lazy var subscriptionsController: SubscriptionsViewController = {
        let vc = SubscriptionsViewController(host: host)
        vc.onJumpToJob = { [weak self] runId in
            guard let self else { return }
            Task { @MainActor in
                _ = await self.host.dispatchWorkspace(.selectFixedBottom(entry: .jobs))
                self.showManagementSection(.jobs)
                self.jobsController.focusJob(runCommandId: runId)
            }
        }
        return vc
    }()

    private(set) lazy var routesController: RoutesViewController = RoutesViewController(host: host)

    private(set) lazy var jobsController: JobsViewController = {
        let vc = JobsViewController(host: host)
        vc.onOpenImportedWorks = { [weak self] workIds, runId in
            self?.openImportedWorksBatch(workIds: workIds, runCommandId: runId)
        }
        return vc
    }()

    private(set) var activeViewEditorController: ViewEditorViewController?
    private(set) var lastOpenedBatchWorkIds: [String] = []

    private var sidebarWidthConstraint: NSLayoutConstraint!

    /// Auditable log of executed keyboard actions (for verifying responder chain & text-field suppression).
    private(set) var executedKeyActions: [String] = []

    init(host: UiHostController, layoutChrome: LayoutChrome = .net) {
        self.host = host
        self.sidebarController = SidebarViewController(host: host)
        self.paneTreeController = PaneTreeContainerViewController(host: host, layoutChrome: layoutChrome)
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        let host = self.host
        let token = workspaceToken
        Task { @MainActor in
            if let token { host.removeWorkspaceObserver(token) }
        }
    }

    override var canBecomeFirstResponder: Bool { true }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.workspace-root"

        buildHierarchy()

        sidebarController.onWidthModeChanged = { [weak self] mode in
            self?.updateSidebarWidth(mode.preferredWidth)
        }

        if host.onOpenViewEditor == nil {
            host.onOpenViewEditor = { [weak self] existingViewId in
                guard let self else { return }
                Task { @MainActor in
                    _ = await self.openViewEditor(existingViewId: existingViewId)
                }
            }
        }

        if host.onOpenManagementSection == nil {
            host.onOpenManagementSection = { [weak self] section in
                self?.showManagementSection(section)
            }
        }

        workspaceToken = host.observeWorkspace { [weak self] snapshot in
            self?.applyWorkspaceSnapshot(snapshot)
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        becomeFirstResponder()
    }

    // MARK: - Wave 3B Management Container Mount API

    /// Allows Wave 3B management controllers (`Subscriptions` / `Routes` / `Jobs`) to mount inside
    /// the workspace main area when a fixed bottom entry is selected.
    func mountManagementViewController(_ controller: UIViewController) {
        clearManagementViewController()
        addChild(controller)
        controller.view.translatesAutoresizingMaskIntoConstraints = false
        managementOverlayContainer.addSubview(controller.view)
        NSLayoutConstraint.activate([
            controller.view.topAnchor.constraint(equalTo: managementOverlayContainer.topAnchor),
            controller.view.leadingAnchor.constraint(equalTo: managementOverlayContainer.leadingAnchor),
            controller.view.trailingAnchor.constraint(equalTo: managementOverlayContainer.trailingAnchor),
            controller.view.bottomAnchor.constraint(equalTo: managementOverlayContainer.bottomAnchor),
        ])
        controller.didMove(toParent: self)
        mountedManagementController = controller
        managementPlaceholderLabel.isHidden = true
    }

    func clearManagementViewController() {
        if let existing = mountedManagementController {
            existing.willMove(toParent: nil)
            existing.view.removeFromSuperview()
            existing.removeFromParent()
            mountedManagementController = nil
            mountedManagementSection = nil
        }
        managementPlaceholderLabel.isHidden = false
    }

    /// Mounts and reveals the requested P4 pure-UIKit management controller (`Subscriptions`, `Routes`, or `Jobs`).
    func showManagementSection(_ section: ManagementSection) {
        managementOverlayContainer.isHidden = false
        if mountedManagementSection == section, mountedManagementController != nil {
            return
        }
        let target: UIViewController
        switch section {
        case .subscriptions: target = subscriptionsController
        case .routes: target = routesController
        case .jobs: target = jobsController
        }
        mountManagementViewController(target)
        mountedManagementSection = section
    }

    /// Opens a live P3 pure-UIKit `ViewEditorViewController` modal sheet backed by `UiViewEditorDriver`.
    @discardableResult
    func openViewEditor(
        existingViewId: String? = nil,
        canPublishMounts: Bool? = nil
    ) async -> ViewEditorViewController? {
        do {
            let driver = try await host.openViewEditorDriver(
                existingViewId: existingViewId,
                canPublishMounts: canPublishMounts
            )
            let editor = ViewEditorViewController(host: host, driver: driver)
            editor.onDismissed = { [weak self] in
                if self?.activeViewEditorController === editor {
                    self?.activeViewEditorController = nil
                }
            }
            activeViewEditorController = editor
            let nav = UINavigationController(rootViewController: editor)
            nav.modalPresentationStyle = .pageSheet
            nav.preferredContentSize = CGSize(width: 980, height: 720)
            if presentedViewController == nil && view.window != nil {
                present(nav, animated: true)
            }
            return editor
        } catch {
            host.onErrorPresented?(error.localizedDescription)
            return nil
        }
    }

    private func openImportedWorksBatch(workIds: [String], runCommandId: String) {
        lastOpenedBatchWorkIds = workIds
        guard !workIds.isEmpty else { return }
        let tabId = "tab-batch-\(runCommandId)-\(UUID().uuidString.prefix(6))"
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.addViewTab(
                tabId: tabId,
                viewId: "batch:\(runCommandId)",
                title: "Batch \(runCommandId.prefix(8)) (\(workIds.count) works)",
                layout: .list,
                select: true
            ))
        }
    }

    // MARK: - Hierarchy Setup

    private func buildHierarchy() {
        sidebarContainer.translatesAutoresizingMaskIntoConstraints = false
        sidebarDivider.translatesAutoresizingMaskIntoConstraints = false
        sidebarDivider.backgroundColor = .separator
        mainContainer.translatesAutoresizingMaskIntoConstraints = false
        managementOverlayContainer.translatesAutoresizingMaskIntoConstraints = false
        managementOverlayContainer.backgroundColor = .systemBackground
        managementOverlayContainer.isHidden = true
        managementOverlayContainer.accessibilityIdentifier = "trove.workspace.management-slot"

        view.addSubview(sidebarContainer)
        view.addSubview(sidebarDivider)
        view.addSubview(mainContainer)
        mainContainer.addSubview(managementOverlayContainer)

        // Mount sidebar child VC
        addChild(sidebarController)
        sidebarController.view.translatesAutoresizingMaskIntoConstraints = false
        sidebarContainer.addSubview(sidebarController.view)
        sidebarController.didMove(toParent: self)

        // Mount pane tree child VC
        addChild(paneTreeController)
        paneTreeController.view.translatesAutoresizingMaskIntoConstraints = false
        mainContainer.insertSubview(paneTreeController.view, belowSubview: managementOverlayContainer)
        paneTreeController.didMove(toParent: self)

        // Default placeholder inside management slot until Wave 3B mounts its native VC.
        managementPlaceholderLabel.font = .systemFont(ofSize: 14, weight: .medium)
        managementPlaceholderLabel.textColor = .secondaryLabel
        managementPlaceholderLabel.textAlignment = .center
        managementPlaceholderLabel.numberOfLines = 0
        managementPlaceholderLabel.translatesAutoresizingMaskIntoConstraints = false
        managementOverlayContainer.addSubview(managementPlaceholderLabel)

        sidebarWidthConstraint = sidebarContainer.widthAnchor.constraint(
            equalToConstant: sidebarController.widthMode.preferredWidth
        )

        NSLayoutConstraint.activate([
            sidebarContainer.topAnchor.constraint(equalTo: view.topAnchor),
            sidebarContainer.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            sidebarContainer.bottomAnchor.constraint(equalTo: view.bottomAnchor),
            sidebarWidthConstraint,

            sidebarController.view.topAnchor.constraint(equalTo: sidebarContainer.topAnchor),
            sidebarController.view.leadingAnchor.constraint(equalTo: sidebarContainer.leadingAnchor),
            sidebarController.view.trailingAnchor.constraint(equalTo: sidebarContainer.trailingAnchor),
            sidebarController.view.bottomAnchor.constraint(equalTo: sidebarContainer.bottomAnchor),

            sidebarDivider.topAnchor.constraint(equalTo: view.topAnchor),
            sidebarDivider.leadingAnchor.constraint(equalTo: sidebarContainer.trailingAnchor),
            sidebarDivider.bottomAnchor.constraint(equalTo: view.bottomAnchor),
            sidebarDivider.widthAnchor.constraint(equalToConstant: 1.0 / max(1.0, UIScreen.main.scale)),

            mainContainer.topAnchor.constraint(equalTo: view.topAnchor),
            mainContainer.leadingAnchor.constraint(equalTo: sidebarDivider.trailingAnchor),
            mainContainer.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            mainContainer.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            paneTreeController.view.topAnchor.constraint(equalTo: mainContainer.topAnchor),
            paneTreeController.view.leadingAnchor.constraint(equalTo: mainContainer.leadingAnchor),
            paneTreeController.view.trailingAnchor.constraint(equalTo: mainContainer.trailingAnchor),
            paneTreeController.view.bottomAnchor.constraint(equalTo: mainContainer.bottomAnchor),

            managementOverlayContainer.topAnchor.constraint(equalTo: mainContainer.topAnchor),
            managementOverlayContainer.leadingAnchor.constraint(equalTo: mainContainer.leadingAnchor),
            managementOverlayContainer.trailingAnchor.constraint(equalTo: mainContainer.trailingAnchor),
            managementOverlayContainer.bottomAnchor.constraint(equalTo: mainContainer.bottomAnchor),

            managementPlaceholderLabel.centerXAnchor.constraint(equalTo: managementOverlayContainer.centerXAnchor),
            managementPlaceholderLabel.centerYAnchor.constraint(equalTo: managementOverlayContainer.centerYAnchor),
            managementPlaceholderLabel.leadingAnchor.constraint(greaterThanOrEqualTo: managementOverlayContainer.leadingAnchor, constant: 24),
            managementPlaceholderLabel.trailingAnchor.constraint(lessThanOrEqualTo: managementOverlayContainer.trailingAnchor, constant: -24),
        ])
    }

    private func updateSidebarWidth(_ width: CGFloat) {
        sidebarWidthConstraint.constant = width
        view.setNeedsLayout()
        view.layoutIfNeeded()
        paneTreeController.recomputeAndApplyLayout()
    }

    private func applyWorkspaceSnapshot(_ snapshot: WorkspaceSnapshot) {
        currentWorkspace = snapshot
        if let fixed = snapshot.activeFixedEntry {
            let section: ManagementSection = (fixed == .routes) ? .routes : .jobs
            showManagementSection(section)
        } else if case let .independent(viewId) = snapshot.activeTab?.kind,
                  viewId == "subscriptions"
        {
            showManagementSection(.subscriptions)
        } else {
            managementOverlayContainer.isHidden = true
            clearManagementViewController()
        }
    }

    // MARK: - Keyboard Responder Chain (`UIKeyCommand`) with Text-Input Suppression

    override var keyCommands: [UIKeyCommand]? {
        var commands: [UIKeyCommand] = [
            makeCommand(input: "f", modifiers: .command, action: #selector(handleKeySearch), title: "Find"),
            makeCommand(input: UIKeyCommand.inputEscape, modifiers: [], action: #selector(handleKeyEscape), title: "Cancel / Exit Search"),
            makeCommand(input: "w", modifiers: .command, action: #selector(handleKeyCloseTab), title: "Close Tab"),
            makeCommand(input: "=", modifiers: .command, action: #selector(handleKeyEqualizeSplits), title: "Equalize Splits"),
            makeCommand(input: "s", modifiers: [.command, .alternate], action: #selector(handleKeyToggleSidebar), title: "Toggle Sidebar"),
            makeCommand(input: "z", modifiers: .command, action: #selector(handleKeyUndo), title: "Undo Rating"),
        ]

        // Suppress ALL bare single-key commands whenever any text field or text view is first responder!
        if !isTextInputFirstResponder() {
            commands.append(contentsOf: [
                makeCommand(input: UIKeyCommand.inputUpArrow, modifiers: [], action: #selector(handleKeyUp), title: "Previous Work"),
                makeCommand(input: UIKeyCommand.inputDownArrow, modifiers: [], action: #selector(handleKeyDown), title: "Next Work"),
                makeCommand(input: UIKeyCommand.inputLeftArrow, modifiers: [], action: #selector(handleKeyLeft), title: "Previous Item"),
                makeCommand(input: UIKeyCommand.inputRightArrow, modifiers: [], action: #selector(handleKeyRight), title: "Next Item"),
                makeCommand(input: " ", modifiers: [], action: #selector(handleKeySpace), title: "Play / Pause"),
                makeCommand(input: "1", modifiers: [], action: #selector(handleKeyRate1), title: "Rate 1 Star"),
                makeCommand(input: "2", modifiers: [], action: #selector(handleKeyRate2), title: "Rate 2 Stars"),
                makeCommand(input: "3", modifiers: [], action: #selector(handleKeyRate3), title: "Rate 3 Stars"),
                makeCommand(input: "4", modifiers: [], action: #selector(handleKeyRate4), title: "Rate 4 Stars"),
                makeCommand(input: "5", modifiers: [], action: #selector(handleKeyRate5), title: "Rate 5 Stars"),
                makeCommand(input: "0", modifiers: [], action: #selector(handleKeyRate0), title: "Clear Rating"),
            ])
        }

        return commands
    }

    private func makeCommand(
        input: String,
        modifiers: UIKeyModifierFlags,
        action: Selector,
        title: String
    ) -> UIKeyCommand {
        let cmd = UIKeyCommand(title: title, action: action, input: input, modifierFlags: modifiers)
        cmd.wantsPriorityOverSystemBehavior = true
        return cmd
    }

    /// Returns true whenever any `UITextField`, `UITextView`, or `UITextInput` descendant is first responder.
    func isTextInputFirstResponder() -> Bool {
        Self.findFirstResponder(in: view.window ?? view).map { responder in
            responder is UITextField || responder is UITextView || responder is UISearchBar || responder is UITextInput
        } ?? false
    }

    private static func findFirstResponder(in root: UIView) -> UIResponder? {
        if root.isFirstResponder { return root }
        for subview in root.subviews {
            if let found = findFirstResponder(in: subview) {
                return found
            }
        }
        return nil
    }

    // MARK: - Key Command Handlers (All Guard Bare Keys Against Active Text Input)

    @objc func handleKeyUp() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("up")
        if let media = focusedMediaStage() {
            media.performNavigatePrevWork()
        }
    }

    @objc func handleKeyDown() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("down")
        if let media = focusedMediaStage() {
            media.performNavigateNextWork()
        }
    }

    @objc func handleKeyLeft() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("left")
        if let media = focusedMediaStage() {
            media.performNavigatePrevItem()
        } else if let viewPane = focusedViewPane(), viewPane.currentSnapshot?.layout == .column {
            Task { @MainActor in
                _ = await host.dispatchView(sessionId: viewPane.sessionId, .columnBack)
            }
        }
    }

    @objc func handleKeyRight() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("right")
        if let media = focusedMediaStage() {
            media.performNavigateNextItem()
        }
    }

    @objc func handleKeySpace() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("space")
        if let media = focusedMediaStage() {
            media.performTogglePlayPause()
        }
    }

    @objc func handleKeyRate1() { handleBareRatingKey(1) }
    @objc func handleKeyRate2() { handleBareRatingKey(2) }
    @objc func handleKeyRate3() { handleBareRatingKey(3) }
    @objc func handleKeyRate4() { handleBareRatingKey(4) }
    @objc func handleKeyRate5() { handleBareRatingKey(5) }
    @objc func handleKeyRate0() { handleBareRatingKey(0) }

    private func handleBareRatingKey(_ stars: UInt8) {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("rate_\(stars)")
        if let viewPane = focusedViewPane() {
            _ = viewPane.inspectorController.dispatchRating(stars: stars)
            return
        }
        // If a media pane is focused, find a companion view pane inspector or dispatch directly for its workId.
        if let media = focusedMediaStage(), let workId = media.currentSnapshot?.currentTarget?.workId {
            let input: WorkRatingInput = (stars == 0) ? .clear : .stars(stars)
            let intent = ActionIntent.rateWork(
                commandId: "cmd-key-rate-\(UUID().uuidString)",
                workId: workId,
                bindingId: media.currentSnapshot?.currentTarget?.bindingId,
                expectedVersion: nil,
                previousRating100: nil,
                input: input,
                activeFilterMayExclude: false
            )
            Task { @MainActor in
                _ = await host.dispatchAction(intent)
            }
        }
    }

    @objc func handleKeySearch() {
        executedKeyActions.append("cmd_f")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane() {
            viewPane.focusSearchBar()
        }
    }

    @objc func handleKeyEscape() {
        executedKeyActions.append("escape")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane(),
           let snap = viewPane.currentSnapshot,
           snap.search.isActive || snap.search.inputExpanded
        {
            viewPane.exitSearch()
            return
        }
        if let tab = currentWorkspace?.activeTab, tab.maximizedPaneId != nil {
            Task { @MainActor in
                _ = await host.dispatchWorkspace(.restoreMaximizedPane(tabId: tab.tabId))
            }
        }
    }

    @objc func handleKeyCloseTab() {
        guard let tab = currentWorkspace?.activeTab else { return }
        guard tab.pinState == .unpinned || tab.isSplitTab else { return }
        executedKeyActions.append("cmd_w")
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.closeTab(tabId: tab.tabId))
        }
    }

    @objc func handleKeyEqualizeSplits() {
        guard let tabId = currentWorkspace?.activeTabId else { return }
        executedKeyActions.append("cmd_equal")
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.equalizeSplits(tabId: tabId))
        }
    }

    @objc func handleKeyToggleSidebar() {
        executedKeyActions.append("opt_cmd_s")
        sidebarController.toggleWidthMode()
    }

    @objc func handleKeyUndo() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("cmd_z")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane() {
            _ = viewPane.inspectorController.triggerUndo()
        }
    }

    // MARK: - Focused Pane Lookups

    private func focusedMediaStage() -> MediaStageViewController? {
        if let focused = currentWorkspace?.focusedPaneId,
           let media = paneTreeController.mediaStageController(for: focused)
        {
            return media
        }
        if let audioId = currentWorkspace?.activeAudioPaneId,
           let media = paneTreeController.mediaStageController(for: audioId)
        {
            return media
        }
        return nil
    }

    private func focusedViewPane() -> ViewPaneViewController? {
        if let focused = currentWorkspace?.focusedPaneId,
           let vp = paneTreeController.viewPaneController(for: focused)
        {
            return vp
        }
        return nil
    }

    private func firstActiveViewPane() -> ViewPaneViewController? {
        guard let activeTab = currentWorkspace?.activeTab else { return nil }
        for pane in activeTab.root.collectPanes() {
            if let vp = paneTreeController.viewPaneController(for: pane.paneId) {
                return vp
            }
        }
        return nil
    }
}
