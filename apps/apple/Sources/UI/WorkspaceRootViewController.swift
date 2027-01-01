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
    private var viewsCatalogToken: UUID?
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
        vc.onOpenBatchContext = { [weak self] context in
            self?.openImportedWorksBatch(context: context)
        }
        return vc
    }()

    private(set) var activeViewEditorController: ViewEditorViewController?
    private(set) var activeTargetConfigController: TargetConfigurationViewController?
    private(set) var activeCommandPaletteController: CommandPaletteViewController?
    private(set) var lastOpenedBatchWorkIds: [String] = []
    private(set) var lastOpenedBatchContext: BatchViewOpenContext?

    private var sidebarWidthConstraint: NSLayoutConstraint!

    private var sidebarWidth: CGFloat {
        let preferred = sidebarController.widthMode.preferredWidth
        #if targetEnvironment(macCatalyst)
        // Keep the unified titlebar controls over the sidebar, including at Catalyst's
        // scaled iPad size (80 Mac points occupy about 104 UIKit points).
        return max(preferred, 104)
        #else
        return preferred
        #endif
    }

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
        let catalogToken = viewsCatalogToken
        Task { @MainActor in
            if let token { host.removeWorkspaceObserver(token) }
            if let catalogToken { host.removeViewsCatalogObserver(catalogToken) }
        }
    }

    override var canBecomeFirstResponder: Bool { true }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.workspace-root"

        buildHierarchy()

        sidebarController.onWidthModeChanged = { [weak self] _ in
            self?.updateSidebarWidth()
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

        if host.onOpenTargetConfiguration == nil {
            host.onOpenTargetConfiguration = { [weak self] in
                self?.showConnectionSettings()
            }
        }

        workspaceToken = host.observeWorkspace { [weak self] snapshot in
            self?.applyWorkspaceSnapshot(snapshot)
        }
        viewsCatalogToken = host.observeViewsCatalog { [weak self] _ in
            if let ws = self?.currentWorkspace {
                self?.applyWorkspaceSnapshot(ws)
            }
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
    func showManagementSection(
        _ section: ManagementSection,
        subscriptionConfiguration: SubscriptionViewConfiguration? = nil
    ) {
        managementOverlayContainer.isHidden = false
        // A read-only launch has no management stream to populate these panels.
        if host.launchConfiguration?.readOnlyCeiling == true || host.targetStatus?.readOnlyCeiling == true {
            clearManagementViewController()
            let title = switch section {
            case .subscriptions: "Subscriptions"
            case .routes: "Routes"
            case .jobs: "Jobs"
            }
            managementPlaceholderLabel.text = "\(title) are unavailable in read-only mode."
            return
        }
        if section == .subscriptions {
            subscriptionsController.applyViewConfiguration(subscriptionConfiguration ?? .defaultAll)
        }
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

    @objc private func showConnectionSettings() {
        guard host.canChangeTargetSettings, presentedViewController == nil, viewIfLoaded?.window != nil else { return }
        openTargetConfiguration()
    }

    /// Presents the pure-UIKit Targets & Execution Node configuration sheet (E01).
    @discardableResult
    func openTargetConfiguration(
        defaults: UserDefaults = .standard,
        secretStore: any TroveSecretStore = KeychainSecretStore.shared
    ) -> TargetConfigurationViewController {
        let sheet = TargetConfigurationViewController(
            host: host,
            defaults: defaults,
            secretStore: secretStore
        )
        guard host.canChangeTargetSettings else { return sheet }
        activeTargetConfigController = sheet
        if presentedViewController == nil && view.window != nil {
            present(sheet.configurationNavigationController(), animated: true)
        }
        return sheet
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
            // 3B-P1-19: Capture editor weakly to eliminate retain cycles & wire swipe-down dismissal delegate.
            editor.onDismissed = { [weak self, weak editor] in
                guard let self else { return }
                if editor == nil || self.activeViewEditorController === editor {
                    self.activeViewEditorController = nil
                    self.host.presentedEditorDriver = nil
                }
            }
            activeViewEditorController = editor
            host.presentedEditorDriver = driver
            let nav = UINavigationController(rootViewController: editor)
            nav.modalPresentationStyle = .pageSheet
            nav.preferredContentSize = CGSize(width: 980, height: 720)
            nav.presentationController?.delegate = editor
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
        openImportedWorksBatch(context: BatchViewOpenContext(
            runCommandId: runCommandId,
            workIds: workIds,
            batchMemberIds: [],
            pendingSyncFileIds: []
        ))
    }

    /// Opens an authoritative D06 batch Works view carrying exact `workIds`, `batchMemberIds`,
    /// and `pendingSyncFileIds` via Rust `openBatchViewWithContext`.
    func openImportedWorksBatch(context: BatchViewOpenContext) {
        lastOpenedBatchContext = context
        lastOpenedBatchWorkIds = context.workIds
        guard !context.workIds.isEmpty else { return }
        let trimmedRun = context.runCommandId.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedRun.isEmpty else { return }
        let normalizedContext = BatchViewOpenContext(
            runCommandId: trimmedRun,
            workIds: context.workIds,
            batchMemberIds: context.batchMemberIds,
            pendingSyncFileIds: context.pendingSyncFileIds
        )
        lastOpenedBatchContext = normalizedContext
        host.registerPendingBatchContext(normalizedContext)
        let tabId = "tab-batch-\(trimmedRun)-\(UUIDv7.generate().prefix(8))"
        Task { @MainActor [weak self] in
            guard let self else { return }
            let wsSnap = await self.host.dispatchWorkspace(.addViewTab(
                tabId: tabId,
                viewId: "batch:\(trimmedRun)",
                title: "Batch \(trimmedRun.prefix(8)) (\(normalizedContext.workIds.count) works)",
                layout: .list,
                select: true
            ))
            let sessionId = wsSnap?.tabs[tabId]?.root.collectPanes().first?.viewState?.sessionId ?? "vs-batch-\(trimmedRun)"
            _ = try? await self.host.openBatchViewSession(
                sessionId: sessionId,
                context: normalizedContext
            )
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

        managementPlaceholderLabel.accessibilityIdentifier = "trove.management.read-only"
        managementPlaceholderLabel.font = .systemFont(ofSize: 14, weight: .medium)
        managementPlaceholderLabel.textColor = .secondaryLabel
        managementPlaceholderLabel.textAlignment = .center
        managementPlaceholderLabel.numberOfLines = 0
        managementPlaceholderLabel.translatesAutoresizingMaskIntoConstraints = false
        managementOverlayContainer.addSubview(managementPlaceholderLabel)

        #if targetEnvironment(macCatalyst)
        let mainTop = view.topAnchor
        #else
        let mainTop = view.safeAreaLayoutGuide.topAnchor
        #endif
        sidebarWidthConstraint = sidebarContainer.widthAnchor.constraint(equalToConstant: sidebarWidth)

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

            mainContainer.topAnchor.constraint(equalTo: mainTop),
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

    private func updateSidebarWidth() {
        sidebarWidthConstraint.constant = sidebarWidth
        view.setNeedsLayout()
        view.layoutIfNeeded()
        paneTreeController.recomputeAndApplyLayout()
    }

    private func resolvedViewDescriptor(
        forTab tab: WorkspaceTab
    ) -> (sourceKind: ViewSourceKind, subscriptionConfig: SubscriptionViewConfiguration?)? {
        let viewId: String
        switch tab.kind {
        case let .independent(vid):
            viewId = vid
        case .split:
            return nil
        }
        if let persisted = host.viewsCatalog.persisted.first(where: { $0.itemId == viewId }) {
            let subConfig = persisted.spec.source.kind == .subscriptions
                ? SubscriptionViewConfiguration.from(viewId: viewId, spec: persisted.spec, isCustomPersisted: true)
                : nil
            return (persisted.spec.source.kind, subConfig)
        }
        if let builtin = host.viewsCatalog.builtin.first(where: { $0.id == viewId }) {
            let subConfig = builtin.spec.source.kind == .subscriptions
                ? SubscriptionViewConfiguration.from(viewId: viewId, spec: builtin.spec, isCustomPersisted: false)
                : nil
            return (builtin.spec.source.kind, subConfig)
        }
        if let sessionId = tab.root.collectPanes().first?.viewState?.sessionId,
           let snap = host.viewSnapshot(for: sessionId)
        {
            let subConfig = snap.sourceKind == .subscriptions ? SubscriptionViewConfiguration.defaultAll : nil
            return (snap.sourceKind, subConfig)
        }
        if viewId == "subscriptions" { return (.subscriptions, .defaultAll) }
        if viewId == "jobs" { return (.jobs, nil) }
        return nil
    }

    private func applyWorkspaceSnapshot(_ snapshot: WorkspaceSnapshot) {
        currentWorkspace = snapshot
        if let fixed = snapshot.activeFixedEntry {
            let section: ManagementSection = (fixed == .routes) ? .routes : .jobs
            showManagementSection(section)
        } else if let activeTab = snapshot.activeTab,
                  let descriptor = resolvedViewDescriptor(forTab: activeTab),
                  descriptor.sourceKind == .subscriptions || descriptor.sourceKind == .jobs
        {
            // 3B-P1-12 & F04: Route saved/builtin Subscriptions & Jobs views by resolved `ViewSpec.source`,
            // passing each composed subscription view's configured columns & actions into `SubscriptionsViewController`!
            showManagementSection(
                descriptor.sourceKind == .subscriptions ? .subscriptions : .jobs,
                subscriptionConfiguration: descriptor.subscriptionConfig
            )
        } else {
            managementOverlayContainer.isHidden = true
            clearManagementViewController()
        }
    }

    // MARK: - `⌘K` Command Palette Presentation & Action Dispatch

    @discardableResult
    func openCommandPalette() -> CommandPaletteViewController {
        if let existing = activeCommandPaletteController {
            existing.refreshContextAndReload()
            existing.searchField.becomeFirstResponder()
            return existing
        }
        let palette = CommandPaletteViewController(host: host) { [weak self] in
            self?.buildCommandPaletteContext() ?? CommandPaletteContext()
        }
        palette.onExecuteAction = { [weak self] action in
            self?.executeCommandPaletteAction(action)
        }
        palette.onDismiss = { [weak self] in
            self?.dismissCommandPalette()
        }
        addChild(palette)
        palette.view.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(palette.view)
        NSLayoutConstraint.activate([
            palette.view.topAnchor.constraint(equalTo: view.topAnchor),
            palette.view.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            palette.view.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            palette.view.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
        palette.didMove(toParent: self)
        activeCommandPaletteController = palette
        palette.searchField.becomeFirstResponder()
        return palette
    }

    func dismissCommandPalette() {
        guard let palette = activeCommandPaletteController else { return }
        activeCommandPaletteController = nil
        palette.willMove(toParent: nil)
        palette.view.removeFromSuperview()
        palette.removeFromParent()
        becomeFirstResponder()
    }

    func toggleCommandPalette() {
        if activeCommandPaletteController != nil {
            dismissCommandPalette()
        } else {
            _ = openCommandPalette()
        }
    }

    func buildCommandPaletteContext() -> CommandPaletteContext {
        let capabilities = host.connectionSnapshot?.capabilities
            ?? host.targetStatus?.capabilities
            ?? Capabilities(
                localLibrary: true,
                localManagement: false,
                remoteMedia: false,
                remoteManagement: false,
                searchReady: true
            )
        let focusedView = focusedViewPane() ?? firstActiveViewPane()
        let focusedMedia = focusedMediaStage()
        let activeTab = currentWorkspace?.activeTab
        let readOnly = host.isReadOnlyEnforced
            || (focusedView?.currentSnapshot?.readOnlyCeiling == true)

        var seenViewIds = Set<String>()
        var viewItems: [CommandPaletteViewItem] = []
        for preset in host.viewsCatalog.builtin {
            if seenViewIds.insert(preset.id).inserted {
                viewItems.append(CommandPaletteViewItem(
                    viewId: preset.id,
                    title: preset.spec.name,
                    subtitle: "Built-in view"
                ))
            }
        }
        for persisted in host.viewsCatalog.persisted where persisted.enabled {
            if seenViewIds.insert(persisted.itemId).inserted {
                viewItems.append(CommandPaletteViewItem(
                    viewId: persisted.itemId,
                    title: persisted.spec.name,
                    subtitle: "Custom view"
                ))
            }
        }

        var tabItems: [CommandPaletteTabItem] = []
        if let ws = currentWorkspace {
            let orderedIds = ws.iconOnlyTabs + ws.normalTabs + ws.unpinnedTabs
            for tabId in orderedIds {
                guard let tab = ws.tabs[tabId] else { continue }
                tabItems.append(CommandPaletteTabItem(
                    tabId: tabId,
                    title: tab.title,
                    isActive: ws.activeFixedEntry == nil && ws.activeTabId == tabId,
                    isPinned: tab.pinState != .unpinned
                ))
            }
        }

        let paneCount = activeTab?.root.collectPanes().count ?? 0
        let canCloseTab = activeTab.map { $0.pinState == .unpinned || $0.isSplitTab } ?? false
        let undoAvailable = (focusedView?.inspectorController.isUndoButtonEnabled ?? false)
            || (host.actionCenterSnapshot?.latestUndo != nil)
        let selectedInspector = focusedView?.inspectorController
        let hasRateable: Bool = {
            if let insp = selectedInspector, insp.isRatingInteractive {
                return true
            }
            if let mediaTarget = focusedMedia?.currentSnapshot?.currentTarget,
               let workId = mediaTarget.workId, !workId.isEmpty, !readOnly
            {
                return true
            }
            return false
        }()
        let selectedTitle = selectedInspector?.currentSnapshot.detail?.title
            ?? focusedMedia?.currentSnapshot?.currentTarget?.title
        let mediaKind = focusedMedia?.currentSnapshot?.currentTarget?.mediaKind

        return CommandPaletteContext(
            capabilities: capabilities,
            readOnlyCeiling: readOnly,
            views: viewItems,
            tabs: tabItems,
            activeQuickFilterIds: focusedView?.activeQuickFilterIds ?? [],
            activeViewSource: focusedView?.currentSnapshot?.sourceKind,
            inspectorOpen: focusedView?.isInspectorVisible ?? false,
            canSplitPane: activeTab != nil,
            canClosePane: paneCount > 1,
            canCloseActiveTab: canCloseTab,
            hasUndoAvailable: undoAvailable,
            undoTargetTitle: nil,
            hasSelectedRateableWork: hasRateable,
            selectedWorkTitle: selectedTitle,
            ratingDisabledReason: selectedInspector?.currentSnapshot.ratingDisabledReason,
            activeMediaKind: mediaKind,
            mediaIsPlaying: focusedMedia?.currentSnapshot?.playbackIntent == .playing,
            mediaIsMuted: focusedMedia?.effectiveMuted ?? false,
            canEditActiveView: focusedView?.currentSnapshot?.capabilities.canEditView ?? false
        )
    }

    func executeCommandPaletteAction(_ action: CommandPaletteActionKind) {
        switch action {
        case let .openView(viewId):
            Task { @MainActor in
                if let existingTab = currentWorkspace?.tabs.values.first(where: { tab in
                    if case let .independent(vid) = tab.kind { return vid == viewId }
                    return false
                }) {
                    _ = await host.dispatchWorkspace(.selectTab(tabId: existingTab.tabId))
                } else {
                    let title = host.viewsCatalog.persisted.first(where: { $0.itemId == viewId })?.spec.name
                        ?? host.viewsCatalog.builtin.first(where: { $0.id == viewId })?.spec.name
                        ?? viewId
                    let tabId = "tab-cmd-\(viewId)-\(UUIDv7.generate().prefix(8))"
                    _ = await host.dispatchWorkspace(.addViewTab(
                        tabId: tabId,
                        viewId: viewId,
                        title: title,
                        layout: nil,
                        select: true
                    ))
                }
            }
        case let .switchTab(tabId):
            Task { @MainActor in
                _ = await host.dispatchWorkspace(.selectTab(tabId: tabId))
            }
        case let .toggleQuickFilter(chipId):
            if let vp = focusedViewPane() ?? firstActiveViewPane() {
                Task { @MainActor in
                    _ = await vp.toggleQuickFilter(chipId: chipId)
                }
            }
        case .clearQuickFilters:
            if let vp = focusedViewPane() ?? firstActiveViewPane() {
                Task { @MainActor in
                    _ = await vp.clearQuickFilters()
                }
            }
        case .toggleInspector:
            handleKeyToggleInspector()
        case .splitPane:
            if let vp = focusedViewPane() ?? firstActiveViewPane() {
                vp.openOrPreviewSelectedRow()
            }
        case .closePane, .closeTab:
            handleKeyCloseTab()
        case .undoLastRating:
            handleKeyUndo()
        case let .rateSelectedWork(stars):
            handleBareRatingKey(stars)
        case .clearSelectedWorkRating:
            handleBareRatingKey(0)
        case .mediaPlayPause:
            focusedMediaStage()?.performTogglePlayPause()
        case .mediaToggleMute:
            focusedMediaStage()?.performToggleMute()
        case .mediaNextItem:
            focusedMediaStage()?.performNavigateNextItem()
        case .mediaPreviousItem:
            focusedMediaStage()?.performNavigatePrevItem()
        case .mediaToggleFullscreen:
            focusedMediaStage()?.performToggleMaximize()
        case .openViewEditor:
            if let vp = focusedViewPane() ?? firstActiveViewPane() {
                let vid = vp.currentSnapshot?.viewId ?? vp.viewId
                Task { @MainActor in
                    _ = await openViewEditor(existingViewId: vid)
                }
            }
        case .createNewView:
            Task { @MainActor in
                _ = await openViewEditor(existingViewId: nil)
            }
        case .saveFilteredViewAs:
            if let vp = focusedViewPane() ?? firstActiveViewPane() {
                Task { @MainActor in
                    _ = await vp.triggerSaveFilteredViewAs()
                }
            }
        case let .openManagementSurface(surface):
            switch surface {
            case .subscriptions:
                showManagementSection(.subscriptions)
            case .routes:
                Task { @MainActor in
                    _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .routes))
                    showManagementSection(.routes)
                }
            case .jobs:
                Task { @MainActor in
                    _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .jobs))
                    showManagementSection(.jobs)
                }
            case .connectionStatus:
                showConnectionSettings()
            }
        }
    }

    // MARK: - Keyboard Responder Chain (`UIKeyCommand`) with Text-Input Suppression

    override var keyCommands: [UIKeyCommand]? {
        var commands: [UIKeyCommand] = [
            makeCommand(input: ",", modifiers: .command, action: #selector(showConnectionSettings), title: "Connection Settings…"),
            makeCommand(input: "k", modifiers: .command, action: #selector(handleKeyCommandPalette), title: "Command Palette"),
            makeCommand(input: "i", modifiers: .command, action: #selector(handleKeyToggleInspector), title: "Toggle Inspector"),
            makeCommand(input: "f", modifiers: .command, action: #selector(handleKeySearch), title: "Find"),
            makeCommand(input: UIKeyCommand.inputEscape, modifiers: [], action: #selector(handleKeyEscape), title: "Cancel / Exit Search"),
            makeCommand(input: "w", modifiers: .command, action: #selector(handleKeyCloseTab), title: "Close Pane or Tab"),
            makeCommand(input: "=", modifiers: .command, action: #selector(handleKeyEqualizeSplits), title: "Equalize Splits"),
            makeCommand(input: "s", modifiers: [.command, .alternate], action: #selector(handleKeyToggleSidebar), title: "Toggle Sidebar"),
            makeCommand(input: "z", modifiers: .command, action: #selector(handleKeyUndo), title: "Undo Rating"),
        ]

        // Suppress ALL bare single-key commands whenever any text input / UIKeyInput is first responder!
        if !isTextInputFirstResponder() {
            commands.append(contentsOf: [
                makeCommand(input: UIKeyCommand.inputUpArrow, modifiers: [], action: #selector(handleKeyUp), title: "Previous Work"),
                makeCommand(input: UIKeyCommand.inputDownArrow, modifiers: [], action: #selector(handleKeyDown), title: "Next Work"),
                makeCommand(input: UIKeyCommand.inputLeftArrow, modifiers: [], action: #selector(handleKeyLeft), title: "Previous Item"),
                makeCommand(input: UIKeyCommand.inputRightArrow, modifiers: [], action: #selector(handleKeyRight), title: "Next Item"),
                makeCommand(input: " ", modifiers: [], action: #selector(handleKeySpace), title: "Play / Pause or Preview"),
                makeCommand(input: "\r", modifiers: [], action: #selector(handleKeyEnter), title: "Open Selected Item"),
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

    /// Returns true whenever any `UITextField`, `UITextView`, `UISearchTextField`, `UISearchBar`,
    /// `UITextInput`, or `UIKeyInput` descendant is first responder.
    func isTextInputFirstResponder() -> Bool {
        Self.findFirstResponder(in: view.window ?? view).map { responder in
            responder is UITextField
                || responder is UITextView
                || responder is UISearchTextField
                || responder is UISearchBar
                || responder is UITextInput
                || responder is UIKeyInput
        } ?? false
    }

    /// Returns true when the active text input has an active IME composition (`markedTextRange != nil`) (3A-P1-11).
    func hasActiveMarkedText() -> Bool {
        guard let textInput = Self.findFirstResponder(in: view.window ?? view) as? UITextInput else {
            return false
        }
        return textInput.markedTextRange != nil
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

    // MARK: - Key Command Handlers (Strict Focused-Pane Routing & Text-Input Suppression)

    @objc func handleKeyUp() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("up")
        // 3A-P1-12: When a View pane has focus, Up moves list/gallery selection — NEVER hijacking activeAudioPaneId!
        if let viewPane = focusedViewPane() {
            viewPane.selectPreviousRow()
            return
        }
        if let media = focusedMediaStage() {
            media.performNavigatePrevWork()
        }
    }

    @objc func handleKeyDown() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("down")
        if let viewPane = focusedViewPane() {
            viewPane.selectNextRow()
            return
        }
        if let media = focusedMediaStage() {
            media.performNavigateNextWork()
        }
    }

    @objc func handleKeyLeft() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("left")
        if let viewPane = focusedViewPane() {
            viewPane.handleNavigateLeftKey()
            return
        }
        if let media = focusedMediaStage() {
            media.performNavigatePrevItem()
        }
    }

    @objc func handleKeyRight() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("right")
        if let viewPane = focusedViewPane() {
            viewPane.handleNavigateRightKey()
            return
        }
        if let media = focusedMediaStage() {
            media.performNavigateNextItem()
        }
    }

    @objc func handleKeySpace() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("space")
        if let viewPane = focusedViewPane() {
            viewPane.openOrPreviewSelectedRow()
            return
        }
        if let media = focusedMediaStage() {
            media.performTogglePlayPause()
        }
    }

    @objc func handleKeyEnter() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("enter")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane() {
            viewPane.openOrPreviewSelectedRow()
        }
    }

    @objc func handleKeyDelete() {
        guard !isTextInputFirstResponder() else { return }
        executedKeyActions.append("delete")
    }

    @objc func handleKeyToggleInspector() {
        executedKeyActions.append("cmd_i")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane() {
            viewPane.toggleInspectorVisibility()
        }
    }

    @objc func handleKeyCommandPalette() {
        executedKeyActions.append("cmd_k")
        toggleCommandPalette()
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
            let paneId = viewPane.paneId
            guard !viewPane.isSelectingRow, let inspector = host.keyboardRatingInspector(paneId: paneId) else { return }
            Task { @MainActor in
                guard focusedViewPane() === viewPane, !viewPane.isSelectingRow else { return }
                await host.requestInspectorRating(
                    paneId: paneId, stars: stars == 0 ? nil : stars, keyboardTarget: inspector
                )
            }
            return
        }
        // 3A-P0-7 & 3A-P1-9: Player-focused `1`-`5`/`0` keys MUST go through Rust `InspectorIntent.prepareWriteAction`
        // carrying exact OCC `expected_version` and `previous_rating100` (disabling submission until available)!
        if let media = focusedMediaStage() {
            let targetStars: UInt8? = (stars == 0) ? nil : stars
            Task { @MainActor in
                guard focusedMediaStage() === media else { return }
                await host.requestInspectorRating(paneId: media.paneId, stars: targetStars)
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
        // 3A-P1-11: Defer Escape while IME marked composition text is active!
        guard !hasActiveMarkedText() else { return }
        if activeCommandPaletteController != nil {
            executedKeyActions.append("escape")
            dismissCommandPalette()
            return
        }
        guard activeViewEditorController == nil else { return }
        executedKeyActions.append("escape")
        if let viewPane = focusedViewPane() ?? firstActiveViewPane(),
           let snap = viewPane.currentSnapshot,
           snap.search.isActive || snap.search.inputExpanded
        {
            host.beginSearchExit(sessionId: viewPane.sessionId)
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
        if activeCommandPaletteController != nil {
            dismissCommandPalette()
            return
        }
        guard let tab = currentWorkspace?.activeTab else { return }
        if tab.maximizedPaneId != nil {
            executedKeyActions.append("cmd_w")
            Task { @MainActor in
                _ = await host.dispatchWorkspace(.restoreMaximizedPane(tabId: tab.tabId))
            }
            return
        }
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
        guard let paneId = currentWorkspace?.focusedPaneId ?? currentWorkspace?.activeAudioPaneId,
              paneTreeController.canReceiveKeyboardInput(paneId) else { return nil }
        return paneTreeController.mediaStageController(for: paneId)
    }

    private func focusedViewPane() -> ViewPaneViewController? {
        if let focused = currentWorkspace?.focusedPaneId,
           paneTreeController.canReceiveKeyboardInput(focused),
           let vp = paneTreeController.viewPaneController(for: focused)
        {
            return vp
        }
        return nil
    }

    private func firstActiveViewPane() -> ViewPaneViewController? {
        guard let activeTab = currentWorkspace?.activeTab else { return nil }
        for pane in activeTab.root.collectPanes() {
            if paneTreeController.canReceiveKeyboardInput(pane.paneId),
               let vp = paneTreeController.viewPaneController(for: pane.paneId) {
                return vp
            }
        }
        return nil
    }
}
