import UIKit
import UIKit.UIGestureRecognizerSubclass

/// Arbitrary binary pane-tree container querying Rust `workspace.computeLayoutJson(width:height:chromeJson:)`
/// on every layout pass, resize, trait change, and workspace update.
///
/// Key invariants:
/// 1. Maintains a stable `[String: UIViewController]` registry keyed strictly by `pane_id`.
///    Reorganizing, splitting, or merging panes re-parents the EXACT SAME `UIViewController`
///    (and its live `MediaStageViewController` / `VideoSurface.SurfaceView` `CAMetalLayer`)
///    without ever recreating `NativeVideoBackend` or `TroveLibraryMedia`.
/// 2. Applies exact Rust `ComputedPaneLayout.frame` and `ComputedDivider.frame` coordinates.
/// 3. Supports interactive split divider dragging (`ResizeSplit`), narrow `StackedSubtree`
///    switching (`SelectStackedPane`), and drag-to-split / merge (`SplitPaneAtEdge` / `MergePaneToCenter`).
@MainActor
final class PaneTreeContainerViewController: UIViewController {
    let host: UiHostController
    var layoutChrome: LayoutChrome = .net {
        didSet {
            if layoutChrome != oldValue {
                recomputeAndApplyLayout()
            }
        }
    }

    private(set) var currentWorkspace: WorkspaceSnapshot?
    private(set) var lastComputedLayout: ComputedLayout?

    /// Stable registry keyed strictly by `pane_id` across splits, moves, merges, and tab switches.
    private(set) var paneControllers: [String: UIViewController] = [:]
    private var paneWrappers: [String: PaneWrapperView] = [:]
    /// Retained split divider handles keyed by `split_id` so dragging never destroys the active handle (3A-P1-17).
    private var dividerViews: [String: SplitDividerHandleView] = [:]

    private let stackedBar = UIView()
    private let stackedControl = UISegmentedControl()
    private var stackedBarHeightConstraint: NSLayoutConstraint!
    private var activeStackedSubtree: StackedSubtree?
    private let canvasView = UIView()

    private var workspaceToken: UUID?
    private var pendingResize: Task<Void, Never>?

    init(host: UiHostController, layoutChrome: LayoutChrome = .net) {
        self.host = host
        self.layoutChrome = layoutChrome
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

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.pane-tree"

        stackedBar.translatesAutoresizingMaskIntoConstraints = false
        stackedBar.backgroundColor = .secondarySystemBackground
        stackedBar.isHidden = true
        stackedBar.accessibilityIdentifier = "trove.pane-tree.stacked-bar"
        view.addSubview(stackedBar)

        stackedControl.translatesAutoresizingMaskIntoConstraints = false
        stackedControl.addTarget(self, action: #selector(handleStackedSegmentChanged), for: .valueChanged)
        stackedBar.addSubview(stackedControl)

        canvasView.translatesAutoresizingMaskIntoConstraints = false
        canvasView.backgroundColor = .systemBackground
        view.addSubview(canvasView)

        stackedBarHeightConstraint = stackedBar.heightAnchor.constraint(equalToConstant: 0)
        NSLayoutConstraint.activate([
            stackedBar.topAnchor.constraint(equalTo: view.topAnchor),
            stackedBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            stackedBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            stackedBarHeightConstraint,

            stackedControl.centerYAnchor.constraint(equalTo: stackedBar.centerYAnchor),
            stackedControl.leadingAnchor.constraint(equalTo: stackedBar.leadingAnchor, constant: 8),
            stackedControl.trailingAnchor.constraint(lessThanOrEqualTo: stackedBar.trailingAnchor, constant: -8),

            canvasView.topAnchor.constraint(equalTo: stackedBar.bottomAnchor),
            canvasView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            canvasView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            canvasView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])

        workspaceToken = host.observeWorkspace { [weak self] snapshot in
            self?.applyWorkspaceSnapshot(snapshot)
        }
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        recomputeAndApplyLayout()
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        recomputeAndApplyLayout()
    }

    // MARK: - Public Lookup & Testable Programmatic Drag/Drop Helpers

    func paneController(for paneId: String) -> UIViewController? {
        paneControllers[paneId]
    }

    func mediaStageController(for paneId: String) -> MediaStageViewController? {
        paneControllers[paneId] as? MediaStageViewController
    }

    func viewPaneController(for paneId: String) -> ViewPaneViewController? {
        paneControllers[paneId] as? ViewPaneViewController
    }

    func canReceiveKeyboardInput(_ paneId: String) -> Bool {
        stackedControl.isEnabled && currentWorkspace?.activeFixedEntry == nil
            && currentWorkspace?.activeTab?.root.findPane(paneId) != nil
            && paneWrappers[paneId]?.isHidden == false
    }

    func frameForPane(_ paneId: String) -> CGRect? {
        paneWrappers[paneId]?.frame
    }

    var isStackedDegradationBarVisible: Bool {
        !stackedBar.isHidden
    }

    /// Programmatic drop entrypoint used by BOTH `UIDropInteraction` and XCTest drag-to-split / merge contracts.
    /// - Passing `edge == nil` dispatches `WorkspaceIntent.mergePaneToCenter`.
    /// - Passing `edge != nil` dispatches `WorkspaceIntent.splitPaneAtEdge`.
    func handleDrop(
        sourceTabId: String,
        sourcePaneId: String,
        targetTabId: String,
        targetPaneId: String,
        edge: DropEdge?
    ) async {
        if sourceTabId == targetTabId && sourcePaneId == targetPaneId {
            return
        }
        if let edge {
            _ = await host.dispatchWorkspace(.splitPaneAtEdge(
                sourceTabId: sourceTabId,
                sourcePaneId: sourcePaneId,
                targetTabId: targetTabId,
                targetPaneId: targetPaneId,
                edge: edge
            ))
        } else {
            _ = await host.dispatchWorkspace(.mergePaneToCenter(
                sourceTabId: sourceTabId,
                sourcePaneId: sourcePaneId,
                targetTabId: targetTabId,
                targetPaneId: targetPaneId
            ))
        }
    }

    /// Unified drop handler accepting drags originating from EITHER another Pane OR `SidebarViewController`
    /// (open sidebar tabs AND catalog views) onto 4-edge split or center-merge drop zones (B02).
    func handleWorkspaceDrop(
        payload: WorkspaceDragPayload,
        targetTabId: String,
        targetPaneId: String,
        edge: DropEdge?
    ) async {
        switch payload {
        case let .pane(sourceTabId, sourcePaneId):
            await handleDrop(
                sourceTabId: sourceTabId,
                sourcePaneId: sourcePaneId,
                targetTabId: targetTabId,
                targetPaneId: targetPaneId,
                edge: edge
            )
        case let .sidebarTab(tabId, _, primaryPaneId):
            let resolvedPaneId = primaryPaneId
                ?? currentWorkspace?.tabs[tabId]?.root.collectPanes().first?.paneId
            guard let sourcePaneId = resolvedPaneId else { return }
            await handleDrop(
                sourceTabId: tabId,
                sourcePaneId: sourcePaneId,
                targetTabId: targetTabId,
                targetPaneId: targetPaneId,
                edge: edge
            )
        case let .catalogView(viewId, title):
            let newTabId = "tab-drop-\(viewId)-\(UUIDv7.generate().prefix(8))"
            let updated = await host.dispatchWorkspace(.addViewTab(
                tabId: newTabId,
                viewId: viewId,
                title: title,
                layout: nil,
                select: false
            ))
            let sourcePaneId = updated?.tabs[newTabId]?.root.collectPanes().first?.paneId
                ?? host.workspaceSnapshot?.tabs[newTabId]?.root.collectPanes().first?.paneId
            guard let sourcePaneId else { return }
            await handleDrop(
                sourceTabId: newTabId,
                sourcePaneId: sourcePaneId,
                targetTabId: targetTabId,
                targetPaneId: targetPaneId,
                edge: edge
            )
        }
    }

    /// Directly accepts a `UIDragItem` produced by `SidebarViewController` or `PaneWrapperView` (B02).
    @discardableResult
    func handleDragItemDrop(
        _ dragItem: UIDragItem,
        ontoPaneId targetPaneId: String,
        edge: DropEdge?
    ) async -> Bool {
        guard let payload = dragItem.localObject as? WorkspaceDragPayload,
              let targetWrapper = paneWrappers[targetPaneId]
        else {
            return false
        }
        await handleWorkspaceDrop(
            payload: payload,
            targetTabId: targetWrapper.tabId,
            targetPaneId: targetPaneId,
            edge: edge
        )
        return true
    }

    // MARK: - Registry Reconciliation & Rust Layout Application

    private func applyWorkspaceSnapshot(_ snapshot: WorkspaceSnapshot) {
        currentWorkspace = snapshot
        reconcilePaneRegistry(snapshot)
        recomputeAndApplyLayout()
    }

    private func reconcilePaneRegistry(_ snapshot: WorkspaceSnapshot) {
        // 1. Collect every pane currently alive across ALL open tabs.
        var alivePanes: [String: (tabId: String, pane: Pane)] = [:]
        for (tabId, tab) in snapshot.tabs {
            for pane in tab.root.collectPanes() {
                alivePanes[pane.paneId] = (tabId: tabId, pane: pane)
            }
        }

        // 2. Remove ONLY controllers whose pane_id no longer exists in ANY tab.
        let removedIds = Set(paneControllers.keys).subtracting(alivePanes.keys)
        for paneId in removedIds {
            if let vc = paneControllers.removeValue(forKey: paneId) {
                // 3A-P0-2: Strongly retain retiring MediaStageViewController BEFORE removing its view from hierarchy!
                if let mediaVC = vc as? MediaStageViewController {
                    host.retainMediaParticipantForRetirement(paneId: paneId, participant: mediaVC)
                }
                if vc.parent === self {
                    vc.willMove(toParent: nil)
                    vc.viewIfLoaded?.removeFromSuperview()
                    vc.removeFromParent()
                }
            }
            if let wrapper = paneWrappers.removeValue(forKey: paneId) {
                wrapper.removeFromSuperview()
            }
        }

        // 3. Ensure every alive pane has a stable UIViewController & wrapper without ever replacing existing ones!
        for (paneId, entry) in alivePanes {
            if let existingWrapper = paneWrappers[paneId] {
                // 3A-P1-7: Update owning tabId across cross-tab reparenting on BOTH wrapper and child controller!
                let tabChanged = existingWrapper.tabId != entry.tabId
                existingWrapper.tabId = entry.tabId
                if let mediaVC = paneControllers[paneId] as? MediaStageViewController {
                    mediaVC.tabId = entry.tabId
                    if tabChanged {
                        host.bindMediaStageToWorkspace(
                            paneId: paneId,
                            tabId: entry.tabId,
                            activateAudioOnTransition: true
                        )
                    }
                } else if let viewVC = paneControllers[paneId] as? ViewPaneViewController {
                    viewVC.tabId = entry.tabId
                }
                continue
            }

            let controller: UIViewController
            switch entry.pane.kind {
            case let .view(viewState):
                controller = ViewPaneViewController(
                    host: host,
                    tabId: entry.tabId,
                    paneId: paneId,
                    sessionId: viewState.sessionId,
                    viewId: viewState.context.viewId,
                    initialContext: viewState.context
                )
            case .media:
                controller = MediaStageViewController(
                    host: host,
                    tabId: entry.tabId,
                    paneId: paneId
                )
            }

            let wrapper = PaneWrapperView(tabId: entry.tabId, paneId: paneId)
            wrapper.onFocusRequested = { [weak self] tabId, paneId in
                guard let self else { return }
                Task { @MainActor in
                    guard self.currentWorkspace?.activeTabId == tabId, self.canReceiveKeyboardInput(paneId) else { return }
                    _ = await self.host.dispatchWorkspace(.focusPane(tabId: tabId, paneId: paneId))
                }
            }
            wrapper.onDropCommitted = { [weak self] payload, targetTabId, targetPaneId, edge in
                guard let self else { return }
                Task { @MainActor in
                    await self.handleWorkspaceDrop(
                        payload: payload,
                        targetTabId: targetTabId,
                        targetPaneId: targetPaneId,
                        edge: edge
                    )
                }
            }

            // Media participates in playback even offscreen. A view opens its session on first attachment.
            if controller is MediaStageViewController {
                attach(controller, to: wrapper)
            }

            wrapper.isHidden = true
            canvasView.addSubview(wrapper)

            paneControllers[paneId] = controller
            paneWrappers[paneId] = wrapper
        }
    }

    private func attach(_ controller: UIViewController, to wrapper: PaneWrapperView) {
        addChild(controller)
        controller.view.frame = wrapper.bounds
        controller.view.autoresizingMask = [.flexibleWidth, .flexibleHeight]
        wrapper.addSubview(controller.view)
        controller.didMove(toParent: self)
    }

    func recomputeAndApplyLayout() {
        guard let ws = currentWorkspace, let activeTab = ws.activeTab else {
            return
        }
        // Before the first layout, the controller's default bounds can expose a split that will be stacked.
        let width = Double(canvasView.bounds.width)
        let height = Double(canvasView.bounds.height)
        guard width > 1, height > 1 else { return }

        guard let layout = host.computeWorkspaceLayout(width: width, height: height, chrome: layoutChrome) else {
            return
        }
        lastComputedLayout = layout

        // Update narrow stacked degradation bar if Rust degraded a split subtree.
        updateStackedBar(layout: layout, activeTab: activeTab)

        let activePaneIds = Set(activeTab.root.collectPanes().map(\.paneId))
        let focusedPaneId = ws.focusedPaneId
        let visiblePaneCount = activePaneIds.reduce(into: 0) { count, paneId in
            guard let computed = layout.panes[paneId], !computed.degradation.stackedHidden else { return }
            if ws.activeFixedEntry != nil && paneControllers[paneId] is ViewPaneViewController { return }
            count += 1
        }
        let isMultiPane = visiblePaneCount > 1

        for (paneId, wrapper) in paneWrappers {
            guard activePaneIds.contains(paneId), let computed = layout.panes[paneId] else {
                wrapper.isHidden = true
                continue
            }
            let viewVC = paneControllers[paneId] as? ViewPaneViewController
            if computed.degradation.stackedHidden || (ws.activeFixedEntry != nil && viewVC != nil) {
                wrapper.isHidden = true
                continue
            }
            wrapper.isHidden = false
            wrapper.frame = computed.frame.cgRect
            wrapper.setFocused(paneId == focusedPaneId, isMultiPane: isMultiPane)

            if let viewVC {
                if viewVC.parent == nil {
                    attach(viewVC, to: wrapper)
                }
                viewVC.applyDegradation(computed.degradation)
            }
        }

        rebuildDividers(layout.dividers, tabId: activeTab.tabId)
    }

    /// Computes the union bounds of a split node's visible children for accurate nested divider dragging (3A-P1-17).
    func splitBounds(for splitId: String, in node: PaneNode, layout: ComputedLayout) -> CGRect? {
        switch node {
        case .leaf:
            return nil
        case let .split(id, _, _, first, second):
            if id == splitId {
                let paneIds = first.collectPanes().map(\.paneId) + second.collectPanes().map(\.paneId)
                var unionRect: CGRect?
                for pid in paneIds {
                    guard let paneLayout = layout.panes[pid], !paneLayout.degradation.stackedHidden else { continue }
                    let r = paneLayout.frame.cgRect
                    unionRect = unionRect.map { $0.union(r) } ?? r
                }
                return unionRect
            }
            return splitBounds(for: splitId, in: first, layout: layout)
                ?? splitBounds(for: splitId, in: second, layout: layout)
        }
    }

    /// Computes normalized drag ratio strictly within the owning split's subtree bounds (3A-P1-17).
    func computeNestedSplitRatio(splitId: String, axis: SplitAxis, locationInCanvas: CGPoint) -> Double? {
        guard let activeTab = currentWorkspace?.activeTab,
              let layout = lastComputedLayout,
              let bounds = splitBounds(for: splitId, in: activeTab.root, layout: layout)
        else {
            return nil
        }
        let raw: Double
        if axis == .horizontal {
            raw = Double((locationInCanvas.x - bounds.minX) / max(1, bounds.width))
        } else {
            raw = Double((locationInCanvas.y - bounds.minY) / max(1, bounds.height))
        }
        return max(0.1, min(0.9, raw))
    }

    func dividerHandleView(for splitId: String) -> SplitDividerHandleView? {
        dividerViews[splitId]
    }

    private func updateStackedBar(layout: ComputedLayout, activeTab: WorkspaceTab) {
        guard let firstStacked = layout.degradation.stackedSubtrees.first, firstStacked.paneIds.count > 1 else {
            activeStackedSubtree = nil
            stackedBar.isHidden = true
            stackedBarHeightConstraint.constant = 0
            return
        }

        activeStackedSubtree = firstStacked
        stackedBar.isHidden = false
        stackedBarHeightConstraint.constant = 32

        stackedControl.removeAllSegments()
        for (idx, paneId) in firstStacked.paneIds.enumerated() {
            let label: String
            if let pane = activeTab.root.findPane(paneId) {
                switch pane.kind {
                case let .view(v):
                    label = host.viewSnapshot(for: v.sessionId)?.title
                        ?? SidebarViewController.defaultTitle(forBuiltin: v.context.viewId)
                case let .media(m):
                    label = m.binding?.title ?? "Media"
                }
            } else {
                label = "Pane \(idx + 1)"
            }
            stackedControl.insertSegment(withTitle: label, at: idx, animated: false)
            if paneId == firstStacked.activePaneId {
                stackedControl.selectedSegmentIndex = idx
            }
        }
    }

    private func rebuildDividers(_ dividers: [ComputedDivider], tabId: String) {
        // 3A-P1-17: Retain live SplitDividerHandleViews by splitId across layout passes so an active drag gesture is never killed!
        let aliveSplitIds = Set(dividers.map(\.splitId))
        for obsoleteId in Set(dividerViews.keys).subtracting(aliveSplitIds) {
            dividerViews.removeValue(forKey: obsoleteId)?.removeFromSuperview()
        }

        for div in dividers {
            let visualRect = div.frame.cgRect
            let hitRect: CGRect
            if div.axis == .horizontal {
                hitRect = CGRect(
                    x: visualRect.midX - 4,
                    y: visualRect.minY,
                    width: max(8, visualRect.width),
                    height: visualRect.height
                )
            } else {
                hitRect = CGRect(
                    x: visualRect.minX,
                    y: visualRect.midY - 4,
                    width: visualRect.width,
                    height: max(8, visualRect.height)
                )
            }

            let handle: SplitDividerHandleView
            if let existing = dividerViews[div.splitId] {
                existing.update(divider: div, tabId: tabId)
                handle = existing
            } else {
                let created = SplitDividerHandleView(divider: div, tabId: tabId)
                created.ratioAtPoint = { [weak self] splitId, axis, point in
                    self?.computeNestedSplitRatio(splitId: splitId, axis: axis, locationInCanvas: point)
                }
                created.onRatioChanged = { [weak self] splitId, activeTabId, ratio, commit in
                    guard let self else { return }
                    // A late preview must never overtake cancellation or release.
                    self.pendingResize = Task { @MainActor [previous = self.pendingResize, host = self.host] in
                        await previous?.value
                        guard let ratio = ratio ?? host.workspaceSnapshot?.tabs[activeTabId]?.root.splitRatio(splitId)
                        else { return }
                        _ = await host.dispatchWorkspace(.resizeSplit(
                            tabId: activeTabId,
                            splitId: splitId,
                            ratio: ratio,
                            commit: commit
                        ))
                    }
                }
                canvasView.addSubview(created)
                dividerViews[div.splitId] = created
                handle = created
            }

            handle.frame = hitRect
            canvasView.bringSubviewToFront(handle)
        }
    }

    @objc private func handleStackedSegmentChanged() {
        guard stackedControl.isEnabled, let subtree = activeStackedSubtree,
              let tabId = currentWorkspace?.activeTabId,
              subtree.paneIds.indices.contains(stackedControl.selectedSegmentIndex)
        else { return }
        let selectedPaneId = subtree.paneIds[stackedControl.selectedSegmentIndex]
        // Neither pane can accept shortcuts until Rust commits visibility and focus together.
        stackedControl.isEnabled = false
        Task { @MainActor in
            defer { stackedControl.isEnabled = true }
            guard currentWorkspace?.activeTabId == tabId, activeStackedSubtree == subtree else { return }
            _ = await host.dispatchWorkspace(.selectStackedPane(
                tabId: tabId,
                splitId: subtree.splitId,
                paneId: selectedPaneId
            ))
        }
    }
}

// MARK: - Pane Wrapper with Native Drag-to-Split & Drop Zone Overlay

@MainActor
private final class PaneWrapperView: UIView, UIDragInteractionDelegate, UIDropInteractionDelegate {
    var tabId: String
    let paneId: String

    var onFocusRequested: ((String, String) -> Void)?
    var onDropCommitted: ((WorkspaceDragPayload, String, String, DropEdge?) -> Void)?

    private let dropOverlay = UIView()
    private let focusAccentBar = UIView()
    private var isFocusedState = false
    private var isMultiPaneState = false

    init(tabId: String, paneId: String) {
        self.tabId = tabId
        self.paneId = paneId
        super.init(frame: .zero)
        clipsToBounds = true
        layer.borderWidth = 0
        layer.borderColor = nil
        accessibilityIdentifier = "trove.pane-wrapper.\(paneId)"

        focusAccentBar.backgroundColor = .tintColor
        focusAccentBar.isHidden = true
        focusAccentBar.isUserInteractionEnabled = false
        focusAccentBar.translatesAutoresizingMaskIntoConstraints = false
        focusAccentBar.accessibilityIdentifier = "trove.pane-wrapper.\(paneId).focus-bar"
        addSubview(focusAccentBar)
        NSLayoutConstraint.activate([
            focusAccentBar.topAnchor.constraint(equalTo: topAnchor),
            focusAccentBar.leadingAnchor.constraint(equalTo: leadingAnchor),
            focusAccentBar.trailingAnchor.constraint(equalTo: trailingAnchor),
            focusAccentBar.heightAnchor.constraint(equalToConstant: 2),
        ])

        dropOverlay.backgroundColor = UIColor.tintColor.withAlphaComponent(0.18)
        dropOverlay.layer.borderColor = UIColor.tintColor.cgColor
        dropOverlay.layer.borderWidth = 2
        dropOverlay.isHidden = true
        dropOverlay.isUserInteractionEnabled = false
        addSubview(dropOverlay)

        addGestureRecognizer(PaneFocusRecognizer(target: nil, action: nil))
        addInteraction(UIDragInteraction(delegate: self))
        addInteraction(UIDropInteraction(delegate: self))
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func setFocused(_ focused: Bool, isMultiPane: Bool) {
        isFocusedState = focused
        isMultiPaneState = isMultiPane
        applyFocusChrome()
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        applyFocusChrome()
    }

    override func layoutSubviews() {
        super.layoutSubviews()
        if !focusAccentBar.isHidden {
            bringSubviewToFront(focusAccentBar)
        }
        if !dropOverlay.isHidden {
            bringSubviewToFront(dropOverlay)
        }
    }

    private func applyFocusChrome() {
        if isMultiPaneState {
            let hairline = 1.0 / max(1.0, traitCollection.displayScale)
            layer.borderWidth = hairline
            layer.borderColor = UIColor.separator.withAlphaComponent(0.65).cgColor
            focusAccentBar.isHidden = !isFocusedState
            if isFocusedState {
                bringSubviewToFront(focusAccentBar)
            }
        } else {
            layer.borderWidth = 0
            layer.borderColor = nil
            focusAccentBar.isHidden = true
        }
    }

    // Hit testing also runs for passive probes. Observe actual touch-downs without
    // recognizing a gesture that could compete with child controls or scrolling.
    private final class PaneFocusRecognizer: UIGestureRecognizer {
        override func touchesBegan(_ touches: Set<UITouch>, with event: UIEvent) {
            super.touchesBegan(touches, with: event)
            if let wrapper = view as? PaneWrapperView {
                wrapper.onFocusRequested?(wrapper.tabId, wrapper.paneId)
            }
            state = .failed
        }
    }

    // MARK: UIDragInteractionDelegate

    func dragInteraction(_ interaction: UIDragInteraction, itemsForBeginning session: any UIDragSession) -> [UIDragItem] {
        let provider = NSItemProvider(object: paneId as NSString)
        let item = UIDragItem(itemProvider: provider)
        item.localObject = WorkspaceDragPayload.pane(sourceTabId: tabId, sourcePaneId: paneId)
        return [item]
    }

    // MARK: UIDropInteractionDelegate

    func dropInteraction(_ interaction: UIDropInteraction, canHandle session: any UIDropSession) -> Bool {
        session.items.first?.localObject is WorkspaceDragPayload
    }

    func dropInteraction(_ interaction: UIDropInteraction, sessionDidUpdate session: any UIDropSession) -> UIDropProposal {
        let point = session.location(in: self)
        let edge = computeDropEdge(at: point)
        showDropHighlight(for: edge)
        return UIDropProposal(operation: .move)
    }

    func dropInteraction(_ interaction: UIDropInteraction, sessionDidExit session: any UIDropSession) {
        dropOverlay.isHidden = true
    }

    func dropInteraction(_ interaction: UIDropInteraction, performDrop session: any UIDropSession) {
        dropOverlay.isHidden = true
        guard let first = session.items.first,
              let payload = first.localObject as? WorkspaceDragPayload
        else {
            return
        }
        if case let .pane(sourceTabId, sourcePaneId) = payload,
           sourceTabId == tabId && sourcePaneId == paneId
        {
            return
        }
        let edge = computeDropEdge(at: session.location(in: self))
        onDropCommitted?(payload, tabId, paneId, edge)
    }

    private func computeDropEdge(at point: CGPoint) -> DropEdge? {
        let w = max(1, bounds.width)
        let h = max(1, bounds.height)
        let rx = point.x / w
        let ry = point.y / h
        if rx < 0.25 { return .left }
        if rx > 0.75 { return .right }
        if ry < 0.25 { return .top }
        if ry > 0.75 { return .bottom }
        return nil // center merge
    }

    private func showDropHighlight(for edge: DropEdge?) {
        bringSubviewToFront(dropOverlay)
        dropOverlay.isHidden = false
        switch edge {
        case .left:
            dropOverlay.frame = CGRect(x: 0, y: 0, width: bounds.width * 0.5, height: bounds.height)
        case .right:
            dropOverlay.frame = CGRect(x: bounds.width * 0.5, y: 0, width: bounds.width * 0.5, height: bounds.height)
        case .top:
            dropOverlay.frame = CGRect(x: 0, y: 0, width: bounds.width, height: bounds.height * 0.5)
        case .bottom:
            dropOverlay.frame = CGRect(x: 0, y: bounds.height * 0.5, width: bounds.width, height: bounds.height * 0.5)
        case nil:
            dropOverlay.frame = bounds.insetBy(dx: 8, dy: 8)
        }
    }
}

// MARK: - Interactive Split Divider Handle

private extension PaneNode {
    func splitRatio(_ splitId: String) -> Double? {
        guard case let .split(id, _, ratio, first, second) = self else { return nil }
        return id == splitId ? ratio : first.splitRatio(splitId) ?? second.splitRatio(splitId)
    }
}

@MainActor
final class SplitDividerHandleView: UIView {
    private(set) var divider: ComputedDivider
    private(set) var tabId: String
    fileprivate var ratioAtPoint: ((String, SplitAxis, CGPoint) -> Double?)?
    fileprivate var onRatioChanged: ((String, String, Double?, Bool) -> Void)?

    private let line = UIView()
    private var lineConstraints: [NSLayoutConstraint] = []

    init(divider: ComputedDivider, tabId: String) {
        self.divider = divider
        self.tabId = tabId
        super.init(frame: .zero)
        backgroundColor = .clear
        accessibilityIdentifier = "trove.split-divider.\(divider.splitId)"

        isAccessibilityElement = true
        accessibilityTraits = .adjustable

        line.isUserInteractionEnabled = false
        line.backgroundColor = .separator
        line.translatesAutoresizingMaskIntoConstraints = false
        addSubview(line)
        installLineConstraints(for: divider.axis)

        let pan = UIPanGestureRecognizer(target: self, action: #selector(handlePan(_:)))
        addGestureRecognizer(pan)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func update(divider: ComputedDivider, tabId: String) {
        let axisChanged = self.divider.axis != divider.axis
        self.divider = divider
        self.tabId = tabId
        if axisChanged {
            installLineConstraints(for: divider.axis)
        }
    }

    private func installLineConstraints(for axis: SplitAxis) {
        accessibilityLabel = axis == .horizontal ? "Left pane width" : "Top pane height"
        NSLayoutConstraint.deactivate(lineConstraints)
        if axis == .horizontal {
            lineConstraints = [
                line.centerXAnchor.constraint(equalTo: centerXAnchor),
                line.topAnchor.constraint(equalTo: topAnchor),
                line.bottomAnchor.constraint(equalTo: bottomAnchor),
                line.widthAnchor.constraint(equalToConstant: 1),
            ]
        } else {
            lineConstraints = [
                line.centerYAnchor.constraint(equalTo: centerYAnchor),
                line.leadingAnchor.constraint(equalTo: leadingAnchor),
                line.trailingAnchor.constraint(equalTo: trailingAnchor),
                line.heightAnchor.constraint(equalToConstant: 1),
            ]
        }
        NSLayoutConstraint.activate(lineConstraints)
    }

    // Start at the rendered position. A minimum pane width can put the divider
    // several steps away from the ratio stored in the workspace.
    private var visibleRatio: Double? {
        guard superview != nil else { return nil }
        return ratioAtPoint?(divider.splitId, divider.axis, center)
    }

    override var accessibilityValue: String? {
        get { visibleRatio?.formatted(.percent.precision(.fractionLength(0))) }
        set { super.accessibilityValue = newValue }
    }

    override func accessibilityIncrement() { adjust(by: 0.05) }
    override func accessibilityDecrement() { adjust(by: -0.05) }

    private func adjust(by step: Double) {
        guard let ratio = visibleRatio else { return }
        onRatioChanged?(divider.splitId, tabId, max(0.1, min(0.9, ratio + step)), true)
    }

    @objc private func handlePan(_ gesture: UIPanGestureRecognizer) {
        updatePan(gesture.state, locationInCanvas: gesture.location(in: superview))
    }

    func updatePan(_ state: UIGestureRecognizer.State, locationInCanvas: CGPoint) {
        switch state {
        case .changed, .ended:
            guard let ratio = ratioAtPoint?(divider.splitId, divider.axis, locationInCanvas) else { return }
            onRatioChanged?(divider.splitId, tabId, ratio, state == .ended)
        case .cancelled:
            // The workspace JSON still carries the committed ratio, even at a clamped width.
            onRatioChanged?(divider.splitId, tabId, nil, false)
        default:
            break
        }
    }
}
