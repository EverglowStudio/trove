import UIKit

/// Contiguous visual section grouping `ViewRow`s under their Rust `SectionSnapshot` headers
/// (supporting both single-level daily date headers and multi-level similarity band + cluster headers).
struct RenderedViewSection: Equatable, Sendable {
    let id: String
    let ancestorHeaders: [SectionSnapshot]
    let header: SectionSnapshot?
    let rows: [ViewRow]
    let flatRowOffset: Int

    var hasVisibleHeader: Bool {
        !ancestorHeaders.isEmpty || header != nil
    }
}

/// Pure UIKit View Pane supporting Compact List, Gallery, and Column layouts, IME-safe inline `⌘F` search,
/// sticky wide list column headers (sort / drag-resize / drag-reorder), narrow auto-collapse, bounded
/// `TroveUiThumbnails` viewport sync, and an embedded pane-local `InspectorViewController`.
@MainActor
final class ViewPaneViewController: UIViewController {
    static let compactListRowHeight: CGFloat = 34.0
    static let toolbarHeight: CGFloat = 36.0
    static let stickyHeaderHeight: CGFloat = 28.0
    static let searchDebounceNanoseconds: UInt64 = 250_000_000

    let host: UiHostController
    /// Mutable owning tab ID updated across cross-tab reparenting (3A-P1-7).
    var tabId: String
    let paneId: String
    let sessionId: String
    let viewId: String
    let initialContext: ViewPaneContext?

    private var resolvedTabId: String { host.currentTabId(forPaneId: paneId) ?? tabId }

    private(set) var currentSnapshot: ViewSnapshot?
    private(set) var currentConnection: ConnectionSnapshot?
    private(set) var currentTargetStatus: TargetStatusSnapshot?
    private(set) var currentDegradation: PaneDegradation = .none
    private(set) var renderedSections: [RenderedViewSection] = []

    /// Auditable count of sort taps triggered on the sticky list header (used to prove drag never fires sort).
    private(set) var headerSortTriggerCount: Int = 0
    private(set) var lastSortedFieldKey: String?
    /// Auditable count of search text dispatches sent to Rust (used to prove IME composition is never dispatched).
    private(set) var dispatchedSearchTexts: [String] = []
    /// Gallery zoom tile width (pt) with anchor preservation across zoom changes.
    private(set) var galleryTileWidth: CGFloat = 152.0
    private(set) var lastGalleryAnchorRowId: String?
    private(set) var thumbnailViewportGeneration: UInt64 = 0

    let inspectorController: InspectorViewController

    private var viewToken: UUID?
    private var connectionToken: UUID?
    private var targetStatusToken: UUID?
    private var thumbnailImageToken: UUID?
    private var sessionOpenTask: Task<Void, Never>?
    private var lastReportedWidth: Double = 0
    private var searchDebounceTask: Task<Void, Never>?
    private var isInspectorManuallyHidden = false
    private var lastSubmittedSearchFromSnapshot: String = ""
    private var lastPaginationGeneration: UInt64 = 0
    private var lastNextPageRequestKey: String?
    private var lastPrevPageRequestKey: String?
    private var lastRestoredAnchorKey: String?
    private var wasSearchActive = false
    private var lastSyncedWorkspaceContext: ViewPaneContext?

    // Top 36pt single-row toolbar
    private let toolbarView = UIView()
    private let titleLabel = UILabel()
    private let layoutSegmented = UISegmentedControl(items: ["List", "Gallery", "Column"])
    private let layoutCompactButton = UIButton(type: .system)
    private let searchToggleButton = UIButton(type: .system)
    private let searchActivePillButton = UIButton(type: .system)
    private let searchField = UITextField()
    private let searchExitButton = UIButton(type: .system)
    private let rerandomizeButton = UIButton(type: .system)
    private let editViewButton = UIButton(type: .system)
    private let saveAsButton = UIButton(type: .system)
    private let refreshPillButton = UIButton(type: .system)
    private let connectionBadgeLabel = UILabel()
    private let inspectorToggleButton = UIButton(type: .system)

    // Phase banner (IndexPreparing / IndexCatchingUp / Empty / Error / Disconnected / PermissionDenied)
    private let phaseBannerView = UIView()
    private let phaseBannerLabel = UILabel()

    // Main content split: left content area + right local inspector
    private let bodyContainer = UIView()
    private let contentArea = UIView()
    private let inspectorContainer = UIView()
    private var inspectorWidthConstraint: NSLayoutConstraint!

    // 1) Compact List Mode
    private let listContainer = UIView()
    private let stickyHeaderView = StickyListHeaderView()
    private var stickyHeaderHeightConstraint: NSLayoutConstraint!
    private var listCollectionView: UICollectionView!

    // 2) Gallery Mode
    private let galleryContainer = UIView()
    private let galleryZoomBar = UIView()
    private let galleryZoomSlider = UISlider()
    private var galleryCollectionView: UICollectionView!

    // 3) Column Mode
    private let columnContainer = UIView()
    private let breadcrumbBar = UIView()
    private let columnBackButton = UIButton(type: .system)
    private let breadcrumbLabel = UILabel()
    private let columnScrollView = UIScrollView()
    private let columnStackView = UIStackView()
    private var columnViews: [DirectoryColumnView] = []
    private let columnLeafCard = UIView()
    private let columnLeafLabel = UILabel()

    init(
        host: UiHostController,
        tabId: String,
        paneId: String,
        sessionId: String,
        viewId: String,
        initialContext: ViewPaneContext? = nil
    ) {
        self.host = host
        self.tabId = tabId
        self.paneId = paneId
        self.sessionId = sessionId
        self.viewId = viewId
        self.initialContext = initialContext
        self.inspectorController = InspectorViewController(host: host, paneId: paneId)
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        searchDebounceTask?.cancel()
        let host = self.host
        let sessionId = self.sessionId
        let paneId = self.paneId
        let vTok = viewToken
        let cTok = connectionToken
        let tsTok = targetStatusToken
        let tTok = thumbnailImageToken
        Task { @MainActor in
            if let vTok { host.removeViewObserver(sessionId: sessionId, token: vTok) }
            if let cTok { host.removeConnectionObserver(cTok) }
            if let tsTok { host.removeTargetStatusObserver(tsTok) }
            if let tTok { host.removeThumbnailImageObserver(tTok) }
            await host.clearGalleryThumbnailViewport(paneId: paneId)
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.view-pane.\(paneId)"

        buildToolbar()
        buildPhaseBanner()
        buildBodyAndInspector()
        buildListMode()
        buildGalleryMode()
        buildColumnMode()
        installRootConstraints()

        viewToken = host.observeView(sessionId: sessionId) { [weak self] snapshot in
            self?.applyViewSnapshot(snapshot)
        }
        connectionToken = host.observeConnection { [weak self] conn in
            self?.applyConnectionSnapshot(conn)
        }
        targetStatusToken = host.observeTargetStatus { [weak self] status in
            self?.currentTargetStatus = status
            self?.refreshConnectionAndTargetBadge()
            self?.updateWriteCeilingButtons()
        }
        thumbnailImageToken = host.observeThumbnailImage { [weak self] key, image in
            self?.applyDecodedThumbnail(key: key, image: image)
        }

        // 3A-P1-8, 3A-P1-13 & B01/B08: Restore initial context (including searchQuery!) + persisted device
        // list column preferences, and replay measured viewport width right after async ViewSession acquisition!
        let openContextJson: String?
        if let ctx = initialContext {
            let payload = ViewOpenContextPayload(
                layout: ctx.layout,
                columnPath: ctx.columnPath,
                queryOverrideJson: ctx.queryOverrideJson,
                selection: ctx.selection,
                anchor: ctx.anchor,
                searchQuery: ctx.searchQuery,
                listColumnPrefs: host.loadListColumnPreferences(forViewId: viewId)
            )
            openContextJson = try? UiJson.encode(payload)
        } else if let savedPrefs = host.loadListColumnPreferences(forViewId: viewId) {
            let payload = ViewOpenContextPayload(listColumnPrefs: savedPrefs)
            openContextJson = try? UiJson.encode(payload)
        } else {
            openContextJson = nil
        }

        let initialBatchContext = initialContext?.batchContext
        let initialSearchQuery = initialContext?.searchQuery
        let initialSelection = initialContext?.selection
        let initialAnchor = initialContext?.anchor

        sessionOpenTask = Task { @MainActor [weak self] in
            guard let self else { return }
            if let batchCtx = initialBatchContext {
                _ = try? await self.host.openBatchViewSession(
                    sessionId: self.sessionId,
                    context: batchCtx
                )
            } else {
                _ = try? await self.host.ensureViewSession(
                    sessionId: self.sessionId,
                    viewId: self.viewId,
                    contextJson: openContextJson
                )
            }
            // B01/B08: Restore cloned/rehydrated search query in collapsed icon+query badge form!
            if let query = initialSearchQuery, !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                await self.host.restoreSearchContextIfNeeded(
                    sessionId: self.sessionId,
                    searchQuery: query,
                    selection: initialSelection,
                    anchor: initialAnchor
                )
            }
            // 3A-P1-13: Replay measured content width immediately after ViewSession opens.
            let measuredWidth = Double(self.contentArea.bounds.width)
            if measuredWidth > 20 {
                self.lastReportedWidth = measuredWidth
                _ = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .setAvailableWidth(width: measuredWidth)
                )
            }
        }
    }

    private func dispatchViewIntent(_ intent: ViewIntent) {
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.sessionOpenTask?.value
            _ = await self.host.dispatchView(sessionId: self.sessionId, intent)
        }
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        updateInspectorVisibility()

        let contentWidth = Double(contentArea.bounds.width)
        if contentWidth > 20, abs(contentWidth - lastReportedWidth) > 2.0 {
            lastReportedWidth = contentWidth
            dispatchViewIntent(.setAvailableWidth(width: contentWidth))
        }

        if currentSnapshot?.layout == .gallery {
            syncGalleryThumbnailViewport()
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        withdrawThumbnailViewport()
    }

    // MARK: - List/Gallery/Column Keyboard Navigation (3A-P1-12)

    func selectPreviousRow() {
        guard let rows = currentSnapshot?.rows, !rows.isEmpty else { return }
        if let sel = currentSnapshot?.selection,
           let idx = rows.firstIndex(where: { $0.rowId == sel })
        {
            let prev = max(0, idx - 1)
            selectRowAndScrollVisible(rows[prev], at: prev)
        } else {
            selectRowAndScrollVisible(rows[0], at: 0)
        }
    }

    func selectNextRow() {
        guard let rows = currentSnapshot?.rows, !rows.isEmpty else { return }
        if let sel = currentSnapshot?.selection,
           let idx = rows.firstIndex(where: { $0.rowId == sel })
        {
            let next = min(rows.count - 1, idx + 1)
            selectRowAndScrollVisible(rows[next], at: next)
        } else {
            selectRowAndScrollVisible(rows[0], at: 0)
        }
    }

    func handleNavigateLeftKey() {
        guard let snap = currentSnapshot else { return }
        switch snap.layout {
        case .column:
            dispatchViewIntent(.columnBack)
        case .gallery, .list:
            selectPreviousRow()
        }
    }

    func handleNavigateRightKey() {
        guard let snap = currentSnapshot else { return }
        switch snap.layout {
        case .column:
            if let nav = snap.columnNavigator,
               let activeCol = nav.columns.last,
               let selId = activeCol.selection
            {
                dispatchViewIntent(.columnSelectEntry(columnIndex: activeCol.columnIndex, rowId: selId))
            }
        case .gallery, .list:
            selectNextRow()
        }
    }

    func openOrPreviewSelectedRow() {
        guard let snap = currentSnapshot else { return }
        let targetRow: ViewRow?
        if let sel = snap.selection {
            targetRow = snap.rows.first(where: { $0.rowId == sel })
        } else {
            targetRow = snap.rows.first
        }
        guard let row = targetRow else { return }
        dispatchViewIntent(.openMedia(rowId: row.rowId, memberIndex: nil))
    }

    private func selectRowAndScrollVisible(_ row: ViewRow, at flatIndex: Int) {
        selectRowForInspector(row)
        guard let indexPath = indexPathForFlatRowIndex(flatIndex) else { return }
        if currentSnapshot?.layout == .list, isValidIndexPath(indexPath, in: listCollectionView) {
            listCollectionView.scrollToItem(at: indexPath, at: .centeredVertically, animated: false)
        } else if currentSnapshot?.layout == .gallery, isValidIndexPath(indexPath, in: galleryCollectionView) {
            galleryCollectionView.scrollToItem(at: indexPath, at: .centeredVertically, animated: false)
        }
    }

    // MARK: - Degradation & External Focus Hooks

    func applyDegradation(_ degradation: PaneDegradation) {
        currentDegradation = degradation
        let collapseTools = degradation.collapsedSearchAndSecondaryTools
        layoutSegmented.isHidden = collapseTools
        layoutCompactButton.isHidden = !collapseTools
        editViewButton.isHidden = collapseTools || !(currentSnapshot?.capabilities.canEditView ?? false)
        saveAsButton.isHidden = collapseTools
        updateInspectorVisibility()
    }

    func focusSearchBar() {
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.sessionOpenTask?.value
            _ = await self.host.dispatchView(sessionId: self.sessionId, .enterSearch)
            self.expandSearchField(becomeFirstResponder: true)
        }
    }

    func exitSearch() {
        searchDebounceTask?.cancel()
        searchField.resignFirstResponder()
        dispatchViewIntent(.exitSearch)
    }

    // MARK: - Public Inspection / Testing Accessors

    var compactListCollectionView: UICollectionView { listCollectionView }
    var galleryGridCollectionView: UICollectionView { galleryCollectionView }
    var inlineSearchTextField: UITextField { searchField }
    var activeSearchPillButton: UIButton { searchActivePillButton }
    var toolbarRerandomizeButton: UIButton { rerandomizeButton }
    var toolbarSaveAsButton: UIButton { saveAsButton }
    var connectionStatusBadgeLabel: UILabel { connectionBadgeLabel }
    var stickyListHeader: StickyListHeaderView { stickyHeaderView }
    var visiblePhaseBannerText: String? { phaseBannerView.isHidden ? nil : phaseBannerLabel.text }
    var visibleBreadcrumbText: String? { breadcrumbBar.isHidden ? nil : breadcrumbLabel.text }
    var renderedColumnCount: Int { columnViews.count }

    func columnView(at visiblePosition: Int) -> UIView? {
        columnViews.indices.contains(visiblePosition) ? columnViews[visiblePosition] : nil
    }

    func columnTableView(at visiblePosition: Int) -> UITableView? {
        columnViews.indices.contains(visiblePosition) ? columnViews[visiblePosition].columnTableView : nil
    }

    /// Evaluates directional boundary pagination for the active List or Gallery collection view (testable helper).
    func evaluatePaginationForCurrentScroll() {
        guard let snapshot = currentSnapshot else { return }
        if snapshot.layout == .list {
            triggerDirectionalPaginationIfNeeded(for: listCollectionView, snapshot: snapshot)
        } else if snapshot.layout == .gallery {
            triggerDirectionalPaginationIfNeeded(for: galleryCollectionView, snapshot: snapshot)
        }
    }

    /// Programmatic toolbar Save-As entrypoint creating a NEW view ID via Rust `ViewEditorSession.saveAs` (A05).
    @discardableResult
    func triggerSaveAs(newName: String? = nil) async -> ViewRecord? {
        let resolvedName = newName ?? ((currentSnapshot?.title ?? "View") + " Copy")
        return await host.saveViewAsNew(
            sourceViewId: currentSnapshot?.viewId ?? viewId,
            newName: resolvedName,
            preferredLayout: currentSnapshot?.layout
        )
    }

    /// Programmatic toolbar Re-Randomize entrypoint invoking Rust `TroveUiView.runActionJson("view.rerandomize")` (G02).
    @discardableResult
    func triggerRerandomize(orderIndex: Int? = nil, newSeed: Int64? = nil) async -> ViewSnapshot? {
        var payloadDict: [String: Any] = [:]
        if let orderIndex { payloadDict["order_index"] = orderIndex }
        if let newSeed { payloadDict["new_seed"] = newSeed }
        let payloadJson: String?
        if payloadDict.isEmpty {
            payloadJson = nil
        } else if let data = try? JSONSerialization.data(withJSONObject: payloadDict),
                  let str = String(data: data, encoding: .utf8)
        {
            payloadJson = str
        } else {
            payloadJson = nil
        }
        return await host.runViewAction(
            sessionId: sessionId,
            actionKey: "view.rerandomize",
            rowId: nil,
            commandId: UUIDv7.generate(),
            payloadJson: payloadJson
        )
    }

    /// Direct IME-aware search change entry point (called by UITextField editingChanged & testable directly).
    func handleSearchTextEdited(immediateDebounceForTesting: Bool = false) {
        // IME guard: NEVER dispatch intermediate marked composition text.
        if searchField.markedTextRange != nil {
            return
        }
        let text = searchField.text ?? ""
        searchDebounceTask?.cancel()
        if immediateDebounceForTesting {
            dispatchedSearchTexts.append(text)
            Task { @MainActor in
                _ = await host.dispatchView(sessionId: sessionId, .updateSearchText(text: text))
            }
            return
        }
        searchDebounceTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: Self.searchDebounceNanoseconds)
            guard let self, !Task.isCancelled else { return }
            guard self.searchField.markedTextRange == nil else { return }
            let committed = self.searchField.text ?? ""
            self.dispatchedSearchTexts.append(committed)
            _ = await self.host.dispatchView(sessionId: self.sessionId, .updateSearchText(text: committed))
        }
    }

    /// Updates gallery tile zoom width while preserving the first-visible anchor row.
    func setGalleryTileWidth(_ newWidth: CGFloat) {
        let clamped = max(100, min(260, newWidth))
        let anchorRowId = firstVisibleGalleryRowId()
        lastGalleryAnchorRowId = anchorRowId
        galleryTileWidth = clamped
        galleryZoomSlider.value = Float(clamped)
        galleryCollectionView.collectionViewLayout.invalidateLayout()
        galleryCollectionView.layoutIfNeeded()

        if let anchorRowId,
           let rows = currentSnapshot?.rows,
           let idx = rows.firstIndex(where: { $0.rowId == anchorRowId }),
           let indexPath = indexPathForFlatRowIndex(idx),
           isValidIndexPath(indexPath, in: galleryCollectionView)
        {
            galleryCollectionView.scrollToItem(
                at: indexPath,
                at: .top,
                animated: false
            )
        }
        syncGalleryThumbnailViewport()
    }

    // MARK: - UI Construction

    private func buildToolbar() {
        toolbarView.translatesAutoresizingMaskIntoConstraints = false
        toolbarView.backgroundColor = .secondarySystemBackground
        toolbarView.accessibilityIdentifier = "trove.view.toolbar.\(paneId)"
        view.addSubview(toolbarView)

        let stack = UIStackView()
        stack.axis = .horizontal
        stack.alignment = .center
        stack.spacing = 6
        stack.translatesAutoresizingMaskIntoConstraints = false
        toolbarView.addSubview(stack)

        titleLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        titleLabel.textColor = .label
        titleLabel.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        titleLabel.accessibilityIdentifier = "trove.view.title"

        layoutSegmented.selectedSegmentIndex = 0
        layoutSegmented.apportionsSegmentWidthsByContent = true
        layoutSegmented.accessibilityIdentifier = "trove.view.layout-switcher"
        layoutSegmented.addTarget(self, action: #selector(handleLayoutSegmentedChanged), for: .valueChanged)

        layoutCompactButton.setImage(UIImage(systemName: "square.grid.2x2"), for: .normal)
        layoutCompactButton.showsMenuAsPrimaryAction = true
        layoutCompactButton.isHidden = true
        layoutCompactButton.accessibilityIdentifier = "trove.view.layout-menu"
        layoutCompactButton.menu = UIMenu(children: [
            UIAction(title: "List", image: UIImage(systemName: "list.bullet")) { [weak self] _ in self?.switchLayout(.list) },
            UIAction(title: "Gallery", image: UIImage(systemName: "square.grid.2x2")) { [weak self] _ in self?.switchLayout(.gallery) },
            UIAction(title: "Column", image: UIImage(systemName: "rectangle.split.3x1")) { [weak self] _ in self?.switchLayout(.column) },
        ])

        searchToggleButton.setImage(UIImage(systemName: "magnifyingglass"), for: .normal)
        searchToggleButton.accessibilityIdentifier = "trove.view.search-button"
        searchToggleButton.accessibilityLabel = "Search"
        searchToggleButton.addTarget(self, action: #selector(handleSearchToggleTapped), for: .touchUpInside)

        searchActivePillButton.setImage(UIImage(systemName: "magnifyingglass"), for: .normal)
        searchActivePillButton.titleLabel?.font = .systemFont(ofSize: 11, weight: .medium)
        searchActivePillButton.layer.cornerRadius = 10
        searchActivePillButton.backgroundColor = UIColor.tintColor.withAlphaComponent(0.14)
        searchActivePillButton.isHidden = true
        searchActivePillButton.accessibilityIdentifier = "trove.view.search-active-pill"
        searchActivePillButton.addTarget(self, action: #selector(handleSearchToggleTapped), for: .touchUpInside)

        searchField.placeholder = "Search…"
        searchField.borderStyle = .roundedRect
        searchField.font = .systemFont(ofSize: 12)
        searchField.returnKeyType = .search
        searchField.clearButtonMode = .whileEditing
        searchField.isHidden = true
        searchField.delegate = self
        searchField.accessibilityIdentifier = "trove.view.search-input"
        searchField.addTarget(self, action: #selector(handleSearchEditingChanged), for: .editingChanged)
        searchField.widthAnchor.constraint(greaterThanOrEqualToConstant: 140).isActive = true
        searchField.widthAnchor.constraint(lessThanOrEqualToConstant: 240).isActive = true

        searchExitButton.setImage(UIImage(systemName: "xmark.circle.fill"), for: .normal)
        searchExitButton.tintColor = .secondaryLabel
        searchExitButton.isHidden = true
        searchExitButton.accessibilityIdentifier = "trove.view.search-exit"
        searchExitButton.addTarget(self, action: #selector(handleSearchExitTapped), for: .touchUpInside)

        rerandomizeButton.setImage(UIImage(systemName: "shuffle"), for: .normal)
        rerandomizeButton.isHidden = true
        rerandomizeButton.accessibilityIdentifier = "trove.view.rerandomize"
        rerandomizeButton.accessibilityLabel = "Re-randomize"
        rerandomizeButton.addTarget(self, action: #selector(handleRerandomizeTapped), for: .touchUpInside)

        editViewButton.setTitle("Edit", for: .normal)
        editViewButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .medium)
        editViewButton.accessibilityIdentifier = "trove.view.edit-view"
        editViewButton.addTarget(self, action: #selector(handleEditViewTapped), for: .touchUpInside)

        saveAsButton.setTitle("Save As", for: .normal)
        saveAsButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .medium)
        saveAsButton.accessibilityIdentifier = "trove.view.save-as"
        saveAsButton.addTarget(self, action: #selector(handleSaveAsTapped), for: .touchUpInside)

        refreshPillButton.titleLabel?.font = .systemFont(ofSize: 11, weight: .semibold)
        refreshPillButton.layer.cornerRadius = 10
        refreshPillButton.backgroundColor = UIColor.tintColor.withAlphaComponent(0.16)
        refreshPillButton.isHidden = true
        refreshPillButton.accessibilityIdentifier = "trove.view.refresh-pill"
        refreshPillButton.addTarget(self, action: #selector(handleRefreshPillTapped), for: .touchUpInside)

        connectionBadgeLabel.font = .systemFont(ofSize: 11, weight: .medium)
        connectionBadgeLabel.textColor = .secondaryLabel
        connectionBadgeLabel.textAlignment = .center
        connectionBadgeLabel.layer.cornerRadius = 6
        connectionBadgeLabel.clipsToBounds = true
        connectionBadgeLabel.text = " Local Library "
        connectionBadgeLabel.isUserInteractionEnabled = true
        connectionBadgeLabel.accessibilityIdentifier = "trove.view.connection-badge"
        let badgeTap = UITapGestureRecognizer(target: self, action: #selector(handleConnectionBadgeTapped))
        connectionBadgeLabel.addGestureRecognizer(badgeTap)

        inspectorToggleButton.setImage(UIImage(systemName: "sidebar.right"), for: .normal)
        inspectorToggleButton.accessibilityIdentifier = "trove.view.inspector-toggle"
        inspectorToggleButton.addTarget(self, action: #selector(handleInspectorToggleTapped), for: .touchUpInside)

        let spacer = UIView()
        spacer.setContentHuggingPriority(.defaultLow, for: .horizontal)

        for v in [
            titleLabel,
            layoutSegmented,
            layoutCompactButton,
            spacer,
            searchToggleButton,
            searchActivePillButton,
            searchField,
            searchExitButton,
            rerandomizeButton,
            refreshPillButton,
            editViewButton,
            saveAsButton,
            connectionBadgeLabel,
            inspectorToggleButton,
        ] {
            stack.addArrangedSubview(v)
        }

        NSLayoutConstraint.activate([
            stack.leadingAnchor.constraint(equalTo: toolbarView.leadingAnchor, constant: 8),
            stack.trailingAnchor.constraint(equalTo: toolbarView.trailingAnchor, constant: -8),
            stack.topAnchor.constraint(equalTo: toolbarView.topAnchor),
            stack.bottomAnchor.constraint(equalTo: toolbarView.bottomAnchor),
        ])
    }

    private func buildPhaseBanner() {
        phaseBannerView.translatesAutoresizingMaskIntoConstraints = false
        phaseBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.12)
        phaseBannerView.isHidden = true
        phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"
        view.addSubview(phaseBannerView)

        phaseBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        phaseBannerLabel.textColor = .label
        phaseBannerLabel.numberOfLines = 2
        phaseBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        phaseBannerView.addSubview(phaseBannerLabel)

        NSLayoutConstraint.activate([
            phaseBannerLabel.topAnchor.constraint(equalTo: phaseBannerView.topAnchor, constant: 6),
            phaseBannerLabel.bottomAnchor.constraint(equalTo: phaseBannerView.bottomAnchor, constant: -6),
            phaseBannerLabel.leadingAnchor.constraint(equalTo: phaseBannerView.leadingAnchor, constant: 10),
            phaseBannerLabel.trailingAnchor.constraint(equalTo: phaseBannerView.trailingAnchor, constant: -10),
        ])
    }

    private func buildBodyAndInspector() {
        bodyContainer.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(bodyContainer)

        contentArea.translatesAutoresizingMaskIntoConstraints = false
        bodyContainer.addSubview(contentArea)

        inspectorContainer.translatesAutoresizingMaskIntoConstraints = false
        bodyContainer.addSubview(inspectorContainer)

        addChild(inspectorController)
        inspectorController.view.translatesAutoresizingMaskIntoConstraints = false
        inspectorContainer.addSubview(inspectorController.view)
        inspectorController.didMove(toParent: self)

        inspectorController.onReloadRequested = { [weak self] in
            guard let self else { return }
            Task { @MainActor in
                _ = await self.host.dispatchView(sessionId: self.sessionId, .applyRefresh)
            }
        }
        inspectorController.onOpenMember = { [weak self] member in
            guard let self else { return }
            let inspSnap = self.inspectorController.currentSnapshot
            // 3A-P1-10: Honor Rust multi-work disambiguation & orphan preview-only semantics!
            if case let .ambiguousMultiWork(_, _, chosenWorkId, _, _) = inspSnap.detail?.disambiguation,
               chosenWorkId == nil
            {
                return
            }
            let isOrphan: Bool
            if case .orphanFile = inspSnap.detail?.disambiguation {
                isOrphan = true
            } else {
                isOrphan = false
            }
            let resolvedWorkId: String? = isOrphan ? nil : inspSnap.resolvedWorkId
            let resolvedArtifactId: String? = isOrphan ? nil : (inspSnap.resolvedArtifactId ?? member.artifactId)
            let resolvedBindingId: String? = isOrphan ? nil : (inspSnap.resolvedBindingId ?? member.bindingId)
            let canonicalRowId = inspSnap.target?.rowId ?? self.currentSnapshot?.selection ?? member.fileId
            let binding = MediaPaneBinding(
                title: member.title,
                rowId: canonicalRowId,
                workId: resolvedWorkId,
                artifactId: resolvedArtifactId,
                bindingId: resolvedBindingId,
                fileId: member.fileId,
                expectedHash: member.expectedHash,
                expectedSize: member.expectedSize,
                aliasOccurrence: nil,
                mediaKind: member.mediaKind
            )
            let currentTab = self.resolvedTabId
            let openTarget = MediaOpenTarget(
                sessionId: self.sessionId,
                queryGeneration: self.currentSnapshot?.generation ?? 1,
                rowId: canonicalRowId,
                title: member.title,
                workId: resolvedWorkId,
                artifactId: resolvedArtifactId,
                bindingId: resolvedBindingId,
                fileId: member.fileId,
                expectedHash: member.expectedHash,
                expectedSize: member.expectedSize,
                aliasOccurrence: nil,
                mediaKind: member.mediaKind
            )
            let memberIndex = inspSnap.detail?.members.firstIndex(where: { $0.fileId == member.fileId }).map { UInt32($0) }
            self.host.registerPendingMediaOpenSource(
                sessionId: self.sessionId,
                queryGeneration: self.currentSnapshot?.generation ?? 1,
                target: openTarget,
                memberIndex: memberIndex
            )
            Task { @MainActor in
                _ = await self.host.dispatchWorkspace(.doubleClickMedia(
                    tabId: currentTab,
                    paneId: self.paneId,
                    media: binding
                ))
            }
        }

        inspectorWidthConstraint = inspectorContainer.widthAnchor.constraint(equalToConstant: 264)
        NSLayoutConstraint.activate([
            contentArea.topAnchor.constraint(equalTo: bodyContainer.topAnchor),
            contentArea.leadingAnchor.constraint(equalTo: bodyContainer.leadingAnchor),
            contentArea.bottomAnchor.constraint(equalTo: bodyContainer.bottomAnchor),

            inspectorContainer.topAnchor.constraint(equalTo: bodyContainer.topAnchor),
            inspectorContainer.leadingAnchor.constraint(equalTo: contentArea.trailingAnchor),
            inspectorContainer.trailingAnchor.constraint(equalTo: bodyContainer.trailingAnchor),
            inspectorContainer.bottomAnchor.constraint(equalTo: bodyContainer.bottomAnchor),
            inspectorWidthConstraint,

            inspectorController.view.topAnchor.constraint(equalTo: inspectorContainer.topAnchor),
            inspectorController.view.leadingAnchor.constraint(equalTo: inspectorContainer.leadingAnchor),
            inspectorController.view.trailingAnchor.constraint(equalTo: inspectorContainer.trailingAnchor),
            inspectorController.view.bottomAnchor.constraint(equalTo: inspectorContainer.bottomAnchor),
        ])
    }

    private func buildListMode() {
        listContainer.translatesAutoresizingMaskIntoConstraints = false
        contentArea.addSubview(listContainer)

        stickyHeaderView.translatesAutoresizingMaskIntoConstraints = false
        stickyHeaderView.onSortColumn = { [weak self] fieldKey in
            guard let self else { return }
            self.headerSortTriggerCount += 1
            self.lastSortedFieldKey = fieldKey
            // 3A-P1-14: Dispatch typed Rust `ViewIntent.sortByField` so FieldRegistry validates and requeries!
            self.dispatchViewIntent(.sortByField(fieldKey: fieldKey, direction: nil))
        }
        stickyHeaderView.onResizeColumn = { [weak self] fieldKey, newWidth in
            guard let self else { return }
            Task { @MainActor in
                await self.sessionOpenTask?.value
                if let updated = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .resizeListColumn(fieldKey: fieldKey, width: newWidth)
                ) {
                    // 3A-P1-13: Persist updated column preferences for restart recovery.
                    self.host.saveListColumnPreferences(
                        ListColumnPreferences(columns: updated.listColumns.visibleColumns),
                        forViewId: self.viewId
                    )
                }
            }
        }
        stickyHeaderView.onReorderColumn = { [weak self] fromIdx, toIdx in
            guard let self else { return }
            Task { @MainActor in
                await self.sessionOpenTask?.value
                if let updated = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .reorderListColumn(fromIndex: fromIdx, toIndex: toIdx)
                ) {
                    self.host.saveListColumnPreferences(
                        ListColumnPreferences(columns: updated.listColumns.visibleColumns),
                        forViewId: self.viewId
                    )
                }
            }
        }
        listContainer.addSubview(stickyHeaderView)

        let flow = UICollectionViewFlowLayout()
        flow.scrollDirection = .vertical
        flow.minimumLineSpacing = 0
        flow.minimumInteritemSpacing = 0

        listCollectionView = UICollectionView(frame: .zero, collectionViewLayout: flow)
        listCollectionView.translatesAutoresizingMaskIntoConstraints = false
        listCollectionView.backgroundColor = .systemBackground
        listCollectionView.dataSource = self
        listCollectionView.delegate = self
        listCollectionView.register(CompactListRowCell.self, forCellWithReuseIdentifier: CompactListRowCell.reuseId)
        listCollectionView.register(
            ViewSectionHeaderView.self,
            forSupplementaryViewOfKind: UICollectionView.elementKindSectionHeader,
            withReuseIdentifier: ViewSectionHeaderView.reuseId
        )
        listCollectionView.accessibilityIdentifier = "trove.view.compact-list"
        listContainer.addSubview(listCollectionView)

        let doubleTap = UITapGestureRecognizer(target: self, action: #selector(handleListDoubleTap(_:)))
        doubleTap.numberOfTapsRequired = 2
        doubleTap.delaysTouchesBegan = false
        listCollectionView.addGestureRecognizer(doubleTap)

        stickyHeaderHeightConstraint = stickyHeaderView.heightAnchor.constraint(equalToConstant: Self.stickyHeaderHeight)
        NSLayoutConstraint.activate([
            listContainer.topAnchor.constraint(equalTo: contentArea.topAnchor),
            listContainer.leadingAnchor.constraint(equalTo: contentArea.leadingAnchor),
            listContainer.trailingAnchor.constraint(equalTo: contentArea.trailingAnchor),
            listContainer.bottomAnchor.constraint(equalTo: contentArea.bottomAnchor),

            stickyHeaderView.topAnchor.constraint(equalTo: listContainer.topAnchor),
            stickyHeaderView.leadingAnchor.constraint(equalTo: listContainer.leadingAnchor),
            stickyHeaderView.trailingAnchor.constraint(equalTo: listContainer.trailingAnchor),
            stickyHeaderHeightConstraint,

            listCollectionView.topAnchor.constraint(equalTo: stickyHeaderView.bottomAnchor),
            listCollectionView.leadingAnchor.constraint(equalTo: listContainer.leadingAnchor),
            listCollectionView.trailingAnchor.constraint(equalTo: listContainer.trailingAnchor),
            listCollectionView.bottomAnchor.constraint(equalTo: listContainer.bottomAnchor),
        ])
    }

    private func buildGalleryMode() {
        galleryContainer.translatesAutoresizingMaskIntoConstraints = false
        galleryContainer.isHidden = true
        contentArea.addSubview(galleryContainer)

        galleryZoomBar.translatesAutoresizingMaskIntoConstraints = false
        galleryZoomBar.backgroundColor = .secondarySystemBackground
        galleryContainer.addSubview(galleryZoomBar)

        let zoomLabel = UILabel()
        zoomLabel.text = "Zoom"
        zoomLabel.font = .systemFont(ofSize: 11, weight: .medium)
        zoomLabel.textColor = .secondaryLabel
        zoomLabel.translatesAutoresizingMaskIntoConstraints = false

        galleryZoomSlider.minimumValue = 100
        galleryZoomSlider.maximumValue = 260
        galleryZoomSlider.value = Float(galleryTileWidth)
        galleryZoomSlider.translatesAutoresizingMaskIntoConstraints = false
        galleryZoomSlider.accessibilityIdentifier = "trove.view.gallery-zoom"
        galleryZoomSlider.addTarget(self, action: #selector(handleGalleryZoomChanged), for: .valueChanged)

        galleryZoomBar.addSubview(zoomLabel)
        galleryZoomBar.addSubview(galleryZoomSlider)

        let flow = UICollectionViewFlowLayout()
        flow.scrollDirection = .vertical
        flow.minimumLineSpacing = 10
        flow.minimumInteritemSpacing = 10
        flow.sectionInset = UIEdgeInsets(top: 10, left: 10, bottom: 10, right: 10)

        galleryCollectionView = UICollectionView(frame: .zero, collectionViewLayout: flow)
        galleryCollectionView.translatesAutoresizingMaskIntoConstraints = false
        galleryCollectionView.backgroundColor = .systemBackground
        galleryCollectionView.dataSource = self
        galleryCollectionView.delegate = self
        galleryCollectionView.register(GalleryTileCell.self, forCellWithReuseIdentifier: GalleryTileCell.reuseId)
        galleryCollectionView.register(
            ViewSectionHeaderView.self,
            forSupplementaryViewOfKind: UICollectionView.elementKindSectionHeader,
            withReuseIdentifier: ViewSectionHeaderView.reuseId
        )
        galleryCollectionView.accessibilityIdentifier = "trove.view.gallery-grid"
        galleryContainer.addSubview(galleryCollectionView)

        let doubleTap = UITapGestureRecognizer(target: self, action: #selector(handleGalleryDoubleTap(_:)))
        doubleTap.numberOfTapsRequired = 2
        doubleTap.delaysTouchesBegan = false
        galleryCollectionView.addGestureRecognizer(doubleTap)

        NSLayoutConstraint.activate([
            galleryContainer.topAnchor.constraint(equalTo: contentArea.topAnchor),
            galleryContainer.leadingAnchor.constraint(equalTo: contentArea.leadingAnchor),
            galleryContainer.trailingAnchor.constraint(equalTo: contentArea.trailingAnchor),
            galleryContainer.bottomAnchor.constraint(equalTo: contentArea.bottomAnchor),

            galleryZoomBar.topAnchor.constraint(equalTo: galleryContainer.topAnchor),
            galleryZoomBar.leadingAnchor.constraint(equalTo: galleryContainer.leadingAnchor),
            galleryZoomBar.trailingAnchor.constraint(equalTo: galleryContainer.trailingAnchor),
            galleryZoomBar.heightAnchor.constraint(equalToConstant: 28),

            zoomLabel.leadingAnchor.constraint(equalTo: galleryZoomBar.leadingAnchor, constant: 10),
            zoomLabel.centerYAnchor.constraint(equalTo: galleryZoomBar.centerYAnchor),

            galleryZoomSlider.leadingAnchor.constraint(equalTo: zoomLabel.trailingAnchor, constant: 8),
            galleryZoomSlider.widthAnchor.constraint(equalToConstant: 140),
            galleryZoomSlider.centerYAnchor.constraint(equalTo: galleryZoomBar.centerYAnchor),

            galleryCollectionView.topAnchor.constraint(equalTo: galleryZoomBar.bottomAnchor),
            galleryCollectionView.leadingAnchor.constraint(equalTo: galleryContainer.leadingAnchor),
            galleryCollectionView.trailingAnchor.constraint(equalTo: galleryContainer.trailingAnchor),
            galleryCollectionView.bottomAnchor.constraint(equalTo: galleryContainer.bottomAnchor),
        ])
    }

    private func buildColumnMode() {
        columnContainer.translatesAutoresizingMaskIntoConstraints = false
        columnContainer.isHidden = true
        contentArea.addSubview(columnContainer)

        breadcrumbBar.translatesAutoresizingMaskIntoConstraints = false
        breadcrumbBar.backgroundColor = .secondarySystemBackground
        breadcrumbBar.isHidden = true
        breadcrumbBar.accessibilityIdentifier = "trove.view.column-breadcrumb"
        columnContainer.addSubview(breadcrumbBar)

        columnBackButton.setImage(UIImage(systemName: "chevron.left"), for: .normal)
        columnBackButton.setTitle("Back", for: .normal)
        columnBackButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .medium)
        columnBackButton.translatesAutoresizingMaskIntoConstraints = false
        columnBackButton.accessibilityIdentifier = "trove.view.column-back"
        columnBackButton.addTarget(self, action: #selector(handleColumnBackTapped), for: .touchUpInside)

        breadcrumbLabel.font = .systemFont(ofSize: 12)
        breadcrumbLabel.textColor = .secondaryLabel
        breadcrumbLabel.lineBreakMode = .byTruncatingHead
        breadcrumbLabel.translatesAutoresizingMaskIntoConstraints = false

        breadcrumbBar.addSubview(columnBackButton)
        breadcrumbBar.addSubview(breadcrumbLabel)

        columnScrollView.translatesAutoresizingMaskIntoConstraints = false
        columnScrollView.alwaysBounceHorizontal = true
        columnScrollView.accessibilityIdentifier = "trove.view.column-scroll"
        columnContainer.addSubview(columnScrollView)

        columnStackView.axis = .horizontal
        columnStackView.spacing = 1
        columnStackView.alignment = .fill
        columnStackView.translatesAutoresizingMaskIntoConstraints = false
        columnScrollView.addSubview(columnStackView)

        columnLeafCard.backgroundColor = .secondarySystemBackground
        columnLeafCard.translatesAutoresizingMaskIntoConstraints = false
        columnLeafCard.widthAnchor.constraint(equalToConstant: 220).isActive = true
        columnLeafLabel.font = .systemFont(ofSize: 12)
        columnLeafLabel.textColor = .label
        columnLeafLabel.numberOfLines = 0
        columnLeafLabel.translatesAutoresizingMaskIntoConstraints = false
        columnLeafCard.addSubview(columnLeafLabel)
        NSLayoutConstraint.activate([
            columnLeafLabel.topAnchor.constraint(equalTo: columnLeafCard.topAnchor, constant: 12),
            columnLeafLabel.leadingAnchor.constraint(equalTo: columnLeafCard.leadingAnchor, constant: 10),
            columnLeafLabel.trailingAnchor.constraint(equalTo: columnLeafCard.trailingAnchor, constant: -10),
        ])

        NSLayoutConstraint.activate([
            columnContainer.topAnchor.constraint(equalTo: contentArea.topAnchor),
            columnContainer.leadingAnchor.constraint(equalTo: contentArea.leadingAnchor),
            columnContainer.trailingAnchor.constraint(equalTo: contentArea.trailingAnchor),
            columnContainer.bottomAnchor.constraint(equalTo: contentArea.bottomAnchor),

            breadcrumbBar.topAnchor.constraint(equalTo: columnContainer.topAnchor),
            breadcrumbBar.leadingAnchor.constraint(equalTo: columnContainer.leadingAnchor),
            breadcrumbBar.trailingAnchor.constraint(equalTo: columnContainer.trailingAnchor),
            breadcrumbBar.heightAnchor.constraint(equalToConstant: 28),

            columnBackButton.leadingAnchor.constraint(equalTo: breadcrumbBar.leadingAnchor, constant: 8),
            columnBackButton.centerYAnchor.constraint(equalTo: breadcrumbBar.centerYAnchor),

            breadcrumbLabel.leadingAnchor.constraint(equalTo: columnBackButton.trailingAnchor, constant: 8),
            breadcrumbLabel.trailingAnchor.constraint(equalTo: breadcrumbBar.trailingAnchor, constant: -8),
            breadcrumbLabel.centerYAnchor.constraint(equalTo: breadcrumbBar.centerYAnchor),

            columnScrollView.topAnchor.constraint(equalTo: breadcrumbBar.bottomAnchor),
            columnScrollView.leadingAnchor.constraint(equalTo: columnContainer.leadingAnchor),
            columnScrollView.trailingAnchor.constraint(equalTo: columnContainer.trailingAnchor),
            columnScrollView.bottomAnchor.constraint(equalTo: columnContainer.bottomAnchor),

            columnStackView.topAnchor.constraint(equalTo: columnScrollView.contentLayoutGuide.topAnchor),
            columnStackView.leadingAnchor.constraint(equalTo: columnScrollView.contentLayoutGuide.leadingAnchor),
            columnStackView.trailingAnchor.constraint(equalTo: columnScrollView.contentLayoutGuide.trailingAnchor),
            columnStackView.bottomAnchor.constraint(equalTo: columnScrollView.contentLayoutGuide.bottomAnchor),
            columnStackView.heightAnchor.constraint(equalTo: columnScrollView.frameLayoutGuide.heightAnchor),
        ])
    }

    private func installRootConstraints() {
        NSLayoutConstraint.activate([
            toolbarView.topAnchor.constraint(equalTo: view.topAnchor),
            toolbarView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            toolbarView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            toolbarView.heightAnchor.constraint(equalToConstant: Self.toolbarHeight),

            phaseBannerView.topAnchor.constraint(equalTo: toolbarView.bottomAnchor),
            phaseBannerView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            phaseBannerView.trailingAnchor.constraint(equalTo: view.trailingAnchor),

            bodyContainer.topAnchor.constraint(equalTo: phaseBannerView.bottomAnchor),
            bodyContainer.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            bodyContainer.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            bodyContainer.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    // MARK: - Snapshot Rendering

    private func applyViewSnapshot(_ snapshot: ViewSnapshot) {
        let previousSnapshot = currentSnapshot
        let previousLayout = previousSnapshot?.layout
        let windowChanged = previousSnapshot?.rows.first?.rowId != snapshot.rows.first?.rowId
            || previousSnapshot?.rows.last?.rowId != snapshot.rows.last?.rowId
            || previousSnapshot?.rows.count != snapshot.rows.count
        if snapshot.generation != lastPaginationGeneration || windowChanged {
            lastPaginationGeneration = snapshot.generation
            lastNextPageRequestKey = nil
            lastPrevPageRequestKey = nil
        }
        if case .error = snapshot.phase {
            lastNextPageRequestKey = nil
            lastPrevPageRequestKey = nil
        } else if snapshot.phase == .stale {
            lastNextPageRequestKey = nil
            lastPrevPageRequestKey = nil
        }

        currentSnapshot = snapshot
        renderedSections = Self.buildRenderedSections(from: snapshot)

        titleLabel.text = snapshot.title

        switch snapshot.layout {
        case .list: layoutSegmented.selectedSegmentIndex = 0
        case .gallery: layoutSegmented.selectedSegmentIndex = 1
        case .column: layoutSegmented.selectedSegmentIndex = 2
        }

        rerandomizeButton.isHidden = !snapshot.capabilities.canRerandomize
        editViewButton.isHidden = currentDegradation.collapsedSearchAndSecondaryTools || !snapshot.capabilities.canEditView
        updateWriteCeilingButtons()

        let previousSearchActive = wasSearchActive
        wasSearchActive = snapshot.search.isActive

        // 3A-P1-11 & B01/B08: Drive search field expansion strictly from `snapshot.search.inputExpanded`
        // so blur or split-pane clone collapses the text field to icon + query badge WITHOUT clearing query state!
        if snapshot.search.inputExpanded {
            expandSearchField(becomeFirstResponder: false)
            if searchField.markedTextRange == nil && snapshot.search.queryText != lastSubmittedSearchFromSnapshot {
                searchField.text = snapshot.search.queryText
                lastSubmittedSearchFromSnapshot = snapshot.search.queryText
            }
        } else if snapshot.search.isActive {
            collapseSearchField(clearText: false)
            searchToggleButton.isHidden = true
            searchActivePillButton.isHidden = false
            searchExitButton.isHidden = false
            let q = snapshot.search.queryText.isEmpty ? "Search" : snapshot.search.queryText
            searchActivePillButton.setTitle(" \(q) ", for: .normal)
            if searchField.markedTextRange == nil && snapshot.search.queryText != lastSubmittedSearchFromSnapshot {
                searchField.text = snapshot.search.queryText
                lastSubmittedSearchFromSnapshot = snapshot.search.queryText
            }
        } else {
            collapseSearchField(clearText: true)
            searchActivePillButton.isHidden = true
            lastSubmittedSearchFromSnapshot = ""
        }

        // Refresh notice pill.
        if let notice = snapshot.refreshNotice {
            refreshPillButton.isHidden = false
            switch notice {
            case .newItemsAvailable: refreshPillButton.setTitle(" New items ", for: .normal)
            case .definitionUpdated: refreshPillButton.setTitle(" View updated ", for: .normal)
            case .seedUpdated: refreshPillButton.setTitle(" Order updated ", for: .normal)
            case .cursorInvalidated: refreshPillButton.setTitle(" Refresh ", for: .normal)
            }
        } else {
            refreshPillButton.isHidden = true
        }

        // Propagate D06 batch-member highlights for the selected row to the pane-local Inspector.
        if let selId = snapshot.selection,
           let selectedRow = snapshot.rows.first(where: { $0.rowId == selId })
        {
            inspectorController.highlightedMemberIds = Set(selectedRow.highlightedMemberIds)
        } else {
            inspectorController.highlightedMemberIds = []
        }

        renderPhaseBanner(snapshot)

        listContainer.isHidden = snapshot.layout != .list
        galleryContainer.isHidden = snapshot.layout != .gallery
        columnContainer.isHidden = snapshot.layout != .column

        if previousLayout == .gallery && snapshot.layout != .gallery {
            withdrawThumbnailViewport()
        }

        switch snapshot.layout {
        case .list:
            let showHeader = !snapshot.listColumns.isCompact && snapshot.listColumns.showStickyHeader
            stickyHeaderView.isHidden = !showHeader
            stickyHeaderHeightConstraint.constant = showHeader ? Self.stickyHeaderHeight : 0
            let fittedAvailableWidth = contentArea.bounds.width > 1
                ? Double(contentArea.bounds.width)
                : snapshot.listColumns.availableWidth
            stickyHeaderView.configure(
                columns: snapshot.listColumns.visibleColumns,
                availableWidth: fittedAvailableWidth,
                activeSortField: snapshot.activeSortField,
                activeSortDirection: snapshot.activeSortDirection
            )
            listCollectionView.reloadData()

        case .gallery:
            galleryCollectionView.reloadData()
            syncGalleryThumbnailViewport()

        case .column:
            renderColumns(snapshot.columnNavigator)
        }

        // 3A-P1-11: Restore visual scroll anchor after exiting search or relocating a page (section-aware!).
        if let anchorRowId = snapshot.anchor?.rowId,
           !snapshot.rows.isEmpty,
           let idx = snapshot.rows.firstIndex(where: { $0.rowId == anchorRowId }),
           let indexPath = indexPathForFlatRowIndex(idx)
        {
            let anchorKey = "\(snapshot.generation)-\(anchorRowId)"
            let exitedSearch = previousSearchActive && !snapshot.search.isActive
            if exitedSearch || lastRestoredAnchorKey != anchorKey {
                lastRestoredAnchorKey = anchorKey
                if snapshot.layout == .list, isValidIndexPath(indexPath, in: listCollectionView) {
                    listCollectionView.layoutIfNeeded()
                    listCollectionView.scrollToItem(at: indexPath, at: .top, animated: false)
                } else if snapshot.layout == .gallery, isValidIndexPath(indexPath, in: galleryCollectionView) {
                    galleryCollectionView.layoutIfNeeded()
                    galleryCollectionView.scrollToItem(at: indexPath, at: .top, animated: false)
                }
            }
        }

        // 3A-P1-8: Sync context changes back to Workspace so split clones & restart preserve full context.
        syncContextToWorkspaceIfChanged(snapshot)
    }

    /// Maps Rust `ViewSnapshot.sections` and `ViewSnapshot.rows` into contiguous `RenderedViewSection`
    /// buckets for BOTH List and Gallery modes (supporting single-level date headers and 2-level similarity
    /// band + cluster headers).
    static func buildRenderedSections(from snapshot: ViewSnapshot) -> [RenderedViewSection] {
        guard !snapshot.rows.isEmpty else { return [] }
        guard !snapshot.sections.isEmpty else {
            return [
                RenderedViewSection(
                    id: "flat",
                    ancestorHeaders: [],
                    header: nil,
                    rows: snapshot.rows,
                    flatRowOffset: 0
                )
            ]
        }

        var sectionByPath: [[String]: SectionSnapshot] = [:]
        for sec in snapshot.sections {
            sectionByPath[sec.path] = sec
        }

        let anyRowHasGroupPath = snapshot.rows.contains(where: { !$0.groupPath.isEmpty })
        if !anyRowHasGroupPath {
            let level0 = snapshot.sections.filter { $0.level == 0 }
            let leaf = snapshot.sections.first(where: { $0.level > 0 }) ?? snapshot.sections.first
            let ancestors = (leaf?.level ?? 0) > 0 ? Array(level0.prefix(1)) : []
            return [
                RenderedViewSection(
                    id: leaf?.path.joined(separator: "/") ?? "section-0",
                    ancestorHeaders: ancestors,
                    header: leaf,
                    rows: snapshot.rows,
                    flatRowOffset: 0
                )
            ]
        }

        var result: [RenderedViewSection] = []
        var emittedAncestorPaths: [Int: [String]] = [:]
        var idx = 0
        while idx < snapshot.rows.count {
            let groupPath = snapshot.rows[idx].groupPath
            let startOffset = idx
            var groupRows: [ViewRow] = []
            while idx < snapshot.rows.count && snapshot.rows[idx].groupPath == groupPath {
                groupRows.append(snapshot.rows[idx])
                idx += 1
            }

            var ancestorHeaders: [SectionSnapshot] = []
            if groupPath.count > 1 {
                for prefixLen in 1..<groupPath.count {
                    let prefix = Array(groupPath.prefix(prefixLen))
                    let level = prefixLen - 1
                    if emittedAncestorPaths[level] != prefix, let ancestor = sectionByPath[prefix] {
                        ancestorHeaders.append(ancestor)
                        emittedAncestorPaths[level] = prefix
                    }
                }
            }

            let leafHeader = sectionByPath[groupPath]
                ?? snapshot.sections.first(where: { $0.path == groupPath })
                ?? (groupPath.isEmpty ? nil : SectionSnapshot(
                    sectionId: groupPath.joined(separator: "/"),
                    level: max(0, groupPath.count - 1),
                    label: groupPath.last ?? "",
                    path: groupPath,
                    continuedFromPrevious: false,
                    totalItems: UInt64(groupRows.count)
                ))

            let secId = groupPath.isEmpty ? "ungrouped-\(result.count)" : "\(groupPath.joined(separator: "/"))#\(result.count)"
            result.append(RenderedViewSection(
                id: secId,
                ancestorHeaders: ancestorHeaders,
                header: leafHeader,
                rows: groupRows,
                flatRowOffset: startOffset
            ))
        }
        return result
    }

    private func row(at indexPath: IndexPath) -> ViewRow? {
        guard renderedSections.indices.contains(indexPath.section) else { return nil }
        let sec = renderedSections[indexPath.section]
        guard sec.rows.indices.contains(indexPath.item) else { return nil }
        return sec.rows[indexPath.item]
    }

    private func flatIndex(for indexPath: IndexPath) -> Int? {
        guard renderedSections.indices.contains(indexPath.section) else { return nil }
        let sec = renderedSections[indexPath.section]
        guard sec.rows.indices.contains(indexPath.item) else { return nil }
        return sec.flatRowOffset + indexPath.item
    }

    private func indexPathForFlatRowIndex(_ flatIndex: Int) -> IndexPath? {
        for (secIdx, sec) in renderedSections.enumerated() {
            let local = flatIndex - sec.flatRowOffset
            if local >= 0 && local < sec.rows.count {
                return IndexPath(item: local, section: secIdx)
            }
        }
        return nil
    }

    private func isValidIndexPath(_ indexPath: IndexPath, in collectionView: UICollectionView) -> Bool {
        indexPath.section >= 0
            && indexPath.section < collectionView.numberOfSections
            && indexPath.item >= 0
            && indexPath.item < collectionView.numberOfItems(inSection: indexPath.section)
    }

    private func syncContextToWorkspaceIfChanged(_ snapshot: ViewSnapshot) {
        let context = ViewPaneContext(
            viewId: snapshot.viewId,
            layout: snapshot.layout,
            queryOverrideJson: nil,
            columnPath: snapshot.path,
            selection: snapshot.selection,
            anchor: snapshot.anchor,
            searchQuery: snapshot.search.isActive ? snapshot.search.queryText : nil,
            batchContext: snapshot.batchContext ?? initialContext?.batchContext
        )
        guard context != lastSyncedWorkspaceContext else { return }
        lastSyncedWorkspaceContext = context
        let currentTab = resolvedTabId
        Task { @MainActor [weak self] in
            guard let self, !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
            _ = await self.host.dispatchWorkspace(.updateViewContext(
                tabId: currentTab,
                paneId: self.paneId,
                context: context
            ))
        }
    }

    private func updateWriteCeilingButtons() {
        let isReadOnly = (currentSnapshot?.readOnlyCeiling ?? false) || (currentTargetStatus?.readOnlyCeiling ?? false)
        saveAsButton.isEnabled = !isReadOnly
        saveAsButton.alpha = isReadOnly ? 0.45 : 1.0
        rerandomizeButton.isEnabled = !isReadOnly
        rerandomizeButton.alpha = isReadOnly ? 0.45 : 1.0
    }

    private func renderPhaseBanner(_ snapshot: ViewSnapshot) {
        switch snapshot.phase {
        case .indexPreparing:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.14)
            phaseBannerLabel.text = "Building search index… results will appear once indexing completes."
        case .indexCatchingUp:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemTeal.withAlphaComponent(0.14)
            phaseBannerLabel.text = "Search index catching up with recent changes…"
        case .empty:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.secondarySystemFill
            phaseBannerLabel.text = snapshot.search.isActive
                ? "No results for \"\(snapshot.search.queryText)\"."
                : "No items in this view."
        case .permissionDenied:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.14)
            phaseBannerLabel.text = "Permission denied for this view."
        case .disconnected:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
            phaseBannerLabel.text = "Disconnected — showing cached results."
        case .stale:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.16)
            phaseBannerLabel.text = "View is stale — tap Refresh to reload."
        case let .error(err):
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.14)
            phaseBannerLabel.text = "Error: \(err.message)"
        case .idle, .loading, .ready, .closed:
            if snapshot.search.isActive && snapshot.search.readiness == .preparing {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Building search index…"
                phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"
            } else if snapshot.search.isActive && snapshot.search.readiness == .catchingUp {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemTeal.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Search index catching up…"
                phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"
            } else if let batchCtx = snapshot.batchContext, batchCtx.hasPendingSync {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Pending Sync: \(batchCtx.pendingSyncFileIds.count) newly imported file(s) awaiting sync."
                phaseBannerView.accessibilityIdentifier = "trove.view.batch-pending-sync"
            } else {
                phaseBannerView.isHidden = true
                phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"
            }
        }
    }

    /// Incrementally reconciles `DirectoryColumnView`s (A02/A07):
    /// Preserves existing column instances, selection, and `UITableView` scroll anchors in place;
    /// removes ONLY the changed column and its descendants when a parent directory selection changes!
    private func renderColumns(_ navigator: ColumnNavigatorSnapshot?) {
        guard let navigator else {
            columnStackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
            columnViews.removeAll()
            breadcrumbBar.isHidden = true
            return
        }

        let collapsed = navigator.breadcrumbCollapsedAncestors
        let showBreadcrumb = !collapsed.isEmpty || navigator.columns.count > 1
        breadcrumbBar.isHidden = !showBreadcrumb
        if !collapsed.isEmpty {
            breadcrumbLabel.text = "… / " + collapsed.joined(separator: " / ")
        } else {
            breadcrumbLabel.text = navigator.columns.map(\.title).joined(separator: " / ")
        }

        let visibleIndices = navigator.visibleColumnIndices.isEmpty
            ? Array(0..<navigator.columns.count)
            : navigator.visibleColumnIndices

        let desiredStates: [ColumnState] = visibleIndices.compactMap { colIdx in
            navigator.columns.first(where: { $0.columnIndex == colIdx })
        }

        // Detach trailing leaf card temporarily while reconciling directory columns so it stays at the end.
        if columnLeafCard.superview != nil {
            columnStackView.removeArrangedSubview(columnLeafCard)
            columnLeafCard.removeFromSuperview()
        }

        // Find longest unchanged prefix of columns matching `(columnIndex, path, title)`.
        var prefixCount = 0
        while prefixCount < columnViews.count && prefixCount < desiredStates.count {
            let existing = columnViews[prefixCount]
            let incoming = desiredStates[prefixCount]
            if existing.directoryIdentityKey == DirectoryColumnView.identityKey(for: incoming) {
                existing.update(columnState: incoming)
                prefixCount += 1
            } else {
                break
            }
        }

        // Remove ONLY columns from the first changed level downward (descendants).
        if prefixCount < columnViews.count {
            let obsolete = columnViews[prefixCount...]
            for colView in obsolete {
                columnStackView.removeArrangedSubview(colView)
                colView.removeFromSuperview()
            }
            columnViews.removeSubrange(prefixCount...)
        }

        // Append newly opened columns starting at `prefixCount`.
        for idx in prefixCount..<desiredStates.count {
            let colState = desiredStates[idx]
            let colView = DirectoryColumnView(columnState: colState)
            colView.onSelectRow = { [weak self] colIndex, row in
                guard let self else { return }
                self.selectRowForInspector(row)
                Task { @MainActor in
                    _ = await self.host.dispatchView(
                        sessionId: self.sessionId,
                        .columnSelectEntry(columnIndex: colIndex, rowId: row.rowId)
                    )
                }
            }
            colView.onOpenRow = { [weak self] row in
                guard let self else { return }
                Task { @MainActor in
                    _ = await self.host.dispatchView(
                        sessionId: self.sessionId,
                        .openMedia(rowId: row.rowId, memberIndex: nil)
                    )
                }
            }
            colView.onRequestMore = { [weak self] colIndex in
                guard let self else { return }
                Task { @MainActor in
                    _ = await self.host.dispatchView(
                        sessionId: self.sessionId,
                        .columnRequestPage(columnIndex: colIndex)
                    )
                }
            }
            columnViews.append(colView)
            columnStackView.addArrangedSubview(colView)
        }

        if let leaf = navigator.inspectorFile {
            columnLeafLabel.text = "\(leaf.title)\n\(leaf.subtitle ?? "")"
            columnStackView.addArrangedSubview(columnLeafCard)
        }
    }

    private func applyConnectionSnapshot(_ snapshot: ConnectionSnapshot) {
        currentConnection = snapshot
        refreshConnectionAndTargetBadge()
    }

    private func refreshConnectionAndTargetBadge() {
        let targetText = currentTargetStatus?.targetSummaryText
        let syncText = currentConnection?.badgeText ?? "Connected"
        let displayText: String
        if let targetText, !targetText.isEmpty {
            displayText = (syncText == "Connected" && (currentConnection?.pendingSyncCount ?? 0) == 0)
                ? " \(targetText) "
                : " \(targetText) • \(syncText) "
        } else {
            displayText = " \(syncText) "
        }
        connectionBadgeLabel.text = displayText

        if currentTargetStatus?.readOnlyCeiling == true {
            connectionBadgeLabel.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.18)
            connectionBadgeLabel.textColor = .systemOrange
            return
        }
        guard let snapshot = currentConnection else {
            connectionBadgeLabel.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.14)
            connectionBadgeLabel.textColor = .systemGreen
            return
        }
        switch snapshot.phase {
        case .unauthorized:
            connectionBadgeLabel.backgroundColor = UIColor.systemRed.withAlphaComponent(0.16)
            connectionBadgeLabel.textColor = .systemRed
        case .offline, .daemonUnavailable:
            connectionBadgeLabel.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.16)
            connectionBadgeLabel.textColor = .systemOrange
        case .connecting, .reconnecting:
            connectionBadgeLabel.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.18)
            connectionBadgeLabel.textColor = .systemOrange
        case .connected:
            if snapshot.pendingSyncCount > 0 {
                connectionBadgeLabel.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.16)
                connectionBadgeLabel.textColor = .systemOrange
            } else {
                connectionBadgeLabel.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.14)
                connectionBadgeLabel.textColor = .systemGreen
            }
        }
    }

    private func updateInspectorVisibility() {
        let shouldShow = !isInspectorManuallyHidden && view.bounds.width >= 660 && !currentDegradation.collapsedSearchAndSecondaryTools
        inspectorContainer.isHidden = !shouldShow
        inspectorWidthConstraint.constant = shouldShow ? 260 : 0
    }

    // MARK: - Thumbnail Viewport Sync (Gallery)

    private func firstVisibleGalleryRowId() -> String? {
        guard !renderedSections.isEmpty else { return nil }
        let sorted = galleryCollectionView.indexPathsForVisibleItems.sorted()
        guard let first = sorted.first, let row = row(at: first) else { return nil }
        return row.rowId
    }

    private func syncGalleryThumbnailViewport() {
        guard let snapshot = currentSnapshot, snapshot.layout == .gallery else { return }
        let rows = snapshot.rows
        guard !rows.isEmpty else {
            withdrawThumbnailViewport()
            return
        }

        let visibleIndices = galleryCollectionView.indexPathsForVisibleItems
            .compactMap { flatIndex(for: $0) }
            .sorted()
        let visibleRange: [Int]
        if visibleIndices.isEmpty {
            visibleRange = Array(0..<min(rows.count, 12))
        } else {
            visibleRange = visibleIndices
        }

        let visibleRequests = visibleRange.compactMap { idx -> ThumbnailRequest? in
            guard rows.indices.contains(idx) else { return nil }
            return Self.thumbnailRequest(for: rows[idx], tileWidth: galleryTileWidth)
        }

        let maxVisible = visibleRange.last ?? 0
        let prefetchEnd = min(rows.count, maxVisible + 13)
        let prefetchRange = (maxVisible + 1)..<prefetchEnd
        let prefetchRequests = prefetchRange.compactMap { idx -> ThumbnailRequest? in
            guard rows.indices.contains(idx) else { return nil }
            return Self.thumbnailRequest(for: rows[idx], tileWidth: galleryTileWidth)
        }

        thumbnailViewportGeneration += 1
        let paneId = self.paneId
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.host.updateGalleryThumbnailViewport(
                paneId: paneId,
                visible: visibleRequests,
                prefetch: prefetchRequests
            )
        }
    }

    private func withdrawThumbnailViewport() {
        thumbnailViewportGeneration += 1
        let paneId = self.paneId
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.host.clearGalleryThumbnailViewport(paneId: paneId)
        }
    }

    private func applyDecodedThumbnail(key: ThumbnailKey, image: UIImage?) {
        guard currentSnapshot?.layout == .gallery else { return }
        for cell in galleryCollectionView.visibleCells {
            if let tile = cell as? GalleryTileCell, tile.currentThumbnailKey == key {
                tile.applyThumbnailImage(image)
            }
        }
    }

    private static func thumbnailRequest(for row: ViewRow, tileWidth: CGFloat) -> ThumbnailRequest? {
        guard let media = row.mediaRef else { return nil }
        let deriv: ThumbnailDerivationKind
        switch media.mediaKind {
        case .video: deriv = .videoPoster
        case .comic: deriv = .comicCover
        default: deriv = .imagePreview
        }
        let tier: ThumbnailPixelTier
        if tileWidth < 130 { tier = .small }
        else if tileWidth < 210 { tier = .medium }
        else { tier = .large }
        return ThumbnailRequest(
            key: ThumbnailKey(fileHash: media.expectedHash, derivationKind: deriv, pixelTier: tier),
            fileId: media.fileId,
            expectedSize: media.expectedSize
        )
    }

    // MARK: - Selection & Search Helpers

    private func selectRowForInspector(_ row: ViewRow) {
        let selection = PaneInspectorSelection(
            rowId: row.rowId,
            itemId: row.itemId,
            workId: row.workId,
            fileId: row.binding?.fileId ?? row.mediaRef?.fileId
        )
        let target = InspectorTarget(
            rowId: row.rowId,
            itemId: row.itemId,
            workId: row.workId,
            artifactId: row.binding?.artifactId,
            bindingId: row.binding?.bindingId,
            fileId: row.binding?.fileId ?? row.mediaRef?.fileId,
            expectedHash: row.binding?.expectedHash ?? row.mediaRef?.expectedHash,
            expectedSize: row.binding?.expectedSize ?? row.mediaRef?.expectedSize
        )
        inspectorController.highlightedMemberIds = Set(row.highlightedMemberIds)
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .select(rowId: row.rowId))
            _ = await host.dispatchWorkspace(.singleClickRow(tabId: currentTab, paneId: paneId, selection: selection))
            _ = await host.dispatchInspector(paneId: paneId, .select(target: target))
        }
    }

    private func expandSearchField(becomeFirstResponder: Bool) {
        searchToggleButton.isHidden = true
        searchActivePillButton.isHidden = true
        searchField.isHidden = false
        searchExitButton.isHidden = false
        if becomeFirstResponder {
            searchField.becomeFirstResponder()
        }
    }

    private func collapseSearchField(clearText: Bool = true) {
        searchField.isHidden = true
        searchExitButton.isHidden = true
        searchToggleButton.isHidden = false
        if searchField.isFirstResponder {
            searchField.resignFirstResponder()
        }
        if clearText {
            searchField.text = ""
        }
    }

    private func switchLayout(_ layout: ViewLayout) {
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .setLayout(layout: layout))
        }
    }

    // MARK: - Target-Action Handlers

    @objc private func handleLayoutSegmentedChanged() {
        switch layoutSegmented.selectedSegmentIndex {
        case 0: switchLayout(.list)
        case 1: switchLayout(.gallery)
        case 2: switchLayout(.column)
        default: break
        }
    }

    @objc private func handleSearchToggleTapped() {
        focusSearchBar()
    }

    @objc private func handleSearchEditingChanged() {
        handleSearchTextEdited(immediateDebounceForTesting: false)
    }

    @objc private func handleSearchExitTapped() {
        exitSearch()
    }

    @objc private func handleRerandomizeTapped() {
        Task { @MainActor in
            _ = await triggerRerandomize()
        }
    }

    @objc private func handleEditViewTapped() {
        host.onOpenViewEditor?(currentSnapshot?.viewId ?? viewId)
    }

    @objc private func handleSaveAsTapped() {
        Task { @MainActor in
            _ = await triggerSaveAs()
        }
    }

    @objc private func handleConnectionBadgeTapped() {
        host.onOpenTargetConfiguration?()
    }

    @objc private func handleRefreshPillTapped() {
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .applyRefresh)
        }
    }

    @objc private func handleInspectorToggleTapped() {
        isInspectorManuallyHidden.toggle()
        updateInspectorVisibility()
    }

    @objc private func handleGalleryZoomChanged() {
        setGalleryTileWidth(CGFloat(galleryZoomSlider.value))
    }

    @objc private func handleColumnBackTapped() {
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .columnBack)
        }
    }

    @objc private func handleListDoubleTap(_ gesture: UITapGestureRecognizer) {
        let pt = gesture.location(in: listCollectionView)
        guard let indexPath = listCollectionView.indexPathForItem(at: pt),
              let row = row(at: indexPath)
        else { return }
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .openMedia(rowId: row.rowId, memberIndex: nil))
        }
    }

    @objc private func handleGalleryDoubleTap(_ gesture: UITapGestureRecognizer) {
        let pt = gesture.location(in: galleryCollectionView)
        guard let indexPath = galleryCollectionView.indexPathForItem(at: pt),
              let row = row(at: indexPath)
        else { return }
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .openMedia(rowId: row.rowId, memberIndex: nil))
        }
    }
}

// MARK: - UITextFieldDelegate (IME-Safe Search)

extension ViewPaneViewController: UITextFieldDelegate {
    func textFieldShouldReturn(_ textField: UITextField) -> Bool {
        guard textField.markedTextRange == nil else { return false }
        searchDebounceTask?.cancel()
        let text = textField.text ?? ""
        dispatchedSearchTexts.append(text)
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .updateSearchText(text: text))
            _ = await host.dispatchView(sessionId: sessionId, .submitSearch)
        }
        return true
    }

    func textFieldDidEndEditing(_ textField: UITextField) {
        // 3A-P1-11: Blur ALWAYS collapses the search input WITHOUT clearing active query text!
        dispatchViewIntent(.collapseSearchInput)
    }
}

// MARK: - UICollectionViewDataSource & DelegateFlowLayout (List + Gallery)

extension ViewPaneViewController: UICollectionViewDataSource, UICollectionViewDelegateFlowLayout {
    func numberOfSections(in collectionView: UICollectionView) -> Int {
        renderedSections.count
    }

    func collectionView(_ collectionView: UICollectionView, numberOfItemsInSection section: Int) -> Int {
        guard renderedSections.indices.contains(section) else { return 0 }
        return renderedSections[section].rows.count
    }

    func collectionView(_ collectionView: UICollectionView, cellForItemAt indexPath: IndexPath) -> UICollectionViewCell {
        guard let snapshot = currentSnapshot, let row = row(at: indexPath) else {
            return UICollectionViewCell()
        }
        let isSelected = snapshot.selection == row.rowId

        if collectionView === listCollectionView {
            let cell = collectionView.dequeueReusableCell(
                withReuseIdentifier: CompactListRowCell.reuseId,
                for: indexPath
            ) as! CompactListRowCell
            let fittedAvailableWidth = contentArea.bounds.width > 1
                ? Double(contentArea.bounds.width)
                : snapshot.listColumns.availableWidth
            cell.configure(
                row: row,
                columnsLayout: snapshot.listColumns,
                availableWidth: fittedAvailableWidth,
                selected: isSelected
            )
            return cell
        } else {
            let cell = collectionView.dequeueReusableCell(
                withReuseIdentifier: GalleryTileCell.reuseId,
                for: indexPath
            ) as! GalleryTileCell
            let thumbKey = Self.thumbnailRequest(for: row, tileWidth: galleryTileWidth)?.key
            let decoded = thumbKey.flatMap { host.decodedThumbnail(for: $0) }
            cell.configure(row: row, selected: isSelected, thumbnailKey: thumbKey, thumbnailImage: decoded)
            return cell
        }
    }

    func collectionView(
        _ collectionView: UICollectionView,
        viewForSupplementaryElementOfKind kind: String,
        at indexPath: IndexPath
    ) -> UICollectionReusableView {
        guard kind == UICollectionView.elementKindSectionHeader,
              renderedSections.indices.contains(indexPath.section)
        else {
            return UICollectionReusableView()
        }
        let header = collectionView.dequeueReusableSupplementaryView(
            ofKind: kind,
            withReuseIdentifier: ViewSectionHeaderView.reuseId,
            for: indexPath
        ) as! ViewSectionHeaderView
        header.configure(section: renderedSections[indexPath.section])
        return header
    }

    func collectionView(
        _ collectionView: UICollectionView,
        layout collectionViewLayout: UICollectionViewLayout,
        referenceSizeForHeaderInSection section: Int
    ) -> CGSize {
        guard renderedSections.indices.contains(section) else { return .zero }
        let sec = renderedSections[section]
        guard sec.hasVisibleHeader else { return .zero }
        let height: CGFloat = (!sec.ancestorHeaders.isEmpty && sec.header != nil) ? 48.0 : 28.0
        return CGSize(width: max(1, collectionView.bounds.width), height: height)
    }

    func collectionView(_ collectionView: UICollectionView, didSelectItemAt indexPath: IndexPath) {
        guard let row = row(at: indexPath) else { return }
        selectRowForInspector(row)
    }

    func collectionView(
        _ collectionView: UICollectionView,
        layout collectionViewLayout: UICollectionViewLayout,
        sizeForItemAt indexPath: IndexPath
    ) -> CGSize {
        if collectionView === listCollectionView {
            return CGSize(width: max(1, collectionView.bounds.width), height: Self.compactListRowHeight)
        }
        // Fixed aspect-ratio placeholder geometry so gallery tiles never jump during thumbnail load.
        let tileW = galleryTileWidth
        let tileH = (tileW * 0.78).rounded() + 34
        return CGSize(width: tileW, height: tileH)
    }

    func scrollViewDidScroll(_ scrollView: UIScrollView) {
        guard let snapshot = currentSnapshot else { return }
        if scrollView === galleryCollectionView && snapshot.layout == .gallery {
            syncGalleryThumbnailViewport()
            triggerDirectionalPaginationIfNeeded(for: galleryCollectionView, snapshot: snapshot)
        }
        if scrollView === listCollectionView && snapshot.layout == .list {
            let visible = listCollectionView.indexPathsForVisibleItems.sorted()
            let ids = visible.compactMap { row(at: $0)?.rowId }
            if let first = ids.first {
                dispatchViewIntent(.setVisible(firstVisibleRowId: first, visibleRowIds: ids))
            }
            triggerDirectionalPaginationIfNeeded(for: listCollectionView, snapshot: snapshot)
        }
    }

    /// 3A-P1-1 & A03/A07/G01: Trigger directional next/previous page fetches when scrolling near boundaries.
    /// Uses `(generation, direction, firstRowId, lastRowId)` boundary cursors — NEVER `rows.count` —
    /// so the 3-page sliding window (e.g. steady 192 rows on page 4 -> 5 -> 6+) keeps paginating cleanly!
    private func triggerDirectionalPaginationIfNeeded(
        for collectionView: UICollectionView,
        snapshot: ViewSnapshot
    ) {
        guard snapshot.phase != .loading, !snapshot.rows.isEmpty else { return }
        let firstId = snapshot.rows.first?.rowId ?? ""
        let lastId = snapshot.rows.last?.rowId ?? ""
        let nextKey = "\(snapshot.generation)|next|\(firstId)|\(lastId)"
        let prevKey = "\(snapshot.generation)|prev|\(firstId)|\(lastId)"

        let visibleFlatIndices = collectionView.indexPathsForVisibleItems.compactMap { flatIndex(for: $0) }
        let maxVisible = visibleFlatIndices.max() ?? 0
        let minVisible = visibleFlatIndices.min() ?? 0
        let nearBottom = (collectionView.contentSize.height > 0 &&
            collectionView.contentOffset.y + collectionView.bounds.height >= collectionView.contentSize.height - 160)
            || maxVisible >= max(0, snapshot.rows.count - 3)
        let nearTop = collectionView.contentOffset.y <= 80 || minVisible <= 2

        if snapshot.hasNext && nearBottom && lastNextPageRequestKey != nextKey {
            lastNextPageRequestKey = nextKey
            dispatchViewIntent(.requestPage(direction: .next))
        } else if snapshot.hasPrevious && nearTop && lastPrevPageRequestKey != prevKey {
            lastPrevPageRequestKey = prevKey
            dispatchViewIntent(.requestPage(direction: .prev))
        }
    }
}

// MARK: - Fitted Column Width Calculation (3A-P1-13: Fits 494pt..640pt Without Horizontal Overflow)

enum ListColumnWidthFitter {
    static func fittedWidths(for columns: [ListColumnSpec], availableWidth: Double) -> [Double] {
        guard !columns.isEmpty else { return [] }
        let preferred = columns.map { max($0.minWidth, $0.width) }
        guard availableWidth > 1 else { return preferred }
        let totalPreferred = preferred.reduce(0, +)
        guard totalPreferred > availableWidth else { return preferred }
        let totalMin = columns.map(\.minWidth).reduce(0, +)
        if availableWidth <= totalMin {
            return columns.map(\.minWidth)
        }
        let excessAvailable = availableWidth - totalMin
        let totalShrinkable = max(1e-6, totalPreferred - totalMin)
        return zip(columns, preferred).map { col, pref in
            let share = (pref - col.minWidth) / totalShrinkable
            return col.minWidth + excessAvailable * share
        }
    }

    static func isTitleFieldKey(_ key: String) -> Bool {
        key == "work.title" || key == "file.title" || key == "dir.name"
            || key == "item.title" || key == "search.title" || key == "title"
    }

    static func ratingValue(in row: ViewRow) -> RowFieldValue? {
        row.fieldValue(for: "work.rating100")
            ?? row.fieldValue(for: "dir.rating100")
            ?? row.fieldValue(for: "search.rating100")
            ?? row.fieldValue(for: "rating")
    }
}

// MARK: - Sticky Wide List Header (Sort / Drag-Resize / Drag-Reorder — Drag Never Triggers Sort!)

@MainActor
final class StickyListHeaderView: UIView, UIGestureRecognizerDelegate {
    var onSortColumn: ((String) -> Void)?
    var onResizeColumn: ((String, Double) -> Void)?
    var onReorderColumn: ((Int, Int) -> Void)?

    private(set) var columns: [ListColumnSpec] = []
    private(set) var renderedColumnWidths: [Double] = []
    private(set) var activeSortField: String?
    private(set) var activeSortDirection: OrderDirection?
    private var columnViews: [HeaderColumnView] = []
    private var isDraggingAnyHeader = false

    private let stackView = UIStackView()
    private let hairline = UIView()

    override init(frame: CGRect) {
        super.init(frame: frame)
        backgroundColor = .secondarySystemBackground
        accessibilityIdentifier = "trove.view.list.sticky-header"

        stackView.axis = .horizontal
        stackView.alignment = .fill
        stackView.distribution = .fill
        stackView.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stackView)

        hairline.backgroundColor = .separator
        hairline.translatesAutoresizingMaskIntoConstraints = false
        addSubview(hairline)

        NSLayoutConstraint.activate([
            stackView.topAnchor.constraint(equalTo: topAnchor),
            stackView.leadingAnchor.constraint(equalTo: leadingAnchor),
            stackView.trailingAnchor.constraint(lessThanOrEqualTo: trailingAnchor),
            stackView.bottomAnchor.constraint(equalTo: hairline.topAnchor),

            hairline.leadingAnchor.constraint(equalTo: leadingAnchor),
            hairline.trailingAnchor.constraint(equalTo: trailingAnchor),
            hairline.bottomAnchor.constraint(equalTo: bottomAnchor),
            hairline.heightAnchor.constraint(equalToConstant: 1.0 / max(1.0, UIScreen.main.scale)),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        columns: [ListColumnSpec],
        availableWidth: Double = 0,
        activeSortField: String? = nil,
        activeSortDirection: OrderDirection? = nil
    ) {
        self.columns = columns
        self.activeSortField = activeSortField
        self.activeSortDirection = activeSortDirection
        let widths = ListColumnWidthFitter.fittedWidths(for: columns, availableWidth: availableWidth)
        self.renderedColumnWidths = widths

        stackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
        columnViews.removeAll()

        for (index, col) in columns.enumerated() {
            let sortDir: OrderDirection? = (activeSortField == col.fieldKey) ? activeSortDirection : nil
            let item = HeaderColumnView(
                index: index,
                spec: col,
                fittedWidth: widths[index],
                sortDirection: sortDir
            )
            item.onTapSort = { [weak self] fieldKey in
                guard let self, !self.isDraggingAnyHeader else { return }
                self.onSortColumn?(fieldKey)
            }
            item.onDragStateChanged = { [weak self] dragging in
                self?.isDraggingAnyHeader = dragging
            }
            item.onResizeCommitted = { [weak self] fieldKey, width in
                self?.onResizeColumn?(fieldKey, width)
            }
            item.onReorderCommitted = { [weak self] fromIndex, deltaX in
                guard let self else { return }
                let target = self.computeReorderTargetIndex(from: fromIndex, deltaX: deltaX)
                if target != fromIndex {
                    self.onReorderColumn?(fromIndex, target)
                }
            }
            columnViews.append(item)
            stackView.addArrangedSubview(item)
        }
    }

    /// Programmatic helpers for gesture simulation & unit testing.
    func simulateTapColumn(at index: Int) {
        guard columnViews.indices.contains(index) else { return }
        columnViews[index].triggerTapSortIfAllowed()
    }

    func simulateDragResizeColumn(at index: Int, deltaWidth: Double) {
        guard columns.indices.contains(index) else { return }
        let spec = columns[index]
        isDraggingAnyHeader = true
        let clamped = max(spec.minWidth, spec.width + deltaWidth)
        onResizeColumn?(spec.fieldKey, clamped)
        isDraggingAnyHeader = false
    }

    func simulateDragReorderColumn(from fromIndex: Int, to toIndex: Int) {
        guard columns.indices.contains(fromIndex), columns.indices.contains(toIndex), fromIndex != toIndex else { return }
        isDraggingAnyHeader = true
        onReorderColumn?(fromIndex, toIndex)
        isDraggingAnyHeader = false
    }

    private func computeReorderTargetIndex(from fromIndex: Int, deltaX: CGFloat) -> Int {
        guard columns.indices.contains(fromIndex) else { return fromIndex }
        let step = deltaX > 40 ? 1 : (deltaX < -40 ? -1 : 0)
        return max(0, min(columns.count - 1, fromIndex + step))
    }

    private final class HeaderColumnView: UIView {
        let index: Int
        let spec: ListColumnSpec

        var onTapSort: ((String) -> Void)?
        var onDragStateChanged: ((Bool) -> Void)?
        var onResizeCommitted: ((String, Double) -> Void)?
        var onReorderCommitted: ((Int, CGFloat) -> Void)?

        private let titleLabel = UILabel()
        private let resizeHandle = UIView()
        private var suppressNextTap = false
        private var initialWidth: Double = 0

        init(index: Int, spec: ListColumnSpec, fittedWidth: Double, sortDirection: OrderDirection?) {
            self.index = index
            self.spec = spec
            super.init(frame: .zero)
            translatesAutoresizingMaskIntoConstraints = false
            accessibilityIdentifier = "trove.view.list.header.\(spec.fieldKey)"

            if let sortDirection {
                let arrow = sortDirection == .asc ? " ↑" : " ↓"
                titleLabel.text = spec.label + arrow
                titleLabel.textColor = .label
            } else {
                titleLabel.text = spec.label
                titleLabel.textColor = .secondaryLabel
            }
            titleLabel.font = .systemFont(ofSize: 11, weight: .semibold)
            titleLabel.lineBreakMode = .byTruncatingTail
            titleLabel.translatesAutoresizingMaskIntoConstraints = false
            addSubview(titleLabel)

            resizeHandle.backgroundColor = .separator
            resizeHandle.translatesAutoresizingMaskIntoConstraints = false
            resizeHandle.isUserInteractionEnabled = true
            addSubview(resizeHandle)

            NSLayoutConstraint.activate([
                widthAnchor.constraint(equalToConstant: CGFloat(fittedWidth)),
                titleLabel.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 8),
                titleLabel.trailingAnchor.constraint(equalTo: resizeHandle.leadingAnchor, constant: -4),
                titleLabel.centerYAnchor.constraint(equalTo: centerYAnchor),

                resizeHandle.topAnchor.constraint(equalTo: topAnchor, constant: 4),
                resizeHandle.bottomAnchor.constraint(equalTo: bottomAnchor, constant: -4),
                resizeHandle.trailingAnchor.constraint(equalTo: trailingAnchor),
                resizeHandle.widthAnchor.constraint(equalToConstant: 8),
            ])

            let tap = UITapGestureRecognizer(target: self, action: #selector(handleTap))
            let reorderPan = UIPanGestureRecognizer(target: self, action: #selector(handleReorderPan(_:)))
            let resizePan = UIPanGestureRecognizer(target: self, action: #selector(handleResizePan(_:)))

            // Require both drag gestures to fail before tap-to-sort can ever fire.
            tap.require(toFail: reorderPan)
            tap.require(toFail: resizePan)

            addGestureRecognizer(tap)
            addGestureRecognizer(reorderPan)
            resizeHandle.addGestureRecognizer(resizePan)
        }

        @available(*, unavailable)
        required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

        func triggerTapSortIfAllowed() {
            guard spec.sortable, !suppressNextTap else { return }
            onTapSort?(spec.fieldKey)
        }

        @objc private func handleTap() {
            triggerTapSortIfAllowed()
        }

        @objc private func handleResizePan(_ gesture: UIPanGestureRecognizer) {
            switch gesture.state {
            case .began:
                suppressNextTap = true
                initialWidth = spec.width
                onDragStateChanged?(true)
            case .ended, .cancelled:
                let dx = Double(gesture.translation(in: self).x)
                let newWidth = max(spec.minWidth, initialWidth + dx)
                onResizeCommitted?(spec.fieldKey, newWidth)
                onDragStateChanged?(false)
                DispatchQueue.main.async { [weak self] in self?.suppressNextTap = false }
            default:
                break
            }
        }

        @objc private func handleReorderPan(_ gesture: UIPanGestureRecognizer) {
            switch gesture.state {
            case .began:
                suppressNextTap = true
                onDragStateChanged?(true)
            case .ended, .cancelled:
                let dx = gesture.translation(in: self).x
                onReorderCommitted?(index, dx)
                onDragStateChanged?(false)
                DispatchQueue.main.async { [weak self] in self?.suppressNextTap = false }
            default:
                break
            }
        }
    }
}

// MARK: - Section Header View (Daily Date Headers + 2-Level Similarity Band / Cluster Headers A03/A07/G01)

final class ViewSectionHeaderView: UICollectionReusableView {
    static let reuseId = "ViewSectionHeaderView"

    let ancestorLabel = UILabel()
    let titleLabel = UILabel()
    let countLabel = UILabel()
    private let outerStack = UIStackView()
    private let ancestorContainer = UIView()
    private let primaryRow = UIStackView()
    private let hairline = UIView()

    override init(frame: CGRect) {
        super.init(frame: frame)
        backgroundColor = .secondarySystemBackground

        outerStack.axis = .vertical
        outerStack.spacing = 0
        outerStack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(outerStack)

        ancestorContainer.backgroundColor = UIColor.tintColor.withAlphaComponent(0.10)
        ancestorLabel.font = .systemFont(ofSize: 11, weight: .bold)
        ancestorLabel.textColor = .tintColor
        ancestorLabel.translatesAutoresizingMaskIntoConstraints = false
        ancestorContainer.addSubview(ancestorLabel)
        NSLayoutConstraint.activate([
            ancestorLabel.leadingAnchor.constraint(equalTo: ancestorContainer.leadingAnchor, constant: 10),
            ancestorLabel.trailingAnchor.constraint(equalTo: ancestorContainer.trailingAnchor, constant: -10),
            ancestorLabel.topAnchor.constraint(equalTo: ancestorContainer.topAnchor, constant: 3),
            ancestorLabel.bottomAnchor.constraint(equalTo: ancestorContainer.bottomAnchor, constant: -3),
        ])

        titleLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        titleLabel.textColor = .label
        titleLabel.lineBreakMode = .byTruncatingTail

        countLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .regular)
        countLabel.textColor = .secondaryLabel
        countLabel.setContentCompressionResistancePriority(.required, for: .horizontal)

        primaryRow.axis = .horizontal
        primaryRow.alignment = .center
        primaryRow.spacing = 6
        primaryRow.layoutMargins = UIEdgeInsets(top: 4, left: 10, bottom: 4, right: 10)
        primaryRow.isLayoutMarginsRelativeArrangement = true
        primaryRow.addArrangedSubview(titleLabel)
        primaryRow.addArrangedSubview(UIView())
        primaryRow.addArrangedSubview(countLabel)

        outerStack.addArrangedSubview(ancestorContainer)
        outerStack.addArrangedSubview(primaryRow)

        hairline.backgroundColor = .separator.withAlphaComponent(0.5)
        hairline.translatesAutoresizingMaskIntoConstraints = false
        addSubview(hairline)

        NSLayoutConstraint.activate([
            outerStack.topAnchor.constraint(equalTo: topAnchor),
            outerStack.leadingAnchor.constraint(equalTo: leadingAnchor),
            outerStack.trailingAnchor.constraint(equalTo: trailingAnchor),
            outerStack.bottomAnchor.constraint(equalTo: hairline.topAnchor),

            hairline.leadingAnchor.constraint(equalTo: leadingAnchor),
            hairline.trailingAnchor.constraint(equalTo: trailingAnchor),
            hairline.bottomAnchor.constraint(equalTo: bottomAnchor),
            hairline.heightAnchor.constraint(equalToConstant: 0.5),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(section: RenderedViewSection) {
        if let firstAncestor = section.ancestorHeaders.first {
            ancestorContainer.isHidden = false
            let joined = section.ancestorHeaders.map(\.label).joined(separator: " / ")
            ancestorLabel.text = joined
            ancestorLabel.accessibilityIdentifier = "trove.view.section-ancestor.\(firstAncestor.path.joined(separator: "."))"
        } else {
            ancestorContainer.isHidden = true
            ancestorLabel.text = nil
        }

        if let header = section.header {
            primaryRow.isHidden = false
            let contSuffix = header.continuedFromPrevious ? " (continued)" : ""
            titleLabel.text = header.label + contSuffix
            countLabel.text = header.totalItems > 0 ? "\(header.totalItems)" : "\(section.rows.count)"
            accessibilityIdentifier = "trove.view.section-header.\(header.path.joined(separator: "."))"
            accessibilityLabel = [ancestorLabel.text, titleLabel.text].compactMap { $0 }.joined(separator: " — ")
        } else {
            primaryRow.isHidden = true
            titleLabel.text = nil
            countLabel.text = nil
            accessibilityIdentifier = "trove.view.section-header.\(section.id)"
        }
    }
}

// MARK: - Compact List Row Cell (<= 34pt Height, Wide Columns vs Narrow Single-Row Auto-Collapse)

private final class CompactListRowCell: UICollectionViewCell {
    static let reuseId = "CompactListRowCell"

    private let stackView = UIStackView()
    private let separator = UIView()

    override init(frame: CGRect) {
        super.init(frame: frame)
        stackView.axis = .horizontal
        stackView.alignment = .center
        stackView.spacing = 0
        stackView.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(stackView)

        separator.backgroundColor = .separator.withAlphaComponent(0.45)
        separator.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(separator)

        NSLayoutConstraint.activate([
            stackView.topAnchor.constraint(equalTo: contentView.topAnchor),
            stackView.leadingAnchor.constraint(equalTo: contentView.leadingAnchor),
            stackView.trailingAnchor.constraint(lessThanOrEqualTo: contentView.trailingAnchor),
            stackView.bottomAnchor.constraint(equalTo: separator.topAnchor),

            separator.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 8),
            separator.trailingAnchor.constraint(equalTo: contentView.trailingAnchor),
            separator.bottomAnchor.constraint(equalTo: contentView.bottomAnchor),
            separator.heightAnchor.constraint(equalToConstant: 0.5),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        row: ViewRow,
        columnsLayout: ListColumnsLayoutSnapshot,
        availableWidth: Double,
        selected: Bool
    ) {
        contentView.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.14) : .clear
        stackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
        accessibilityIdentifier = "trove.view.list.row.\(row.rowId)"

        if columnsLayout.isCompact || columnsLayout.visibleColumns.isEmpty {
            // Narrow single-row compact auto-collapse: title + concise metadata summary using canonical field keys (3A-P1-13).
            let title = UILabel()
            title.text = row.title
            title.font = .systemFont(ofSize: 13, weight: .medium)
            title.textColor = .label
            title.lineBreakMode = .byTruncatingTail
            title.translatesAutoresizingMaskIntoConstraints = false

            let summary = UILabel()
            let ratingText = ListColumnWidthFitter.ratingValue(in: row)?.value.formattedShort
            let batchBadgeText = row.highlightedMemberIds.isEmpty ? nil : "+\(row.highlightedMemberIds.count) new"
            let parts = [batchBadgeText, row.subtitle, ratingText].compactMap { $0 }.filter { !$0.isEmpty && $0 != "—" }
            summary.text = parts.joined(separator: " • ")
            summary.font = .systemFont(ofSize: 11, weight: row.highlightedMemberIds.isEmpty ? .regular : .semibold)
            summary.textColor = row.highlightedMemberIds.isEmpty ? .secondaryLabel : .systemGreen
            summary.textAlignment = .right
            summary.setContentCompressionResistancePriority(.required, for: .horizontal)
            if !row.highlightedMemberIds.isEmpty {
                summary.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
            }

            let inner = UIStackView(arrangedSubviews: [title, summary])
            inner.axis = .horizontal
            inner.spacing = 8
            inner.layoutMargins = UIEdgeInsets(top: 0, left: 10, bottom: 0, right: 10)
            inner.isLayoutMarginsRelativeArrangement = true
            inner.widthAnchor.constraint(equalToConstant: max(200, bounds.width)).isActive = true
            stackView.addArrangedSubview(inner)
            return
        }

        // Wide mode: align each cell strictly with fitted sticky column widths (3A-P1-13).
        let widths = ListColumnWidthFitter.fittedWidths(
            for: columnsLayout.visibleColumns,
            availableWidth: availableWidth
        )
        for (col, colWidth) in zip(columnsLayout.visibleColumns, widths) {
            let isTitle = ListColumnWidthFitter.isTitleFieldKey(col.fieldKey)
            let label = UILabel()
            label.font = isTitle ? .systemFont(ofSize: 13, weight: .medium) : .systemFont(ofSize: 12)
            label.textColor = isTitle ? .label : .secondaryLabel
            label.lineBreakMode = .byTruncatingTail
            if isTitle {
                let batchPrefix = row.highlightedMemberIds.isEmpty ? "" : "[+\(row.highlightedMemberIds.count) new] "
                label.text = "  " + batchPrefix + row.title
                if !row.highlightedMemberIds.isEmpty {
                    label.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
                }
            } else if let fv = row.fieldValue(for: col.fieldKey) {
                label.text = "  " + fv.value.formattedShort
            } else {
                label.text = "  —"
            }
            label.widthAnchor.constraint(equalToConstant: CGFloat(colWidth)).isActive = true
            stackView.addArrangedSubview(label)
        }
    }
}

// MARK: - Gallery Cover Tile Cell (Fixed Placeholder Geometry + Real Decoded Thumbnail Surface 3A-P1-15)

final class GalleryTileCell: UICollectionViewCell {
    static let reuseId = "GalleryTileCell"

    private let placeholderView = UIView()
    let thumbnailImageView = UIImageView()
    private let badgeLabel = UILabel()
    private let batchHighlightLabel = UILabel()
    private let titleLabel = UILabel()
    private(set) var currentThumbnailKey: ThumbnailKey?

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.layer.cornerRadius = 8
        contentView.clipsToBounds = true
        contentView.backgroundColor = .secondarySystemBackground

        placeholderView.backgroundColor = .tertiarySystemFill
        placeholderView.clipsToBounds = true
        placeholderView.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(placeholderView)

        thumbnailImageView.contentMode = .scaleAspectFill
        thumbnailImageView.clipsToBounds = true
        thumbnailImageView.translatesAutoresizingMaskIntoConstraints = false
        thumbnailImageView.accessibilityIdentifier = "trove.view.gallery.tile.image"
        placeholderView.addSubview(thumbnailImageView)

        badgeLabel.font = .systemFont(ofSize: 10, weight: .semibold)
        badgeLabel.textColor = .secondaryLabel
        badgeLabel.translatesAutoresizingMaskIntoConstraints = false
        placeholderView.addSubview(badgeLabel)

        batchHighlightLabel.font = .systemFont(ofSize: 10, weight: .bold)
        batchHighlightLabel.textColor = .white
        batchHighlightLabel.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.9)
        batchHighlightLabel.layer.cornerRadius = 6
        batchHighlightLabel.clipsToBounds = true
        batchHighlightLabel.isHidden = true
        batchHighlightLabel.translatesAutoresizingMaskIntoConstraints = false
        placeholderView.addSubview(batchHighlightLabel)

        titleLabel.font = .systemFont(ofSize: 12, weight: .medium)
        titleLabel.textColor = .label
        titleLabel.lineBreakMode = .byTruncatingTail
        titleLabel.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(titleLabel)

        NSLayoutConstraint.activate([
            placeholderView.topAnchor.constraint(equalTo: contentView.topAnchor),
            placeholderView.leadingAnchor.constraint(equalTo: contentView.leadingAnchor),
            placeholderView.trailingAnchor.constraint(equalTo: contentView.trailingAnchor),
            placeholderView.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -32),

            thumbnailImageView.topAnchor.constraint(equalTo: placeholderView.topAnchor),
            thumbnailImageView.leadingAnchor.constraint(equalTo: placeholderView.leadingAnchor),
            thumbnailImageView.trailingAnchor.constraint(equalTo: placeholderView.trailingAnchor),
            thumbnailImageView.bottomAnchor.constraint(equalTo: placeholderView.bottomAnchor),

            badgeLabel.centerXAnchor.constraint(equalTo: placeholderView.centerXAnchor),
            badgeLabel.centerYAnchor.constraint(equalTo: placeholderView.centerYAnchor),

            batchHighlightLabel.topAnchor.constraint(equalTo: placeholderView.topAnchor, constant: 6),
            batchHighlightLabel.trailingAnchor.constraint(equalTo: placeholderView.trailingAnchor, constant: -6),

            titleLabel.topAnchor.constraint(equalTo: placeholderView.bottomAnchor, constant: 6),
            titleLabel.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 6),
            titleLabel.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -6),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func prepareForReuse() {
        super.prepareForReuse()
        currentThumbnailKey = nil
        thumbnailImageView.image = nil
        badgeLabel.isHidden = false
        batchHighlightLabel.isHidden = true
    }

    func configure(
        row: ViewRow,
        selected: Bool,
        thumbnailKey: ThumbnailKey? = nil,
        thumbnailImage: UIImage? = nil
    ) {
        currentThumbnailKey = thumbnailKey
        titleLabel.text = row.title
        badgeLabel.text = row.mediaRef?.mediaKind.rawValue.uppercased() ?? "ITEM"
        applyThumbnailImage(thumbnailImage)
        if !row.highlightedMemberIds.isEmpty {
            batchHighlightLabel.isHidden = false
            batchHighlightLabel.text = " +\(row.highlightedMemberIds.count) new "
            batchHighlightLabel.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
            contentView.layer.borderWidth = 2
            contentView.layer.borderColor = (selected ? UIColor.tintColor : UIColor.systemGreen).cgColor
        } else {
            batchHighlightLabel.isHidden = true
            contentView.layer.borderWidth = selected ? 2 : 0
            contentView.layer.borderColor = selected ? UIColor.tintColor.cgColor : nil
        }
        accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId)"
    }

    func applyThumbnailImage(_ image: UIImage?) {
        thumbnailImageView.image = image
        badgeLabel.isHidden = (image != nil)
    }
}

// MARK: - Single Directory Column View (Incremental Column Layout A02/A07)

@MainActor
private final class DirectoryColumnView: UIView, UITableViewDataSource, UITableViewDelegate {
    private(set) var columnState: ColumnState
    var directoryIdentityKey: String { Self.identityKey(for: columnState) }
    var columnTableView: UITableView { tableView }

    var onSelectRow: ((Int, ViewRow) -> Void)?
    var onOpenRow: ((ViewRow) -> Void)?
    var onRequestMore: ((Int) -> Void)?

    private let headerLabel = UILabel()
    private let tableView = UITableView(frame: .zero, style: .plain)

    static func identityKey(for state: ColumnState) -> String {
        "\(state.columnIndex)|\(state.path.joined(separator: "/"))|\(state.title)"
    }

    init(columnState: ColumnState) {
        self.columnState = columnState
        super.init(frame: .zero)
        translatesAutoresizingMaskIntoConstraints = false
        backgroundColor = .systemBackground
        accessibilityIdentifier = "trove.view.column.\(columnState.columnIndex)"

        headerLabel.text = "  \(columnState.title)"
        headerLabel.font = .systemFont(ofSize: 11, weight: .semibold)
        headerLabel.textColor = .secondaryLabel
        headerLabel.backgroundColor = .secondarySystemBackground
        headerLabel.translatesAutoresizingMaskIntoConstraints = false
        addSubview(headerLabel)

        tableView.translatesAutoresizingMaskIntoConstraints = false
        tableView.rowHeight = 32
        tableView.dataSource = self
        tableView.delegate = self
        tableView.register(UITableViewCell.self, forCellReuseIdentifier: "colCell")
        addSubview(tableView)

        let doubleTap = UITapGestureRecognizer(target: self, action: #selector(handleDoubleTap(_:)))
        doubleTap.numberOfTapsRequired = 2
        doubleTap.delaysTouchesBegan = false
        tableView.addGestureRecognizer(doubleTap)

        NSLayoutConstraint.activate([
            widthAnchor.constraint(equalToConstant: 210),

            headerLabel.topAnchor.constraint(equalTo: topAnchor),
            headerLabel.leadingAnchor.constraint(equalTo: leadingAnchor),
            headerLabel.trailingAnchor.constraint(equalTo: trailingAnchor),
            headerLabel.heightAnchor.constraint(equalToConstant: 24),

            tableView.topAnchor.constraint(equalTo: headerLabel.bottomAnchor),
            tableView.leadingAnchor.constraint(equalTo: leadingAnchor),
            tableView.trailingAnchor.constraint(equalTo: trailingAnchor),
            tableView.bottomAnchor.constraint(equalTo: bottomAnchor),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    /// Updates column state IN PLACE while preserving `tableView.contentOffset` and row selection highlights (A02/A07).
    func update(columnState incoming: ColumnState) {
        let previous = self.columnState
        self.columnState = incoming
        headerLabel.text = "  \(incoming.title)"
        accessibilityIdentifier = "trove.view.column.\(incoming.columnIndex)"

        if previous.rows == incoming.rows {
            if previous.selection != incoming.selection {
                for visibleIndexPath in tableView.indexPathsForVisibleRows ?? [] {
                    guard incoming.rows.indices.contains(visibleIndexPath.row),
                          let cell = tableView.cellForRow(at: visibleIndexPath)
                    else { continue }
                    let row = incoming.rows[visibleIndexPath.row]
                    cell.backgroundColor = (incoming.selection == row.rowId)
                        ? UIColor.tintColor.withAlphaComponent(0.14)
                        : .clear
                }
            }
            return
        }

        let preservedOffset = tableView.contentOffset
        tableView.reloadData()
        tableView.layoutIfNeeded()
        let maxOffsetY = max(0, tableView.contentSize.height - tableView.bounds.height)
        let clampedOffset = CGPoint(x: preservedOffset.x, y: min(max(0, preservedOffset.y), maxOffsetY))
        if preservedOffset.y > 0 {
            tableView.setContentOffset(clampedOffset, animated: false)
        }
    }

    func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        columnState.rows.count
    }

    func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        let cell = tableView.dequeueReusableCell(withIdentifier: "colCell", for: indexPath)
        let row = columnState.rows[indexPath.row]
        var content = cell.defaultContentConfiguration()
        content.text = row.title
        content.textProperties.font = .systemFont(ofSize: 13)
        cell.contentConfiguration = content
        cell.accessoryType = (row.binding?.isDirectory == true) ? .disclosureIndicator : .none
        cell.backgroundColor = (columnState.selection == row.rowId)
            ? UIColor.tintColor.withAlphaComponent(0.14)
            : .clear
        return cell
    }

    func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: false)
        guard columnState.rows.indices.contains(indexPath.row) else { return }
        onSelectRow?(columnState.columnIndex, columnState.rows[indexPath.row])
    }

    func tableView(_ tableView: UITableView, willDisplay cell: UITableViewCell, forRowAt indexPath: IndexPath) {
        if columnState.hasMore && indexPath.row >= max(0, columnState.rows.count - 3) {
            onRequestMore?(columnState.columnIndex)
        }
    }

    @objc private func handleDoubleTap(_ gesture: UITapGestureRecognizer) {
        let pt = gesture.location(in: tableView)
        guard let indexPath = tableView.indexPathForRow(at: pt),
              columnState.rows.indices.contains(indexPath.row)
        else { return }
        onOpenRow?(columnState.rows[indexPath.row])
    }
}
