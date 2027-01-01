import OSLog
import UIKit

/// Keep the same visible cells throughout a fixed-height page insertion or eviction.
/// Applying this only after the batch would first materialize an unrelated page.
private final class PagedListFlowLayout: UICollectionViewFlowLayout {
    var pageOffset: CGPoint?

    override func shouldInvalidateLayout(forBoundsChange newBounds: CGRect) -> Bool {
        newBounds.width != collectionView?.bounds.width || super.shouldInvalidateLayout(forBoundsChange: newBounds)
    }

    override func invalidationContext(forBoundsChange newBounds: CGRect) -> UICollectionViewLayoutInvalidationContext {
        let context = super.invalidationContext(forBoundsChange: newBounds)
        if newBounds.width != collectionView?.bounds.width {
            (context as? UICollectionViewFlowLayoutInvalidationContext)?.invalidateFlowLayoutDelegateMetrics = true
        }
        return context
    }

    override func targetContentOffset(forProposedContentOffset proposedContentOffset: CGPoint) -> CGPoint {
        pageOffset ?? super.targetContentOffset(forProposedContentOffset: proposedContentOffset)
    }
}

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

final class ViewPaneToolbar: UIView {
    var onSwitchLayout: ((ViewLayout) -> Void)?
    var onOpenGalleryZoom: ((UIButton) -> Void)?
    var collapsed = false {
        didSet { if collapsed != oldValue { invalidateRows() } }
    }

    let titleLabel = UILabel()
    let layoutSegmented = UISegmentedControl(items: ["List", "Gallery", "Column"])
    let layoutCompactButton = UIButton(type: .system)
    let galleryZoomButton = UIButton(type: .system)
    let searchToggleButton = UIButton(type: .system)
    let searchActivePillButton = UIButton(type: .system)
    let searchField = UITextField()
    let searchExitButton = UIButton(type: .system)
    let rerandomizeButton = UIButton(type: .system)
    let editViewButton = UIButton(type: .system)
    let saveAsButton = UIButton(type: .system)
    let refreshPillButton = UIButton(type: .system)
    let connectionBadgeButton = LibraryConnectionButton(frame: .zero)
    let inspectorToggleButton = UIButton(type: .system)

    private var lastSubmittedSearchFromSnapshot = ""
    private let titleTip = UIToolTipInteraction()
    private let searchCapsuleBackground = UIView()
    private let bottomHairline = UIView()
    private lazy var measuredHeight = heightAnchor.constraint(equalToConstant: Self.rowHeight)
    static let rowHeight: CGFloat = 40

    override var intrinsicContentSize: CGSize {
        CGSize(width: UIView.noIntrinsicMetric, height: measuredHeight.constant)
    }

    override init(frame: CGRect) {
        super.init(frame: frame)
        backgroundColor = .systemBackground
        measuredHeight.isActive = true

        searchCapsuleBackground.isHidden = true
        searchCapsuleBackground.isUserInteractionEnabled = false
        searchCapsuleBackground.layer.cornerCurve = .continuous
        searchCapsuleBackground.accessibilityIdentifier = "trove.view.search-capsule"
        addSubview(searchCapsuleBackground)

        bottomHairline.backgroundColor = .separator
        bottomHairline.isUserInteractionEnabled = false
        bottomHairline.accessibilityIdentifier = "trove.view.toolbar.hairline"
        addSubview(bottomHairline)

        titleLabel.font = .systemFont(ofSize: 13.5, weight: .semibold)
        titleLabel.textColor = .label
        titleLabel.accessibilityIdentifier = "trove.view.title"
        titleLabel.isUserInteractionEnabled = true
        titleLabel.addInteraction(titleTip)

        layoutSegmented.selectedSegmentIndex = 0
        layoutSegmented.addTarget(self, action: #selector(handleLayoutSegmentedChanged), for: .valueChanged)
        layoutSegmented.apportionsSegmentWidthsByContent = true
        layoutSegmented.accessibilityIdentifier = "trove.view.layout-switcher"

        let toolbarSymbol = UIImage.SymbolConfiguration(pointSize: 13.5, weight: .regular)
        layoutCompactButton.setImage(UIImage(systemName: "square.grid.2x2", withConfiguration: toolbarSymbol), for: .normal)
        layoutCompactButton.tintColor = .secondaryLabel
        layoutCompactButton.accessibilityLabel = "View Layout"
        layoutCompactButton.showsMenuAsPrimaryAction = true
        layoutCompactButton.isHidden = true
        layoutCompactButton.accessibilityIdentifier = "trove.view.layout-menu"
        layoutCompactButton.menu = UIMenu(children: [
            UIAction(title: "List", image: UIImage(systemName: "list.bullet")) { [weak self] _ in self?.onSwitchLayout?(.list) },
            UIAction(title: "Gallery", image: UIImage(systemName: "square.grid.2x2")) { [weak self] _ in self?.onSwitchLayout?(.gallery) },
            UIAction(title: "Column", image: UIImage(systemName: "rectangle.split.3x1")) { [weak self] _ in self?.onSwitchLayout?(.column) },
        ])

        galleryZoomButton.setImage(UIImage(systemName: "plus.magnifyingglass", withConfiguration: toolbarSymbol), for: .normal)
        galleryZoomButton.tintColor = .secondaryLabel
        galleryZoomButton.accessibilityLabel = "Gallery Size"
        galleryZoomButton.accessibilityIdentifier = "trove.view.gallery-zoom-button"
        galleryZoomButton.isHidden = true
        galleryZoomButton.addTarget(self, action: #selector(handleGalleryZoomButtonTapped), for: .touchUpInside)

        searchToggleButton.setImage(UIImage(systemName: "magnifyingglass", withConfiguration: toolbarSymbol), for: .normal)
        searchToggleButton.tintColor = .secondaryLabel
        searchToggleButton.accessibilityIdentifier = "trove.view.search-button"
        searchToggleButton.accessibilityLabel = "Search"

        let pillSearchSymbol = UIImage.SymbolConfiguration(pointSize: 11.5, weight: .medium)
        searchActivePillButton.setImage(UIImage(systemName: "magnifyingglass", withConfiguration: pillSearchSymbol), for: .normal)
        searchActivePillButton.tintColor = .tintColor
        searchActivePillButton.setTitleColor(.tintColor, for: .normal)
        searchActivePillButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .medium)
        searchActivePillButton.titleLabel?.lineBreakMode = .byTruncatingTail
        searchActivePillButton.backgroundColor = .clear
        searchActivePillButton.isHidden = true
        searchActivePillButton.accessibilityIdentifier = "trove.view.search-active-pill"

        searchField.placeholder = "Search…"
        searchField.borderStyle = .none
        searchField.backgroundColor = .clear
        searchField.font = .systemFont(ofSize: 12.5)
        searchField.returnKeyType = .search
        searchField.clearButtonMode = .never
        searchField.isHidden = true
        searchField.accessibilityIdentifier = "trove.view.search-input"
        let searchIconContainer = UIView(frame: CGRect(x: 0, y: 0, width: 26, height: 18))
        let searchIcon = UIImageView(image: UIImage(systemName: "magnifyingglass", withConfiguration: pillSearchSymbol))
        searchIcon.tintColor = .secondaryLabel
        searchIcon.contentMode = .scaleAspectFit
        searchIcon.frame = CGRect(x: 8, y: 2, width: 14, height: 14)
        searchIconContainer.addSubview(searchIcon)
        searchField.leftView = searchIconContainer
        searchField.leftViewMode = .always
        searchField.addTarget(self, action: #selector(handleSearchFieldFocusChanged), for: .editingDidBegin)
        searchField.addTarget(self, action: #selector(handleSearchFieldFocusChanged), for: .editingDidEnd)
        #if TROVE_UI_SMOKE
        // Keep the typed fixture query intact when Catalyst commits edits on focus loss.
        searchField.autocapitalizationType = .none
        searchField.autocorrectionType = .no
        searchField.spellCheckingType = .no
        #endif

        let exitSymbol = UIImage.SymbolConfiguration(pointSize: 13.5, weight: .medium)
        searchExitButton.setImage(UIImage(systemName: "xmark.circle.fill", withConfiguration: exitSymbol), for: .normal)
        searchExitButton.accessibilityLabel = "Exit Search"
        searchExitButton.tintColor = .secondaryLabel
        searchExitButton.isHidden = true
        searchExitButton.accessibilityIdentifier = "trove.view.search-exit"

        rerandomizeButton.setImage(UIImage(systemName: "shuffle", withConfiguration: toolbarSymbol), for: .normal)
        rerandomizeButton.tintColor = .secondaryLabel
        rerandomizeButton.isHidden = true
        rerandomizeButton.accessibilityIdentifier = "trove.view.rerandomize"
        rerandomizeButton.accessibilityLabel = "Re-randomize"

        editViewButton.setImage(UIImage(systemName: "slider.horizontal.3", withConfiguration: toolbarSymbol), for: .normal)
        editViewButton.tintColor = .secondaryLabel
        editViewButton.accessibilityLabel = "Edit View"
        editViewButton.accessibilityIdentifier = "trove.view.edit-view"

        saveAsButton.setImage(UIImage(systemName: "doc.badge.plus", withConfiguration: toolbarSymbol), for: .normal)
        saveAsButton.tintColor = .secondaryLabel
        saveAsButton.accessibilityLabel = "Save As"
        saveAsButton.accessibilityIdentifier = "trove.view.save-as"

        refreshPillButton.titleLabel?.font = .systemFont(ofSize: 11.5, weight: .semibold)
        refreshPillButton.layer.cornerRadius = 15
        refreshPillButton.layer.cornerCurve = .continuous
        refreshPillButton.backgroundColor = UIColor.tintColor.withAlphaComponent(0.14)
        refreshPillButton.isHidden = true
        refreshPillButton.accessibilityIdentifier = "trove.view.refresh-pill"

        connectionBadgeButton.titleLabel?.font = .systemFont(ofSize: 11, weight: .medium)
        connectionBadgeButton.setTitleColor(.secondaryLabel, for: .normal)
        connectionBadgeButton.titleLabel?.textAlignment = .center
        connectionBadgeButton.titleLabel?.numberOfLines = 2
        connectionBadgeButton.titleLabel?.lineBreakMode = .byTruncatingTail
        connectionBadgeButton.clipsToBounds = true
        connectionBadgeButton.text = "Local"
        connectionBadgeButton.isAccessibilityElement = true
        connectionBadgeButton.accessibilityLabel = "Library Connection"
        connectionBadgeButton.accessibilityTraits = .button
        connectionBadgeButton.accessibilityHint = "Opens connection settings"
        connectionBadgeButton.accessibilityIdentifier = "trove.view.connection-badge"

        inspectorToggleButton.setImage(UIImage(systemName: "sidebar.right", withConfiguration: toolbarSymbol), for: .normal)
        inspectorToggleButton.tintColor = .secondaryLabel
        inspectorToggleButton.accessibilityLabel = "Toggle Inspector"
        inspectorToggleButton.accessibilityIdentifier = "trove.view.inspector-toggle"

        for button in [layoutCompactButton, galleryZoomButton, searchToggleButton, searchExitButton, rerandomizeButton,
                       editViewButton, saveAsButton, inspectorToggleButton] {
            button.toolTip = button.accessibilityLabel
        }
        for control in [titleLabel, layoutSegmented, layoutCompactButton, galleryZoomButton, searchToggleButton,
                        searchActivePillButton, searchField, searchExitButton, rerandomizeButton,
                        refreshPillButton, editViewButton, saveAsButton, connectionBadgeButton, inspectorToggleButton] {
            addSubview(control)
        }
    }

    @objc private func handleGalleryZoomButtonTapped() {
        onOpenGalleryZoom?(galleryZoomButton)
    }

    @objc private func handleSearchFieldFocusChanged() {
        updateSearchCapsuleAppearance()
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        updateSearchCapsuleAppearance()
    }

    private func updateSearchCapsuleAppearance() {
        let searching = !searchExitButton.isHidden
        searchCapsuleBackground.isHidden = !searching
        guard searching else { return }
        searchCapsuleBackground.layer.cornerRadius = searchCapsuleBackground.bounds.height > 0
            ? searchCapsuleBackground.bounds.height / 2
            : 16
        if !searchField.isHidden {
            let focused = searchField.isFirstResponder
            searchCapsuleBackground.backgroundColor = focused ? .secondarySystemBackground : .tertiarySystemFill
            searchCapsuleBackground.layer.borderWidth = focused ? 1.5 : 1.0
            searchCapsuleBackground.layer.borderColor = focused
                ? UIColor.tintColor.withAlphaComponent(0.75).cgColor
                : UIColor.separator.withAlphaComponent(0.7).cgColor
            searchExitButton.tintColor = .secondaryLabel
        } else {
            searchCapsuleBackground.backgroundColor = UIColor.tintColor.withAlphaComponent(0.14)
            searchCapsuleBackground.layer.borderWidth = 1.0
            searchCapsuleBackground.layer.borderColor = UIColor.tintColor.withAlphaComponent(0.32).cgColor
            searchExitButton.tintColor = .tintColor
        }
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    @objc private func handleLayoutSegmentedChanged() {
        switch layoutSegmented.selectedSegmentIndex {
        case 0: onSwitchLayout?(.list)
        case 1: onSwitchLayout?(.gallery)
        case 2: onSwitchLayout?(.column)
        default: break
        }
    }

    func apply(_ status: LibraryConnectionStatus) {
        connectionBadgeButton.text = status.badge
        connectionBadgeButton.accessibilityValue = status.details
        connectionBadgeButton.setTitleColor(status.tint, for: .normal)
        connectionBadgeButton.toolTip = status.details
        invalidateRows()
    }

    func apply(_ snapshot: ViewSnapshot) {
        titleLabel.text = snapshot.title
        titleTip.defaultToolTip = snapshot.title
        editViewButton.isHidden = !snapshot.capabilities.canEditView
        rerandomizeButton.isHidden = !snapshot.capabilities.canRerandomize
        galleryZoomButton.isHidden = snapshot.layout != .gallery
        for (index, layout) in [ViewLayout.list, .gallery, .column].enumerated() {
            let supported = snapshot.capabilities.supportedLayouts.contains(layout)
            layoutSegmented.setEnabled(supported, forSegmentAt: index)
            if let action = layoutCompactButton.menu?.children[index] as? UIAction {
                action.attributes = supported ? [] : [.disabled]
                action.state = snapshot.layout == layout ? .on : .off
            }
        }
        switch snapshot.layout {
        case .list: layoutSegmented.selectedSegmentIndex = 0
        case .gallery: layoutSegmented.selectedSegmentIndex = 1
        case .column: layoutSegmented.selectedSegmentIndex = 2
        }
        layoutCompactButton.accessibilityValue = layoutSegmented.titleForSegment(at: layoutSegmented.selectedSegmentIndex)

        // Blur and split-pane clones retain the query pill. Never replace marked IME text.
        let search = snapshot.search
        if search.inputExpanded {
            expandSearchField()
        } else {
            searchField.isHidden = true
            searchToggleButton.isHidden = search.isActive
            searchActivePillButton.isHidden = !search.isActive
            searchExitButton.isHidden = !search.isActive
            if searchField.isFirstResponder { searchField.resignFirstResponder() }
            if search.isActive {
                let query = search.queryText.isEmpty ? "Search" : search.queryText
                searchActivePillButton.setTitle(" \(query) ", for: .normal)
            } else {
                searchField.text = ""
                lastSubmittedSearchFromSnapshot = ""
            }
        }
        if (search.inputExpanded || search.isActive), searchField.markedTextRange == nil,
           search.queryText != lastSubmittedSearchFromSnapshot {
            searchField.text = search.queryText
            lastSubmittedSearchFromSnapshot = search.queryText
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
        updateSearchCapsuleAppearance()
        invalidateRows()
    }

    func setReadOnly(_ readOnly: Bool) {
        for button in [saveAsButton, rerandomizeButton] {
            button.isEnabled = !readOnly
            button.alpha = readOnly ? 0.45 : 1.0
        }
    }

    func expandSearchField() {
        searchToggleButton.isHidden = true
        searchActivePillButton.isHidden = true
        searchField.isHidden = false
        searchExitButton.isHidden = false
        updateSearchCapsuleAppearance()
        invalidateRows()
    }

    // A content change can wrap controls without changing the toolbar's width.
    // Update the height before the parent solves constraints for that same pass.
    private func invalidateRows() {
        updateRowCount(arrangeControls(applyFrames: false))
        setNeedsLayout()
    }

    private func updateRowCount(_ count: Int) {
        let height = CGFloat(count) * Self.rowHeight
        guard measuredHeight.constant != height else { return }
        measuredHeight.constant = height
        invalidateIntrinsicContentSize()
        superview?.setNeedsLayout()
    }

    override func layoutSubviews() {
        super.layoutSubviews()
        updateRowCount(arrangeControls(applyFrames: true))
        let hairlineHeight = 1.0 / max(1.0, traitCollection.displayScale)
        bottomHairline.frame = CGRect(
            x: 0,
            y: bounds.height - hairlineHeight,
            width: bounds.width,
            height: hairlineHeight
        )
        bringSubviewToFront(bottomHairline)
        updateSearchCapsuleAppearance()
    }

    private func arrangeControls(applyFrames: Bool) -> Int {
        let horizontalPadding: CGFloat = 10
        let available = bounds.width - horizontalPadding * 2
        guard available > 0 else { return 1 }
        let gap: CGFloat = 6
        let button: CGFloat = 32
        let controlHeight: CGFloat = 32
        let verticalInset: CGFloat = (Self.rowHeight - controlHeight) / 2
        let titleMinimum = min(max(120, ceil(titleLabel.intrinsicContentSize.width)), available * 0.4)
        let badgeWidth = min(available, max(44, ceil(connectionBadgeButton.intrinsicContentSize.width) + 8))
        let actions = [galleryZoomButton, rerandomizeButton, refreshPillButton, editViewButton, saveAsButton, inspectorToggleButton]
            .filter { !$0.isHidden }
        let actionWidths = actions.map { $0 === refreshPillButton ? max(button, ceil($0.intrinsicContentSize.width) + 8) : button }
        let actionsWidth = actionWidths.reduce(0, +) + CGFloat(actions.count) * gap
        let segmentWidth = max(156, ceil(layoutSegmented.intrinsicContentSize.width))
        let compact = collapsed || segmentWidth + actionsWidth + gap + button > available
        if applyFrames {
            layoutSegmented.isHidden = compact
            layoutCompactButton.isHidden = !compact
        }
        let layoutWidth = compact ? button : segmentWidth
        let toolsWidth = layoutWidth + actionsWidth
        let searching = !searchExitButton.isHidden
        let spare = available - titleMinimum - toolsWidth - badgeWidth - button - 4 * gap
        let fieldWidth = min(240, max(140, spare))
        // Place the search input/pill flush against the exit button inside one unified capsule.
        let searchWidth: CGFloat = searching ? fieldWidth + button : button
        let singleRow = titleMinimum + toolsWidth + badgeWidth + searchWidth + 3 * gap <= available
        let separateBadge = badgeWidth + gap + titleMinimum > available
        let separateSearch = toolsWidth + gap + searchWidth > available

        // Keep the same controls (and the field's first responder) across resizes.
        // The title takes spare space. Only whole groups wrap, never individual segments.
        var row = 0
        var x: CGFloat = 0
        func place(_ control: UIView, _ width: CGFloat, trailingGap: CGFloat = gap) {
            if applyFrames {
                let leading = effectiveUserInterfaceLayoutDirection == .rightToLeft ? available - x - width : x
                control.frame = CGRect(
                    x: horizontalPadding + leading,
                    y: CGFloat(row) * Self.rowHeight + verticalInset,
                    width: width,
                    height: controlHeight
                )
            }
            x += width + trailingGap
        }
        func nextRow() {
            row += 1
            x = 0
        }
        func placeSearch() {
            if searching {
                let width = separateSearch ? min(240, available - button) : fieldWidth
                let inputView: UIView = searchField.isHidden ? searchActivePillButton : searchField
                place(inputView, width, trailingGap: 0)
                place(searchExitButton, button)
                if applyFrames {
                    searchCapsuleBackground.frame = inputView.frame.union(searchExitButton.frame)
                }
            } else {
                place(searchToggleButton, button)
                if applyFrames {
                    searchCapsuleBackground.frame = .zero
                }
            }
        }
        if singleRow {
            place(titleLabel, available - toolsWidth - searchWidth - badgeWidth - 3 * gap)
        } else {
            place(titleLabel, separateBadge ? available : available - badgeWidth - gap)
            if separateBadge { nextRow() }
            place(connectionBadgeButton, separateBadge ? available : badgeWidth)
            nextRow()
        }
        place(compact ? layoutCompactButton : layoutSegmented, layoutWidth)
        if !separateSearch { placeSearch() }
        if !singleRow { x = max(x, available - actionsWidth + gap) }
        for (action, width) in zip(actions, actionWidths) {
            if x + width > available { nextRow() }
            place(action, width)
        }
        if singleRow { place(connectionBadgeButton, badgeWidth) }
        if separateSearch {
            nextRow()
            placeSearch()
        }
        return row + 1
    }
}

/// Pure UIKit View Pane supporting Compact List, Gallery, and Column layouts, IME-safe inline `⌘F` search,
/// sticky wide list column headers (sort / drag-resize / drag-reorder), narrow auto-collapse, bounded
/// coordinator thumbnail viewport sync, and an embedded pane-local `InspectorViewController`.
@MainActor
final class ViewPaneViewController: UIViewController {
    static let compactListRowHeight: CGFloat = 36.0
    static let stickyHeaderHeight: CGFloat = 24.0
    static let quickFilterBarHeight: CGFloat = 26.0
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
    private(set) var staleCollectionRequestCount = 0
    private var isApplyingSnapshot = false
    private var activeCollection: UICollectionView? {
        switch currentSnapshot?.layout {
        case .list: return listCollectionView
        case .gallery: return galleryCollectionView
        default: return nil
        }
    }

    private(set) var renderedSections: [RenderedViewSection] = []

    /// Auditable count of sort taps triggered on the sticky list header (used to prove drag never fires sort).
    private(set) var headerSortTriggerCount: Int = 0
    private(set) var lastSortedFieldKey: String?
    /// Auditable count of search text dispatches sent to Rust (used to prove IME composition is never dispatched).
    private(set) var dispatchedSearchTexts: [String] = []
    /// Gallery zoom tile width (pt) with anchor preservation across zoom changes.
    private(set) var galleryTileWidth: CGFloat = 152.0
    private(set) var lastGalleryAnchorRowId: String?
    private var lastThumbnailIndices: [Int]?
    private(set) var thumbnailViewportGeneration: UInt64 = 0

    // Quick filter chips (populated & applied via Rust `presentation_*` projections)
    private(set) var availableQuickFilterChips: [QuickFilterChip] = []
    private(set) var activeQuickFilterIds: [String] = []
    private(set) var lastAppliedQuickFilterSpec: ViewSpec?
    private var quickFilterSourceKind: ViewSourceKind?
    private var baseQuickFilterSpec: ViewSpec?

    let inspectorController: InspectorViewController

    private var viewToken: UUID?
    private var viewActionFailedToken: UUID?
    private var connectionToken: UUID?
    private var targetStatusToken: UUID?
    private var thumbnailImageToken: UUID?
    private(set) var firstPageTask: Task<Void, Never>? {
        didSet { phaseRetryButton.isEnabled = firstPageTask == nil }
    }
    private var lastReportedWidth: Double = 0
    private var searchDebounceTask: Task<Void, Never>?
    private var resigningForSearchExit = false
    private var inspectorVisibilityOverride: Bool?
    private var lastPaginationGeneration: UInt64 = 0
    private var lastNextPageRequestKey: String?
    private var lastPrevPageRequestKey: String?
    private var lastRestoredAnchorKey: String?
    private var wasSearchActive = false
    private var lastSyncedWorkspaceContext: ViewPaneContext?
    private var pendingSearchQuery: String?
    private var isAdjustingScrollOffset = false
    private struct ViewportReport: Equatable {
        let generation: UInt64
        let layout: ViewLayout
        let first: String
        let visible: [String]
        let offset: Double
    }
    private var lastViewportReport: ViewportReport?
    private var pendingViewportReport: ViewportReport?
    private var viewportReportTask: Task<Void, Never>?
    private var viewportReportDelay: Task<Void, Never>?
    private var focusingSearch = false
    private(set) var lastKnownViewportAnchor: ViewportAnchorState?
    private var preSearchViewportAnchor: ViewportAnchorState?
    private typealias ColumnAnchors = [DirectoryColumnIdentity: (rowId: String?, deltaY: CGFloat, fallbackOffsetY: CGFloat)]
    /// Pre-search column anchors handed directly to Rust `ViewIntent.beginColumnAnchorRestore` (Sink 7).
    private var preSearchColumnAnchorTargets: [ColumnAnchorRestoreTarget] = []
    private var preSearchColumnFallbackDeltaByKey: [String: (deltaY: CGFloat, fallbackOffsetY: CGFloat)] = [:]
    private var armColumnRestoreTask: Task<Void, Never>?
    private(set) var activeViewConflictError: UiError?

    private let toolbarView = ViewPaneToolbar()

    // Sleek horizontal Quick Filter chip strip (Rust `presentationQuickFilterChipsJson` + Save-As)
    private let quickFilterBar = UIView()
    private let quickFilterScrollView = UIScrollView()
    private let quickFilterStack = UIStackView()
    private let quickFilterClearButton = UIButton(type: .system)
    private let quickFilterSaveAsButton = UIButton(type: .system)
    private var quickFilterBarHeightConstraint: NSLayoutConstraint!
    private var quickFilterChipButtons: [String: UIButton] = [:]

    // Banners stack (collapses to 0pt when both phase banner & conflict banner are hidden)
    private let bannersStackView = UIStackView()
    // Phase banner (IndexPreparing / IndexCatchingUp / Empty / Error / Disconnected / PermissionDenied)
    private let phaseBannerView = UIStackView()
    private let phaseBannerLabel = UILabel()
    private let phaseRetryButton = UIButton(type: .system)
    // Concurrent view-definition OCC conflict banner (G02/G03)
    private let conflictBannerView = UIView()
    private let conflictBannerLabel = UILabel()
    private let conflictReloadButton = UIButton(type: .system)

    // Main content split: left content area + right local inspector
    private let bodyContainer = UIView()
    // The pane can finish its own layout before the inspector constraint has
    // resized its nested content. Report the width where the list is laid out.
    private final class ContentArea: UIView {
        var onLayout: (() -> Void)?

        override func layoutSubviews() {
            super.layoutSubviews()
            onLayout?()
        }
    }

    private let contentArea = ContentArea()
    private let inspectorContainer = UIView()
    private static let inspectorWidth: CGFloat = 260
    private var inspectorSpace: NSLayoutConstraint!

    // 1) Compact List Mode
    private let listContainer = UIView()
    private let stickyHeaderView = StickyListHeaderView()
    private var listActionWidth: Double = 0
    private var fittedListWidth: Double = 0
    private var listColumnWidths: [Double] = []
    private var fittedTitleFieldKeys: Set<String> = []
    private var listTapStart: (rowId: String, count: Int)?
    private var lastListClickRowId: String?
    private var rowMenuGeneration: UInt64 = 0
    private var pendingRowSelections = 0
    var isSelectingRow: Bool { pendingRowSelections > 0 }
    private var stickyHeaderHeightConstraint: NSLayoutConstraint!
    private var listCollectionView: UICollectionView!

    // 2) Gallery Mode (top galleryZoomBar collapsed into toolbar popover to reclaim viewport height)
    private let galleryContainer = UIView()
    private let galleryZoomBar = UIView()
    private let galleryZoomSlider = UISlider()
    private(set) var activeGalleryZoomPopover: GalleryZoomPopoverViewController?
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
        if let query = initialContext?.searchQuery, !query.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            pendingSearchQuery = query
        }
        self.inspectorController = InspectorViewController(host: host, paneId: paneId)
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        viewportReportTask?.cancel()
        searchDebounceTask?.cancel()
        let host = self.host
        let sessionId = self.sessionId
        let paneId = self.paneId
        let vTok = viewToken
        let vfTok = viewActionFailedToken
        let cTok = connectionToken
        let tsTok = targetStatusToken
        let tTok = thumbnailImageToken
        Task { @MainActor in
            if let vTok { host.removeViewObserver(sessionId: sessionId, token: vTok) }
            if let vfTok { host.removeViewActionFailedObserver(sessionId: sessionId, token: vfTok) }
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
        if Self.awaitingFirstViewport {
            // Key-window activation can follow the initial layout and the first snapshot.
            NotificationCenter.default.addObserver(
                self, selector: #selector(launchWindowBecameKey(_:)),
                name: UIWindow.didBecomeKeyNotification, object: nil
            )
        }

        buildToolbar()
        buildQuickFilterBar()
        buildPhaseBanner()
        buildBodyAndInspector()
        buildListMode()
        buildGalleryMode()
        buildColumnMode()
        installRootConstraints()

        viewToken = host.observeView(sessionId: sessionId) { [weak self] snapshot in
            self?.applyViewSnapshot(snapshot)
        }
        viewActionFailedToken = host.observeViewActionFailed(sessionId: sessionId) { [weak self] failed in
            self?.handleViewActionFailed(failed)
        }
        connectionToken = host.observeConnection { [weak self] conn in
            self?.applyConnectionSnapshot(conn)
        }
        targetStatusToken = host.observeTargetStatus { [weak self] status in
            if self?.currentTargetStatus != status { self?.rowMenuGeneration &+= 1 }
            self?.currentTargetStatus = status
            self?.refreshConnectionAndTargetBadge()
            self?.updateWriteCeilingButtons()
        }
        thumbnailImageToken = host.observeThumbnailImage { [weak self] key, image in
            self?.applyDecodedThumbnail(key: key, image: image)
        }

        openSession()
    }

    private func openContextJson() async throws -> String? {
        guard let ctx = initialContext else { return nil }
        return try UiJson.encode(ViewOpenContextPayload(
            layout: ctx.layout,
            columnPath: ctx.columnPath,
            queryOverrideJson: ctx.queryOverrideJson,
            selection: ctx.selection,
            anchor: ctx.anchor,
            searchQuery: ctx.searchQuery,
            listColumnPrefs: await host.loadListColumnPreferences(forViewId: viewId)
        ))
    }

    private func openSession() {
        guard firstPageTask == nil else { return }
        if currentSnapshot == nil { showLoadingBanner() }
        firstPageTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.firstPageTask = nil }
            do {
                if let batch = self.initialContext?.batchContext, self.currentSnapshot?.batchContext == nil {
                    try await self.host.openBatchViewSession(sessionId: self.sessionId, context: batch)
                } else if self.currentSnapshot == nil || self.currentSnapshot?.phase == .idle {
                    try await self.host.ensureViewSession(
                        sessionId: self.sessionId, viewId: self.viewId, contextJson: try await self.openContextJson()
                    )
                }
            } catch UiHostError.localLibraryDisconnected {
                guard self.host.canReconnectLocalService,
                      self.currentSnapshot == nil || self.currentSnapshot?.phase == .idle else { return }
                self.showOpenFailure(canRetry: false, message: UiHostError.localLibraryDisconnected.localizedDescription)
                return
            } catch {
                if self.currentSnapshot == nil || self.currentSnapshot?.phase == .idle {
                    self.showOpenFailure(canRetry: (error as? UiError)?.retryable ?? true)
                }
                return
            }
            guard let snapshot = self.currentSnapshot else {
                self.showOpenFailure(canRetry: true)
                return
            }
            // A failed first read must wait for a user action, even with a saved search.
            switch snapshot.phase {
            case .error, .disconnected, .stale: return
            default: break
            }
            await self.restorePendingSearch()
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

    private func restorePendingSearch() async {
        guard let query = pendingSearchQuery else { return }
        await host.restoreSearchContextIfNeeded(
            sessionId: sessionId, searchQuery: query, selection: initialContext?.selection, anchor: initialContext?.anchor
        )
        guard let snapshot = currentSnapshot, snapshot.search.isActive, snapshot.search.queryText == query else { return }
        pendingSearchQuery = nil
        syncContextToWorkspaceIfChanged(snapshot)
    }

    private func dispatchViewIntent(_ intent: ViewIntent) {
        Task { @MainActor [weak self] in
            guard let self else { return }
            await self.firstPageTask?.value
            // Initial layout reports queued during opening must not overwrite a later resize.
            if case let .setAvailableWidth(width) = intent,
               self.currentSnapshot == nil || width != self.lastReportedWidth { return }
            _ = await self.host.dispatchView(sessionId: self.sessionId, intent)
        }
    }

    // Opt-in process launch measurement. Record only the first real, interactive
    // viewport, never a query completion, loading placeholder or raw library data.
    private static var awaitingFirstViewport = ProcessInfo.processInfo.environment["TROVE_MEASURE_LAUNCH"] == "1"
    private var launchCheckScheduled = false

    @objc private func launchWindowBecameKey(_ notification: Notification) {
        guard let window = notification.object as? UIWindow, viewIfLoaded?.window === window else { return }
        checkLaunchViewport()
    }

    private func checkLaunchViewport() {
        guard Self.awaitingFirstViewport, !launchCheckScheduled, viewIfLoaded?.window != nil else { return }
        launchCheckScheduled = true
        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            launchCheckScheduled = false
            guard Self.awaitingFirstViewport, let window = viewIfLoaded?.window, window.isKeyWindow,
                  let snapshot = currentSnapshot, snapshot.phase == .ready, !snapshot.rows.isEmpty,
                  toolbarView.searchToggleButton.isEnabled else { return }
            let point = toolbarView.searchToggleButton.convert(
                CGPoint(x: toolbarView.searchToggleButton.bounds.midX, y: toolbarView.searchToggleButton.bounds.midY), to: window
            )
            guard window.hitTest(point, with: nil)?.isDescendant(of: toolbarView.searchToggleButton) == true else { return }
            let visible: Bool
            switch snapshot.layout {
            case .list: visible = !listCollectionView.visibleCells.isEmpty
            case .gallery: visible = !galleryCollectionView.visibleCells.isEmpty
            case .column: visible = columnViews.contains { !$0.columnTableView.visibleCells.isEmpty }
            }
            guard visible else { return }
            Self.awaitingFirstViewport = false
            let event = "TroveInteractiveViewport \(ProcessInfo.processInfo.systemUptime)\n"
            FileHandle.standardError.write(Data(event.utf8))
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        syncThumbnailViewport()
        checkLaunchViewport()
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        checkLaunchViewport()
        updateInspectorVisibility()

        if !isApplyingSnapshot,
           let layout = currentSnapshot?.layout,
           layout == .gallery || layout == .list
        {
            syncThumbnailViewport()
        }
    }

    private func updateContentWidth() {
        let contentWidth = Double(contentArea.bounds.width)
        if !isApplyingSnapshot, let snapshot = currentSnapshot, snapshot.layout == .list,
           contentWidth > 1, contentWidth != fittedListWidth {
            updateListWidths(snapshot, resizeVisibleCells: true)
        }
        let crossedCompactThreshold = currentSnapshot.map {
            $0.layout == .list && (contentWidth < $0.listColumns.minWideWidth) != (lastReportedWidth < $0.listColumns.minWideWidth)
        } ?? false
        if contentWidth > 20, abs(contentWidth - lastReportedWidth) > 2.0 || crossedCompactThreshold {
            lastReportedWidth = contentWidth
            dispatchViewIntent(.setAvailableWidth(width: contentWidth))
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        rowMenuGeneration &+= 1
        withdrawThumbnailViewport()
    }

    // MARK: - List/Gallery/Column Keyboard Navigation (3A-P1-12)

    func selectPreviousRow() { moveSelection(by: -1, vertical: true) }

    func selectNextRow() { moveSelection(by: 1, vertical: true) }

    // In a column browser the last column can be a preview of the selected folder.
    // Up/Down stay among its siblings until Right enters that preview.
    private var keyboardColumn: DirectoryColumnView? {
        columnViews.last(where: { $0.columnState.selection != nil }) ?? columnViews.last
    }

    private func moveSelection(by step: Int, vertical: Bool = false) {
        guard let snapshot = currentSnapshot else { return }
        if snapshot.layout == .column {
            guard let column = keyboardColumn else { return }
            let state = column.columnState
            let index = state.rows.firstIndex { $0.rowId == state.selection }.map { $0 + step } ?? 0
            guard state.rows.indices.contains(index) else { return }
            selectColumnRow(state.rows[index], in: state.columnIndex)
            column.columnTableView.scrollToRow(at: IndexPath(row: index, section: 0), at: .none, animated: false)
            return
        }

        guard !snapshot.rows.isEmpty else { return }
        var index = 0
        if let selected = snapshot.rows.firstIndex(where: { $0.rowId == snapshot.selection }) {
            if vertical, snapshot.layout == .gallery {
                guard let next = galleryNeighbor(of: selected, direction: step) else { return }
                index = next
            } else {
                index = selected + step
            }
        }
        guard snapshot.rows.indices.contains(index) else { return }
        selectRowForInspector(snapshot.rows[index])
        guard let collection = activeCollection, let path = indexPathForFlatRowIndex(index),
              isValidIndexPath(path, in: collection) else { return }
        collection.scrollToItem(at: path, at: [], animated: false)
    }

    // Use actual layout positions so zoom, partial rows and section headers are respected.
    private func galleryNeighbor(of index: Int, direction: Int) -> Int? {
        let layout = galleryCollectionView.collectionViewLayout
        guard let path = indexPathForFlatRowIndex(index),
              let origin = layout.layoutAttributesForItem(at: path)?.center else { return nil }
        var best: (index: Int, point: CGPoint)?
        var next = index + direction
        while let candidate = indexPathForFlatRowIndex(next),
              let point = layout.layoutAttributesForItem(at: candidate)?.center {
            if let best, point.y != best.point.y { break }
            if point.y != origin.y && (best.map { abs(point.x - origin.x) < abs($0.point.x - origin.x) } ?? true) {
                best = (next, point)
            }
            next += direction
        }
        return best?.index
    }

    func handleNavigateLeftKey() {
        guard let snapshot = currentSnapshot else { return }
        if snapshot.layout == .column || (snapshot.layout == .list && canGoBack(in: snapshot)) {
            handleColumnBackTapped()
        } else {
            moveSelection(by: -1)
        }
    }

    func handleNavigateRightKey() {
        guard let snapshot = currentSnapshot else { return }
        if snapshot.layout == .column {
            guard let state = columnViews.last?.columnState else { return }
            if let selection = state.selection,
               let row = state.rows.first(where: { $0.rowId == selection }) {
                if row.binding?.isDirectory == true { selectColumnRow(row, in: state.columnIndex) }
            } else if let first = state.rows.first {
                selectColumnRow(first, in: state.columnIndex)
            }
        } else if snapshot.layout == .list,
                  let row = snapshot.rows.first(where: { $0.rowId == snapshot.selection }),
                  row.binding?.isDirectory == true {
            openRow(row)
        } else {
            moveSelection(by: 1)
        }
    }

    func openOrPreviewSelectedRow() {
        guard let snap = currentSnapshot else { return }
        if snap.layout == .column, let column = keyboardColumn?.columnState {
            guard let row = column.rows.first(where: { $0.rowId == column.selection }) ?? column.rows.first else { return }
            if row.binding?.isDirectory == true && column.selection == row.rowId {
                handleNavigateRightKey()
            } else {
                openRow(row, columnIndex: column.columnIndex)
            }
        } else if let row = snap.rows.first(where: { $0.rowId == snap.selection }) ?? snap.rows.first {
            openRow(row)
        }
    }

    private func openRow(_ row: ViewRow, columnIndex: Int? = nil) {
        if row.binding?.isDirectory == true {
            guard let snapshot = currentSnapshot, !snapshot.search.isActive,
                  let index = columnIndex ?? snapshot.columnNavigator?.columns.last?.columnIndex else { return }
            selectColumnRow(row, in: index)
        } else {
            dispatchViewIntent(.openMedia(rowId: row.rowId, memberIndex: nil))
        }
    }

    private func selectColumnRow(_ row: ViewRow, in index: Int) {
        cancelColumnAnchorRestoreIfNeeded()
        let intent = ViewIntent.columnSelectEntry(columnIndex: index, rowId: row.rowId)
        selectRowForInspector(row, intent: intent)
    }

    // MARK: - Degradation & External Focus Hooks

    func applyDegradation(_ degradation: PaneDegradation) {
        currentDegradation = degradation
        toolbarView.collapsed = degradation.collapsedSearchAndSecondaryTools
        updateInspectorVisibility()
    }

    func focusSearchBar() {
        guard !focusingSearch else { return }
        focusingSearch = true
        rowMenuGeneration &+= 1
        // EnterSearch saves Rust's current anchor. Interrupt only the throttle,
        // then drain both the in-flight report and the latest coalesced scroll.
        viewportReportDelay?.cancel()
        Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.focusingSearch = false }
            await self.firstPageTask?.value
            while let report = self.viewportReportTask { await report.value }
            _ = await self.host.dispatchView(sessionId: self.sessionId, .enterSearch)
            self.toolbarView.expandSearchField()
            self.toolbarView.searchField.becomeFirstResponder()
        }
    }

    func exitSearch() {
        pendingSearchQuery = nil
        rowMenuGeneration &+= 1
        searchDebounceTask?.cancel()
        // ExitSearch already collapses the input. Avoid a second snapshot and reload on blur.
        resigningForSearchExit = true
        toolbarView.searchField.resignFirstResponder()
        resigningForSearchExit = false
        if let armTask = armColumnRestoreTask {
            armColumnRestoreTask = nil
            Task { @MainActor [weak self] in
                await armTask.value
                guard let self else { return }
                await self.firstPageTask?.value
                _ = await self.host.dispatchView(sessionId: self.sessionId, .exitSearch)
            }
            return
        }
        dispatchViewIntent(.exitSearch)
    }

    // MARK: - Public Inspection / Testing Accessors

    var compactListCollectionView: UICollectionView { listCollectionView }
    var galleryGridCollectionView: UICollectionView { galleryCollectionView }
    var inlineSearchTextField: UITextField { toolbarView.searchField }
    var activeSearchPillButton: UIButton { toolbarView.searchActivePillButton }
    var toolbarRerandomizeButton: UIButton { toolbarView.rerandomizeButton }
    var toolbarSaveAsButton: UIButton { toolbarView.saveAsButton }
    var toolbarGalleryZoomButton: UIButton { toolbarView.galleryZoomButton }
    var galleryZoomControlSlider: UISlider { galleryZoomSlider }
    var isGalleryTopZoomBarCollapsed: Bool { galleryZoomBar.isHidden && galleryZoomBar.superview == nil }
    var isInspectorVisible: Bool { !inspectorContainer.isHidden }
    var isQuickFilterBarVisible: Bool { !quickFilterBar.isHidden }
    var quickFilterSaveButton: UIButton { quickFilterSaveAsButton }
    var connectionStatusBadgeLabel: LibraryConnectionButton { toolbarView.connectionBadgeButton }

    func toggleInspectorVisibility() {
        inspectorVisibilityOverride = inspectorContainer.isHidden
        updateInspectorVisibility()
    }

    /// Presents the compact Gallery size popover (S/M/L presets + continuous zoom slider).
    @discardableResult
    func presentGalleryZoomPopover(sourceView: UIView? = nil) -> GalleryZoomPopoverViewController {
        let popover = GalleryZoomPopoverViewController(
            zoomSlider: galleryZoomSlider,
            currentWidth: galleryTileWidth,
            onSelectPreset: { [weak self] width in
                self?.setGalleryTileWidth(width)
            }
        )
        activeGalleryZoomPopover = popover
        if view.window != nil && presentedViewController == nil {
            popover.modalPresentationStyle = .popover
            if let pc = popover.popoverPresentationController {
                pc.sourceView = sourceView ?? toolbarView.galleryZoomButton
                pc.sourceRect = (sourceView ?? toolbarView.galleryZoomButton).bounds
                pc.permittedArrowDirections = [.up, .down]
            }
            present(popover, animated: true)
        }
        return popover
    }

    /// Toggles one quick filter chip ID and re-queries the view using Rust `presentationApplyQuickFiltersJson`.
    @discardableResult
    func toggleQuickFilter(chipId: String) async -> ViewSpec? {
        if let idx = activeQuickFilterIds.firstIndex(of: chipId) {
            activeQuickFilterIds.remove(at: idx)
        } else {
            activeQuickFilterIds.append(chipId)
        }
        return await applyActiveQuickFilters()
    }

    /// Clears all active temporary quick filters and restores the base view query.
    @discardableResult
    func clearQuickFilters() async -> ViewSpec? {
        guard !activeQuickFilterIds.isEmpty else { return lastAppliedQuickFilterSpec }
        activeQuickFilterIds.removeAll()
        return await applyActiveQuickFilters()
    }

    /// Builds a mount-stripped filtered `ViewSpec` via Rust `presentationApplyQuickFiltersJson`
    /// and saves it as a new view through `TroveUiViewEditor` / `DualClassCommandJournal` Save-As CAS.
    @discardableResult
    func triggerSaveFilteredViewAs(newName: String? = nil) async -> ViewRecord? {
        guard !activeQuickFilterIds.isEmpty else {
            return await triggerSaveAs(newName: newName)
        }
        let isReadOnly = (currentSnapshot?.readOnlyCeiling ?? false) || (currentTargetStatus?.readOnlyCeiling ?? false) || host.isReadOnlyEnforced
        guard !isReadOnly else { return nil }
        let base = resolvedBaseViewSpecForQuickFilters()
        let activeLabels = activeQuickFilterIds.compactMap { id in
            availableQuickFilterChips.first(where: { $0.id == id })?.label
        }
        let suggestedTitle = newName ?? "\(base.name) (\(activeLabels.joined(separator: ", ")))"
        guard let saveAsSpec = host.applyQuickFilters(
            baseSpec: base,
            activeChipIds: activeQuickFilterIds,
            saveAsTitle: suggestedTitle
        ) else {
            return nil
        }
        lastAppliedQuickFilterSpec = saveAsSpec
        return await host.saveFilteredViewAs(
            sourceViewId: currentSnapshot?.viewId ?? viewId,
            filteredSpec: saveAsSpec,
            newName: saveAsSpec.name,
            preferredLayout: currentSnapshot?.layout
        )
    }

    private func resolvedBaseViewSpecForQuickFilters() -> ViewSpec {
        if let baseQuickFilterSpec {
            return baseQuickFilterSpec
        }
        let snap = currentSnapshot
        let resolved = host.resolveBaseViewSpec(
            viewId: snap?.viewId ?? viewId,
            sourceKind: snap?.sourceKind ?? .works,
            title: snap?.title ?? "View",
            layout: snap?.layout ?? .list
        )
        baseQuickFilterSpec = resolved
        return resolved
    }

    @discardableResult
    private func applyActiveQuickFilters() async -> ViewSpec? {
        refreshQuickFilterChipStates()
        let base = resolvedBaseViewSpecForQuickFilters()
        guard let filteredSpec = host.applyQuickFilters(
            baseSpec: base,
            activeChipIds: activeQuickFilterIds,
            saveAsTitle: nil
        ) else {
            return nil
        }
        lastAppliedQuickFilterSpec = filteredSpec
        _ = await host.dispatchView(
            sessionId: sessionId,
            .changeQuery(spec: filteredSpec, queryOverride: activeQuickFilterIds.isEmpty ? nil : filteredSpec.query)
        )
        return filteredSpec
    }

    /// Freezes a specific List or Gallery row target in Rust and dispatches a 1-click rating or clear.
    @discardableResult
    func performInlineRowRating(row: ViewRow, stars: UInt8) async -> Bool {
        let targetStars: UInt8? = (stars == 0) ? nil : stars
        let activeFilterMayExclude = !activeQuickFilterIds.isEmpty || (currentSnapshot?.search.isActive == true)
        return await host.rateFrozenViewRow(
            sessionId: sessionId,
            row: row,
            stars: targetStars,
            toggleClearOnSameStar: true,
            activeFilterMayExclude: activeFilterMayExclude
        )
    }
    var stickyListHeader: StickyListHeaderView { stickyHeaderView }
    var visiblePhaseBannerText: String? { phaseBannerView.isHidden ? nil : phaseBannerLabel.text }
    var isViewConflictBannerVisible: Bool { !conflictBannerView.isHidden }
    var visibleViewConflictText: String? { conflictBannerView.isHidden ? nil : conflictBannerLabel.text }
    var visibleBreadcrumbText: String? { breadcrumbBar.isHidden ? nil : breadcrumbLabel.text }
    var renderedColumnCount: Int { columnViews.count }

    func columnView(at visiblePosition: Int) -> UIView? {
        columnViews.indices.contains(visiblePosition) ? columnViews[visiblePosition] : nil
    }

    func columnTableView(at visiblePosition: Int) -> UITableView? {
        columnViews.indices.contains(visiblePosition) ? columnViews[visiblePosition].columnTableView : nil
    }

    /// Evaluates directional boundary pagination for the active List, Gallery, or Column view (testable helper).
    func evaluatePaginationForCurrentScroll() {
        guard let snapshot = currentSnapshot else { return }
        if snapshot.layout == .list {
            triggerDirectionalPaginationIfNeeded(for: listCollectionView, snapshot: snapshot)
        } else if snapshot.layout == .gallery {
            triggerDirectionalPaginationIfNeeded(for: galleryCollectionView, snapshot: snapshot)
        } else if snapshot.layout == .column {
            columnViews.forEach { $0.evaluatePaginationForCurrentScroll() }
        }
    }

    /// Evaluates directional boundary pagination on one visible Miller column (testable helper, A02/A04/E02).
    func evaluateColumnPagination(at visiblePosition: Int) {
        guard columnViews.indices.contains(visiblePosition) else { return }
        columnViews[visiblePosition].evaluatePaginationForCurrentScroll()
    }

    /// Executes a row-level `availableActions` command via Rust `ActionCenter` (A05).
    @discardableResult
    func triggerRowAction(target: RowActionTarget, actionKey: String, payloadJson: String? = nil) async -> ActionCenterSnapshot? {
        await host.dispatchViewRowAction(
            sessionId: sessionId,
            target: target,
            actionKey: actionKey,
            payloadJson: payloadJson
        )
    }

    /// Programmatic toolbar Save-As entrypoint creating a NEW view ID via Rust `ViewEditorSession.saveAs` (A05/F03).
    @discardableResult
    func triggerSaveAs(newName: String? = nil) async -> ViewRecord? {
        let resolvedName = newName ?? ((currentSnapshot?.title ?? "View") + " Copy")
        return await host.saveViewAsNew(
            sourceViewId: currentSnapshot?.viewId ?? viewId,
            newName: resolvedName,
            preferredLayout: currentSnapshot?.layout
        )
    }

    /// Reloads the authoritative persisted view definition + OCC `definitionVersion` after a conflict
    /// banner appears, updating the Re-randomize menu and ONLY hiding the banner once reload succeeds (G02/G03 / P1-8).
    @discardableResult
    func triggerConflictReload() async -> Bool {
        let targetViewId = currentSnapshot?.viewId ?? viewId
        guard let refreshed = await host.reloadViewDefinition(sessionId: sessionId, viewId: targetViewId) else {
            return false
        }
        clearViewConflictBanner()
        configureRerandomizeControl(for: refreshed)
        return true
    }

    /// Targeted multi-layer Re-Randomize entrypoint specifying explicit `(ruleKey, expectedVersion)` (G02/G03).
    @discardableResult
    func triggerReRandomize(
        ruleKey: String,
        newSeed: String? = nil,
        expectedVersion: ItemVersion? = nil
    ) async -> ViewSnapshot? {
        let matchedRule = currentSnapshot?.randomOrderRules.first(where: { $0.ruleKey == ruleKey })
        let resolvedExpectedVersion = expectedVersion ?? currentSnapshot?.definitionVersion
        return await host.dispatchView(
            sessionId: sessionId,
            .reRandomizeRule(
                commandId: UUIDv7.generate(),
                ruleKey: ruleKey,
                scope: matchedRule?.scope,
                orderIndex: matchedRule?.orderIndex,
                newSeed: newSeed,
                expectedVersion: resolvedExpectedVersion
            )
        )
    }

    /// Programmatic toolbar Re-Randomize entrypoint invoking targeted `ReRandomizeRule` when `randomOrderRules`
    /// is populated (NEVER calling ambiguous untargeted re-randomize on a multi-layer view! G02/G03).
    @discardableResult
    func triggerRerandomize(orderIndex: Int? = nil, newSeed: Int64? = nil) async -> ViewSnapshot? {
        let rules = currentSnapshot?.randomOrderRules ?? []
        if !rules.isEmpty {
            let targetRule: RandomOrderRuleDescriptor?
            if let orderIndex {
                targetRule = rules.first(where: { $0.orderIndex == orderIndex })
            } else if rules.count == 1 {
                targetRule = rules[0]
            } else {
                // Multi-layer random view: require explicit layer selection (via UIMenu or `triggerReRandomize(ruleKey:)`).
                host.presentExternalError(UiError(
                    code: .invalidArgument,
                    message: "Multiple random order layers exist; choose a specific layer from the Re-randomize menu."
                ))
                return currentSnapshot
            }
            if let targetRule {
                return await triggerReRandomize(
                    ruleKey: targetRule.ruleKey,
                    newSeed: newSeed.map { String($0) },
                    expectedVersion: currentSnapshot?.definitionVersion
                )
            }
        }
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
            commandId: UUIDv7.generate(),
            payloadJson: payloadJson
        )
    }

    /// Direct IME-aware search change entry point (called by UITextField editingChanged & testable directly).
    func handleSearchTextEdited(immediateDebounceForTesting: Bool = false) {
        rowMenuGeneration &+= 1
        // IME guard: NEVER dispatch intermediate marked composition text.
        if toolbarView.searchField.markedTextRange != nil {
            return
        }
        pendingSearchQuery = nil
        let text = toolbarView.searchField.text ?? ""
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
            guard self.toolbarView.searchField.markedTextRange == nil else { return }
            let committed = self.toolbarView.searchField.text ?? ""
            self.dispatchedSearchTexts.append(committed)
            _ = await self.host.dispatchView(sessionId: self.sessionId, .updateSearchText(text: committed))
        }
    }

    /// Updates gallery tile zoom width while preserving the first-visible anchor row AND pixel offset (A03/A07).
    func setGalleryTileWidth(_ newWidth: CGFloat) {
        let clamped = max(100, min(260, newWidth))
        let capturedAnchor = captureVisibleViewportAnchor(in: galleryCollectionView)
        let anchorRowId = capturedAnchor?.firstVisibleRowId ?? firstVisibleGalleryRowId()
        let savedPixelOffset = capturedAnchor?.pixelOffset ?? 0.0
        lastGalleryAnchorRowId = anchorRowId
        galleryTileWidth = clamped
        galleryZoomSlider.value = Float(clamped)
        galleryCollectionView.collectionViewLayout.invalidateLayout()
        galleryCollectionView.layoutIfNeeded()

        if let anchorRowId {
            scrollToRowPreservingPixelOffset(
                rowId: anchorRowId,
                pixelOffset: savedPixelOffset,
                in: galleryCollectionView
            )
        }
        syncThumbnailViewport()
        reportViewportAnchor(for: galleryCollectionView)
    }

    // MARK: - UI Construction

    private func buildToolbar() {
        toolbarView.translatesAutoresizingMaskIntoConstraints = false
        toolbarView.accessibilityIdentifier = "trove.view.toolbar.\(paneId)"
        view.addSubview(toolbarView)

        toolbarView.onSwitchLayout = { [weak self] layout in self?.switchLayout(layout) }
        toolbarView.onOpenGalleryZoom = { [weak self] anchor in
            _ = self?.presentGalleryZoomPopover(sourceView: anchor)
        }
        toolbarView.connectionBadgeButton.onOpen = { [weak self] in self?.host.onOpenTargetConfiguration?() }
        toolbarView.searchToggleButton.addTarget(self, action: #selector(handleSearchToggleTapped), for: .touchUpInside)
        toolbarView.searchActivePillButton.addTarget(self, action: #selector(handleSearchToggleTapped), for: .touchUpInside)
        toolbarView.searchField.delegate = self
        toolbarView.searchField.addTarget(self, action: #selector(handleSearchEditingChanged), for: .editingChanged)
        toolbarView.searchExitButton.addTarget(self, action: #selector(handleSearchExitTapped), for: .touchUpInside)
        toolbarView.rerandomizeButton.addTarget(self, action: #selector(handleRerandomizeTapped), for: .touchUpInside)
        toolbarView.editViewButton.addTarget(self, action: #selector(handleEditViewTapped), for: .touchUpInside)
        toolbarView.saveAsButton.addTarget(self, action: #selector(handleSaveAsTapped), for: .touchUpInside)
        toolbarView.refreshPillButton.addTarget(self, action: #selector(handleRefreshPillTapped), for: .touchUpInside)
        toolbarView.inspectorToggleButton.addTarget(self, action: #selector(handleInspectorToggleTapped), for: .touchUpInside)
    }

    private func buildQuickFilterBar() {
        quickFilterBar.translatesAutoresizingMaskIntoConstraints = false
        quickFilterBar.backgroundColor = .systemBackground
        quickFilterBar.isHidden = true
        quickFilterBar.accessibilityIdentifier = "trove.view.quick-filters"
        view.addSubview(quickFilterBar)

        quickFilterScrollView.translatesAutoresizingMaskIntoConstraints = false
        quickFilterScrollView.showsHorizontalScrollIndicator = false
        quickFilterScrollView.showsVerticalScrollIndicator = false
        quickFilterScrollView.alwaysBounceHorizontal = true
        quickFilterBar.addSubview(quickFilterScrollView)

        quickFilterStack.axis = .horizontal
        quickFilterStack.alignment = .center
        quickFilterStack.spacing = 6
        quickFilterStack.translatesAutoresizingMaskIntoConstraints = false
        quickFilterScrollView.addSubview(quickFilterStack)

        var clearCfg = UIButton.Configuration.plain()
        clearCfg.title = "Clear"
        clearCfg.baseForegroundColor = .secondaryLabel
        clearCfg.contentInsets = NSDirectionalEdgeInsets(top: 2, leading: 8, bottom: 2, trailing: 8)
        clearCfg.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 11, weight: .medium)
            return attrs
        }
        quickFilterClearButton.configuration = clearCfg
        quickFilterClearButton.isHidden = true
        quickFilterClearButton.accessibilityIdentifier = "trove.view.quick-filter.clear"
        quickFilterClearButton.addTarget(self, action: #selector(handleClearQuickFiltersTapped), for: .touchUpInside)

        var saveAsCfg = UIButton.Configuration.tinted()
        saveAsCfg.title = "Save as View…"
        saveAsCfg.image = UIImage(
            systemName: "doc.badge.plus",
            withConfiguration: UIImage.SymbolConfiguration(pointSize: 10.5, weight: .semibold)
        )
        saveAsCfg.imagePadding = 4
        saveAsCfg.cornerStyle = .capsule
        saveAsCfg.contentInsets = NSDirectionalEdgeInsets(top: 2, leading: 9, bottom: 2, trailing: 9)
        saveAsCfg.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 11, weight: .semibold)
            return attrs
        }
        quickFilterSaveAsButton.configuration = saveAsCfg
        quickFilterSaveAsButton.isHidden = true
        quickFilterSaveAsButton.accessibilityIdentifier = "trove.view.quick-filter.save-as"
        quickFilterSaveAsButton.addTarget(self, action: #selector(handleSaveFilteredViewAsTapped), for: .touchUpInside)

        let hairline = UIView()
        hairline.backgroundColor = .separator.withAlphaComponent(0.55)
        hairline.translatesAutoresizingMaskIntoConstraints = false
        quickFilterBar.addSubview(hairline)

        quickFilterBarHeightConstraint = quickFilterBar.heightAnchor.constraint(equalToConstant: 0)
        NSLayoutConstraint.activate([
            quickFilterBarHeightConstraint,

            quickFilterScrollView.topAnchor.constraint(equalTo: quickFilterBar.topAnchor),
            quickFilterScrollView.leadingAnchor.constraint(equalTo: quickFilterBar.leadingAnchor, constant: 10),
            quickFilterScrollView.trailingAnchor.constraint(equalTo: quickFilterBar.trailingAnchor, constant: -10),
            quickFilterScrollView.bottomAnchor.constraint(equalTo: hairline.topAnchor),

            quickFilterStack.topAnchor.constraint(equalTo: quickFilterScrollView.contentLayoutGuide.topAnchor),
            quickFilterStack.bottomAnchor.constraint(equalTo: quickFilterScrollView.contentLayoutGuide.bottomAnchor),
            quickFilterStack.leadingAnchor.constraint(equalTo: quickFilterScrollView.contentLayoutGuide.leadingAnchor),
            quickFilterStack.trailingAnchor.constraint(equalTo: quickFilterScrollView.contentLayoutGuide.trailingAnchor),
            quickFilterStack.heightAnchor.constraint(equalTo: quickFilterScrollView.frameLayoutGuide.heightAnchor),

            hairline.leadingAnchor.constraint(equalTo: quickFilterBar.leadingAnchor),
            hairline.trailingAnchor.constraint(equalTo: quickFilterBar.trailingAnchor),
            hairline.bottomAnchor.constraint(equalTo: quickFilterBar.bottomAnchor),
            hairline.heightAnchor.constraint(equalToConstant: 1.0 / max(1.0, UIScreen.main.scale)),
        ])
    }

    private func updateQuickFilterChips(for sourceKind: ViewSourceKind) {
        if quickFilterSourceKind == sourceKind && !availableQuickFilterChips.isEmpty {
            refreshQuickFilterChipStates()
            return
        }
        quickFilterSourceKind = sourceKind
        let chips = host.quickFilterChips(for: sourceKind)
        availableQuickFilterChips = chips
        quickFilterChipButtons.removeAll()
        quickFilterStack.arrangedSubviews.forEach { $0.removeFromSuperview() }

        guard !chips.isEmpty else {
            quickFilterBar.isHidden = true
            quickFilterBarHeightConstraint.constant = 0
            return
        }

        for chip in chips {
            let btn = UIButton(type: .system)
            var cfg = UIButton.Configuration.plain()
            cfg.title = chip.label
            cfg.cornerStyle = .capsule
            cfg.contentInsets = NSDirectionalEdgeInsets(top: 2, leading: 9, bottom: 2, trailing: 9)
            cfg.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
                var attrs = incoming
                attrs.font = .systemFont(ofSize: 11.5, weight: .medium)
                return attrs
            }
            btn.configuration = cfg
            btn.layer.cornerRadius = 10
            btn.layer.cornerCurve = .continuous
            btn.accessibilityIdentifier = "trove.view.quick-filter.\(chip.id)"
            btn.heightAnchor.constraint(equalToConstant: 20).isActive = true
            let chipId = chip.id
            btn.addAction(UIAction { [weak self] _ in
                Task { @MainActor in
                    _ = await self?.toggleQuickFilter(chipId: chipId)
                }
            }, for: .touchUpInside)
            quickFilterChipButtons[chip.id] = btn
            quickFilterStack.addArrangedSubview(btn)
        }
        quickFilterStack.addArrangedSubview(quickFilterClearButton)
        quickFilterStack.addArrangedSubview(quickFilterSaveAsButton)

        quickFilterBar.isHidden = false
        quickFilterBarHeightConstraint.constant = Self.quickFilterBarHeight
        refreshQuickFilterChipStates()
    }

    private func refreshQuickFilterChipStates() {
        let activeSet = Set(activeQuickFilterIds)
        for (chipId, btn) in quickFilterChipButtons {
            let isActive = activeSet.contains(chipId)
            btn.isSelected = isActive
            if var cfg = btn.configuration {
                cfg.baseForegroundColor = isActive ? .tintColor : .secondaryLabel
                cfg.background.backgroundColor = isActive
                    ? UIColor.tintColor.withAlphaComponent(0.16)
                    : .tertiarySystemFill
                cfg.background.strokeColor = isActive
                    ? UIColor.tintColor.withAlphaComponent(0.45)
                    : .clear
                cfg.background.strokeWidth = isActive ? 1.0 : 0.0
                btn.configuration = cfg
            }
        }
        let hasActive = !activeQuickFilterIds.isEmpty
        quickFilterClearButton.isHidden = !hasActive
        quickFilterSaveAsButton.isHidden = !hasActive
        let isReadOnly = (currentSnapshot?.readOnlyCeiling ?? false) || (currentTargetStatus?.readOnlyCeiling ?? false) || host.isReadOnlyEnforced
        quickFilterSaveAsButton.isEnabled = hasActive && !isReadOnly
        quickFilterSaveAsButton.alpha = quickFilterSaveAsButton.isEnabled ? 1.0 : 0.45
    }

    private func buildPhaseBanner() {
        bannersStackView.axis = .vertical
        bannersStackView.spacing = 0
        bannersStackView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(bannersStackView)

        phaseBannerView.alignment = .center
        phaseBannerView.spacing = 8
        phaseBannerView.isLayoutMarginsRelativeArrangement = true
        phaseBannerView.directionalLayoutMargins = .init(top: 6, leading: 10, bottom: 6, trailing: 10)
        phaseBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.12)
        phaseBannerView.isHidden = true
        phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"

        phaseBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        phaseBannerLabel.textColor = .label
        phaseBannerLabel.numberOfLines = 2
        phaseBannerView.addArrangedSubview(phaseBannerLabel)

        phaseRetryButton.setTitle("Retry", for: .normal)
        phaseRetryButton.accessibilityIdentifier = "trove.view.phase-retry"
        phaseRetryButton.addTarget(self, action: #selector(handlePhaseRetry), for: .touchUpInside)
        phaseRetryButton.setContentCompressionResistancePriority(.required, for: .horizontal)
        phaseRetryButton.isHidden = true
        phaseBannerView.addArrangedSubview(phaseRetryButton)

        conflictBannerView.translatesAutoresizingMaskIntoConstraints = false
        conflictBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.14)
        conflictBannerView.isHidden = true
        conflictBannerView.accessibilityIdentifier = "trove.view.conflict-banner"

        conflictBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        conflictBannerLabel.textColor = .systemRed
        conflictBannerLabel.numberOfLines = 2
        conflictBannerLabel.translatesAutoresizingMaskIntoConstraints = false

        conflictReloadButton.setTitle("Reload", for: .normal)
        conflictReloadButton.titleLabel?.font = .systemFont(ofSize: 12, weight: .semibold)
        conflictReloadButton.tintColor = .systemRed
        conflictReloadButton.accessibilityIdentifier = "trove.view.conflict-reload"
        conflictReloadButton.addTarget(self, action: #selector(handleConflictReloadTapped), for: .touchUpInside)
        conflictReloadButton.translatesAutoresizingMaskIntoConstraints = false
        conflictReloadButton.setContentCompressionResistancePriority(.required, for: .horizontal)

        conflictBannerView.addSubview(conflictBannerLabel)
        conflictBannerView.addSubview(conflictReloadButton)
        NSLayoutConstraint.activate([
            conflictBannerLabel.topAnchor.constraint(equalTo: conflictBannerView.topAnchor, constant: 6),
            conflictBannerLabel.bottomAnchor.constraint(equalTo: conflictBannerView.bottomAnchor, constant: -6),
            conflictBannerLabel.leadingAnchor.constraint(equalTo: conflictBannerView.leadingAnchor, constant: 10),
            conflictBannerLabel.trailingAnchor.constraint(lessThanOrEqualTo: conflictReloadButton.leadingAnchor, constant: -8),
            conflictReloadButton.trailingAnchor.constraint(equalTo: conflictBannerView.trailingAnchor, constant: -10),
            conflictReloadButton.centerYAnchor.constraint(equalTo: conflictBannerView.centerYAnchor),
        ])

        bannersStackView.addArrangedSubview(phaseBannerView)
        bannersStackView.addArrangedSubview(conflictBannerView)
    }

    private func buildBodyAndInspector() {
        bodyContainer.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(bodyContainer)

        contentArea.onLayout = { [weak self] in self?.updateContentWidth() }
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
            let resolvedArtifactId: String? = isOrphan ? nil : member.artifactId
            let resolvedBindingId: String? = isOrphan ? nil : member.bindingId
            let canonicalRowId = inspSnap.target?.rowId ?? self.currentSnapshot?.selection ?? member.fileId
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
            Task { @MainActor in
                _ = await self.host.openMediaFromView(
                    tabId: currentTab,
                    viewPaneId: self.paneId,
                    target: openTarget
                )
            }
        }

        inspectorSpace = contentArea.trailingAnchor.constraint(equalTo: bodyContainer.trailingAnchor)
        NSLayoutConstraint.activate([
            contentArea.topAnchor.constraint(equalTo: bodyContainer.topAnchor),
            contentArea.leadingAnchor.constraint(equalTo: bodyContainer.leadingAnchor),
            contentArea.bottomAnchor.constraint(equalTo: bodyContainer.bottomAnchor),

            inspectorContainer.topAnchor.constraint(equalTo: bodyContainer.topAnchor),
            inspectorContainer.widthAnchor.constraint(equalToConstant: Self.inspectorWidth),
            inspectorContainer.trailingAnchor.constraint(equalTo: bodyContainer.trailingAnchor),
            inspectorContainer.bottomAnchor.constraint(equalTo: bodyContainer.bottomAnchor),
            inspectorSpace,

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
                await self.firstPageTask?.value
                if let updated = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .resizeListColumn(fieldKey: fieldKey, width: newWidth)
                ) {
                    // 3A-P1-13: Persist updated column preferences for restart recovery.
                    await self.host.saveListColumnPreferences(from: updated, forViewId: self.viewId)
                }
            }
        }
        stickyHeaderView.onReorderColumn = { [weak self] fromIdx, toIdx in
            guard let self else { return }
            Task { @MainActor in
                await self.firstPageTask?.value
                if let updated = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .reorderListColumn(fromIndex: fromIdx, toIndex: toIdx)
                ) {
                    await self.host.saveListColumnPreferences(from: updated, forViewId: self.viewId)
                }
            }
        }
        listContainer.addSubview(stickyHeaderView)

        let flow = PagedListFlowLayout()
        flow.scrollDirection = .vertical
        flow.minimumLineSpacing = 0
        flow.minimumInteritemSpacing = 0

        listCollectionView = UICollectionView(frame: .zero, collectionViewLayout: flow)
        listCollectionView.translatesAutoresizingMaskIntoConstraints = false
        // Pane constraints own the safe area. UIKit must not adjust a row
        // offset again after the sliding window has compensated for eviction.
        listCollectionView.contentInsetAdjustmentBehavior = .never
        listCollectionView.backgroundColor = .systemBackground
        listCollectionView.register(UICollectionViewCell.self, forCellWithReuseIdentifier: "InvalidViewRow")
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

        // Use one immediate click path. A separate double-tap recognizer can delay or
        // cancel the collection's selection while waiting for the second click.
        listCollectionView.allowsSelection = false
        let tap = UITapGestureRecognizer(target: self, action: #selector(handleListTap(_:)))
        tap.delegate = self
        tap.delaysTouchesBegan = false
        tap.delaysTouchesEnded = false
        tap.cancelsTouchesInView = false
        listCollectionView.addGestureRecognizer(tap)

        stickyHeaderHeightConstraint = stickyHeaderView.heightAnchor.constraint(equalToConstant: Self.stickyHeaderHeight)
        NSLayoutConstraint.activate([
            listContainer.topAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.topAnchor),
            listContainer.leadingAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.leadingAnchor),
            listContainer.trailingAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.trailingAnchor),
            listContainer.bottomAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.bottomAnchor),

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

        // Collapse the always-on top galleryZoomBar strip: host the slider inside the compact toolbar popover
        // to reclaim vertical viewport height while keeping `trove.view.gallery-zoom` accessible.
        galleryZoomBar.isHidden = true
        galleryZoomSlider.minimumValue = 100
        galleryZoomSlider.maximumValue = 260
        galleryZoomSlider.value = Float(galleryTileWidth)
        galleryZoomSlider.accessibilityIdentifier = "trove.view.gallery-zoom"
        galleryZoomSlider.accessibilityLabel = "Gallery tile size"
        galleryZoomSlider.addTarget(self, action: #selector(handleGalleryZoomChanged), for: .valueChanged)

        let flow = UICollectionViewFlowLayout()
        flow.scrollDirection = .vertical
        flow.minimumLineSpacing = 10
        flow.minimumInteritemSpacing = 10
        flow.sectionInset = UIEdgeInsets(top: 10, left: 10, bottom: 10, right: 10)

        galleryCollectionView = UICollectionView(frame: .zero, collectionViewLayout: flow)
        galleryCollectionView.translatesAutoresizingMaskIntoConstraints = false
        galleryCollectionView.contentInsetAdjustmentBehavior = .never
        galleryCollectionView.backgroundColor = .systemBackground
        galleryCollectionView.register(UICollectionViewCell.self, forCellWithReuseIdentifier: "InvalidViewRow")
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
        doubleTap.delaysTouchesEnded = false
        doubleTap.cancelsTouchesInView = false
        galleryCollectionView.addGestureRecognizer(doubleTap)

        NSLayoutConstraint.activate([
            galleryContainer.topAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.topAnchor),
            galleryContainer.leadingAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.leadingAnchor),
            galleryContainer.trailingAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.trailingAnchor),
            galleryContainer.bottomAnchor.constraint(equalTo: contentArea.safeAreaLayoutGuide.bottomAnchor),

            galleryCollectionView.topAnchor.constraint(equalTo: galleryContainer.topAnchor),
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
        bannersStackView.addArrangedSubview(breadcrumbBar)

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
        let breadcrumbHeight = breadcrumbBar.heightAnchor.constraint(equalToConstant: 28)
        breadcrumbHeight.priority = .defaultHigh
        breadcrumbHeight.isActive = true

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

            columnBackButton.leadingAnchor.constraint(equalTo: breadcrumbBar.leadingAnchor, constant: 8),
            columnBackButton.centerYAnchor.constraint(equalTo: breadcrumbBar.centerYAnchor),

            breadcrumbLabel.leadingAnchor.constraint(equalTo: columnBackButton.trailingAnchor, constant: 8),
            breadcrumbLabel.trailingAnchor.constraint(equalTo: breadcrumbBar.trailingAnchor, constant: -8),
            breadcrumbLabel.centerYAnchor.constraint(equalTo: breadcrumbBar.centerYAnchor),

            columnScrollView.topAnchor.constraint(equalTo: columnContainer.topAnchor),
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

            quickFilterBar.topAnchor.constraint(equalTo: toolbarView.bottomAnchor),
            quickFilterBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            quickFilterBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),

            bannersStackView.topAnchor.constraint(equalTo: quickFilterBar.bottomAnchor),
            bannersStackView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            bannersStackView.trailingAnchor.constraint(equalTo: view.trailingAnchor),

            bodyContainer.topAnchor.constraint(equalTo: bannersStackView.bottomAnchor),
            bodyContainer.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            bodyContainer.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            bodyContainer.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    // MARK: - Snapshot Rendering

    // Fit once for the entire resident window, including rows outside the viewport.
    // A divider drag can resize the pane before Rust returns the next column snapshot.
    private func updateListWidths(_ snapshot: ViewSnapshot, resizeVisibleCells: Bool) {
        let layout = snapshot.listColumns
        fittedListWidth = contentArea.bounds.width > 1 ? Double(contentArea.bounds.width) : layout.availableWidth
        let budget = max(1, fittedListWidth - listActionWidth)
        let compact = layout.isCompact || layout.visibleColumns.isEmpty
        let fittedResult = host.fitListColumnsResult(
            columns: layout.visibleColumns,
            paneWidth: fittedListWidth,
            availableWidth: budget
        )
        fittedTitleFieldKeys = Set((fittedResult?.visibleColumns ?? []).filter(\.isTitle).map(\.fieldKey))
        let widths: [Double]
        if compact {
            widths = [budget]
        } else if let fitted = fittedResult, fitted.visibleColumns.count == layout.visibleColumns.count {
            widths = fitted.visibleColumns.map(\.widthPt)
        } else {
            widths = layout.visibleColumns.map { max($0.minWidth, $0.width) }
        }
        stickyHeaderView.configure(
            columns: compact ? [] : layout.visibleColumns,
            widths: compact ? [] : widths,
            activeSortField: snapshot.activeSortField,
            activeSortDirection: snapshot.activeSortDirection
        )
        guard listColumnWidths != widths else { return }
        listColumnWidths = widths
        if resizeVisibleCells {
            for case let cell as CompactListRowCell in listCollectionView.visibleCells {
                cell.updateWidths(widths)
            }
        }
    }

    // Rust stamps every work in a recovered page with the new snapshot version.
    // Keep version availability, identity, presentation and action changes significant.
    private nonisolated static func canRetainListRow(_ old: ViewRow, _ new: ViewRow) -> Bool {
        old.rowId == new.rowId && old.itemId == new.itemId && old.workId == new.workId
            && old.binding == new.binding && old.groupPath == new.groupPath && old.sortKeys == new.sortKeys
            && old.title == new.title && old.subtitle == new.subtitle && old.fields == new.fields
            && old.badges == new.badges && old.mediaRef == new.mediaRef
            && old.availableActions == new.availableActions && old.highlightedMemberIds == new.highlightedMemberIds
            && old.currentRating100 == new.currentRating100 && (old.workVersion == nil) == (new.workVersion == nil)
    }

    private func applyListPage(_ next: ViewSnapshot, sections: [RenderedViewSection]) -> Bool {
        guard let prior = currentSnapshot, prior.layout == .list, next.layout == .list,
              prior.generation == next.generation, prior.search == next.search,
              renderedSections.count == 1, sections.count == 1,
              renderedSections[0].id == sections[0].id,
              renderedSections[0].hasVisibleHeader == sections[0].hasVisibleHeader,
              renderedSections[0].ancestorHeaders == sections[0].ancestorHeaders,
              let list = listCollectionView, list.window != nil, !list.hasUncommittedUpdates,
              let flow = list.collectionViewLayout as? PagedListFlowLayout,
              list.numberOfSections == 1, list.numberOfItems(inSection: 0) == prior.rows.count,
              let first = prior.rows.first, let incoming = next.rows.first
        else { return false }
        let removed = prior.rows.firstIndex { $0.rowId == incoming.rowId } ?? 0
        let inserted = next.rows.firstIndex { $0.rowId == first.rowId } ?? 0
        let kept = min(prior.rows.count - removed, next.rows.count - inserted)
        guard kept > 0, removed == 0 || inserted == 0,
              prior.rows[removed..<(removed + kept)].elementsEqual(
                  next.rows[inserted..<(inserted + kept)], by: Self.canRetainListRow
              ),
              list.indexPathsForVisibleItems.contains(where: { (removed..<(removed + kept)).contains($0.item) })
        else { return false }
        func paths(_ start: Int, _ count: Int) -> [IndexPath] {
            (0..<count).compactMap { (start..<(start + kept)).contains($0) ? nil : IndexPath(item: $0, section: 0) }
        }
        let deletes = paths(removed, prior.rows.count)
        let additions = paths(inserted, next.rows.count)
        if removed != inserted {
            var offset = list.contentOffset
            offset.y += CGFloat(inserted - removed) * Self.compactListRowHeight
            flow.pageOffset = offset
        }
        defer { flow.pageOffset = nil }
        UIView.performWithoutAnimation {
            if deletes.isEmpty && additions.isEmpty {
                currentSnapshot = next
                renderedSections = sections
            } else {
                list.performBatchUpdates {
                    currentSnapshot = next
                    renderedSections = sections
                    list.deleteItems(at: deletes)
                    list.insertItems(at: additions)
                }
            }
            if let header = list.supplementaryView(
                forElementKind: UICollectionView.elementKindSectionHeader, at: IndexPath(item: 0, section: 0)
            ) as? ViewSectionHeaderView {
                header.configure(section: sections[0])
            }
        }
        return true
    }

    private func applyViewSnapshot(_ snapshot: ViewSnapshot) {
        isApplyingSnapshot = true
        defer { isApplyingSnapshot = false }
        let previousSnapshot = currentSnapshot
        let previousLayout = previousSnapshot?.layout
        let previousSearchActive = wasSearchActive
        let enteringSearch = !previousSearchActive && snapshot.search.isActive
        // ExitSearch can publish loading with the old hits before relocation completes.
        let awaitingRelocation = previousSearchActive && !snapshot.search.isActive
            && preSearchViewportAnchor != nil && snapshot.phase == .loading
        let exitingSearch = previousSearchActive && !snapshot.search.isActive && !awaitingRelocation

        // Capture pre-search scroll/column anchors BEFORE replacing rendered contents (A04/A07).
        if enteringSearch {
            if previousLayout == .list {
                if let cap = captureVisibleViewportAnchor(in: listCollectionView) {
                    preSearchViewportAnchor = ViewportAnchorState(firstVisibleRowId: cap.firstVisibleRowId, pixelOffset: cap.pixelOffset)
                } else {
                    preSearchViewportAnchor = lastKnownViewportAnchor ?? host.viewViewportAnchor(sessionId: sessionId)
                }
            } else if previousLayout == .gallery {
                if let cap = captureVisibleViewportAnchor(in: galleryCollectionView) {
                    preSearchViewportAnchor = ViewportAnchorState(firstVisibleRowId: cap.firstVisibleRowId, pixelOffset: cap.pixelOffset)
                } else {
                    preSearchViewportAnchor = lastKnownViewportAnchor ?? host.viewViewportAnchor(sessionId: sessionId)
                }
            } else if previousLayout == .column {
                let (targets, fallbackMap) = captureColumnAnchorRestoreTargets()
                preSearchColumnAnchorTargets = targets
                preSearchColumnFallbackDeltaByKey = fallbackMap
                if !targets.isEmpty {
                    armColumnRestoreTask?.cancel()
                    armColumnRestoreTask = Task { @MainActor [weak self] in
                        guard let self else { return }
                        _ = await self.host.dispatchView(
                            sessionId: self.sessionId,
                            .beginColumnAnchorRestore(targets: targets)
                        )
                    }
                    preSearchColumnAnchorTargets = []
                }
            }
        }
        if previousSearchActive && !snapshot.search.isActive && !preSearchColumnAnchorTargets.isEmpty {
            let targets = preSearchColumnAnchorTargets
            preSearchColumnAnchorTargets = []
            Task { @MainActor [weak self] in
                guard let self else { return }
                _ = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .beginColumnAnchorRestore(targets: targets)
                )
            }
        }
        if let prevLayout = previousLayout, prevLayout == .column, snapshot.layout != .column {
            cancelColumnAnchorRestoreIfNeeded()
        }

        // Even an append with an unchanged first ID may reload grouped sections
        // while Rust still has the previous scroll report.
        let oldFirstRowId = previousSnapshot?.rows.first?.rowId
        let newFirstRowId = snapshot.rows.first?.rowId
        let preserveViewport = previousLayout == snapshot.layout
            && (snapshot.layout == .list || snapshot.layout == .gallery)
            && previousSnapshot?.generation == snapshot.generation
            && previousSearchActive == snapshot.search.isActive
            && oldFirstRowId != nil
            && newFirstRowId != nil
            && (oldFirstRowId != newFirstRowId || snapshot.rows.count > (previousSnapshot?.rows.count ?? 0))
        let preReloadVisibleAnchors: [(rowId: String, savedDelta: CGFloat)]
        if preserveViewport {
            let activeCV = (snapshot.layout == .list) ? listCollectionView! : galleryCollectionView!
            preReloadVisibleAnchors = captureVisibleRowDeltas(in: activeCV)
        } else {
            preReloadVisibleAnchors = []
        }

        // Capture current viewport anchor before layout switches (List <-> Gallery) for continuity (A07).
        if let prevLayout = previousLayout, prevLayout != snapshot.layout {
            if prevLayout == .list, let cap = captureVisibleViewportAnchor(in: listCollectionView) {
                lastKnownViewportAnchor = ViewportAnchorState(firstVisibleRowId: cap.firstVisibleRowId, pixelOffset: cap.pixelOffset)
            } else if prevLayout == .gallery, let cap = captureVisibleViewportAnchor(in: galleryCollectionView) {
                lastKnownViewportAnchor = ViewportAnchorState(firstVisibleRowId: cap.firstVisibleRowId, pixelOffset: cap.pixelOffset)
            }
        }

        let windowChanged = oldFirstRowId != newFirstRowId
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

        if let prevDefVer = previousSnapshot?.definitionVersion,
           let newDefVer = snapshot.definitionVersion,
           prevDefVer != newDefVer
        {
            clearViewConflictBanner()
        }

        // A hidden collection can still lay out its old visible paths at transaction commit.
        // Retire those paths before publishing the next window, then invalidate the incoming
        // counts before any chrome or visibility change can force a synchronous layout.
        if previousLayout != snapshot.layout, let outgoing = activeCollection {
            renderedSections = []
            outgoing.reloadData()
        }
        // A visible-window acknowledgement updates the scroll anchor, not the cells.
        // Keep the existing collection and its presentation layer alive while scrolling.
        let structureChanged = previousLayout != snapshot.layout || windowChanged
            || previousSnapshot?.sections != snapshot.sections
        let rowsChanged = structureChanged || previousSnapshot?.rows != snapshot.rows
        // A menu can outlive a page or even a round trip back to the same row.
        // A version-only refresh leaves the visible action and its target intact.
        let menuRowsChanged = structureChanged || (rowsChanged
            && previousSnapshot?.rows.elementsEqual(snapshot.rows, by: Self.canRetainListRow) != true)
        if menuRowsChanged || previousSnapshot?.generation != snapshot.generation
            || previousSnapshot?.search != snapshot.search || previousSnapshot?.selection != snapshot.selection
            || previousSnapshot?.readOnlyCeiling != snapshot.readOnlyCeiling
            || previousSnapshot?.capabilities != snapshot.capabilities || previousSnapshot?.phase != snapshot.phase
            || previousSnapshot?.readVersion != snapshot.readVersion {
            rowMenuGeneration &+= 1
        }
        let columnsChanged = previousSnapshot?.listColumns != snapshot.listColumns
        let rebuildColumns = columnsChanged && (snapshot.layout != .list
            || previousSnapshot?.listColumns.visibleColumns != snapshot.listColumns.visibleColumns
            || previousSnapshot?.listColumns.isCompact != snapshot.listColumns.isCompact)
        let presentationChanged = rebuildColumns || previousSnapshot?.sourceKind != snapshot.sourceKind
            || previousSnapshot?.readOnlyCeiling != snapshot.readOnlyCeiling
        let sections = rowsChanged ? Self.buildRenderedSections(from: snapshot) : renderedSections
        if previousLayout != snapshot.layout || previousSnapshot?.generation != snapshot.generation {
            listTapStart = nil
            lastListClickRowId = nil
        }
        if snapshot.layout == .list {
            if rowsChanged {
                listActionWidth = CompactListRowCell.actionWidth(for: snapshot.rows)
            }
            if rowsChanged || columnsChanged
                || previousSnapshot?.activeSortField != snapshot.activeSortField
                || previousSnapshot?.activeSortDirection != snapshot.activeSortDirection {
                updateListWidths(snapshot, resizeVisibleCells: !presentationChanged && previousLayout == .list)
            }
        }
        let pagedList = rowsChanged && !exitingSearch && !presentationChanged
            && applyListPage(snapshot, sections: sections)
        if !pagedList {
            currentSnapshot = snapshot
            renderedSections = sections
        }
        if !pagedList && (rowsChanged || presentationChanged) {
            activeCollection?.reloadData()
        } else if previousSnapshot?.selection != snapshot.selection, let collection = activeCollection {
            // Updating a selection does not invalidate column geometry, buttons or thumbnails.
            for cell in collection.visibleCells {
                guard let index = collection.indexPath(for: cell), let row = row(at: index) else { continue }
                let selected = snapshot.selection == row.rowId
                (cell as? CompactListRowCell)?.applySelection(selected)
                (cell as? GalleryTileCell)?.applySelection(selected)
            }
        }

        if previousSnapshot?.readOnlyCeiling != snapshot.readOnlyCeiling {
            refreshConnectionAndTargetBadge()
        }
        if previousSnapshot?.randomOrderRules != snapshot.randomOrderRules {
            configureRerandomizeControl(for: snapshot)
        }
        updateWriteCeilingButtons()
        wasSearchActive = snapshot.search.isActive || awaitingRelocation
        toolbarView.apply(snapshot)
        updateQuickFilterChips(for: snapshot.sourceKind)

        // Propagate D06 batch-member highlights for the selected row to the pane-local Inspector.
        if let selId = snapshot.selection,
           let selectedRow = snapshot.rows.first(where: { $0.rowId == selId })
        {
            inspectorController.highlightedMemberIds = Set(selectedRow.highlightedMemberIds)
        } else {
            inspectorController.highlightedMemberIds = []
        }

        renderPhaseBanner(snapshot)
        renderBreadcrumb(snapshot)

        listContainer.isHidden = snapshot.layout != .list
        galleryContainer.isHidden = snapshot.layout != .gallery
        columnContainer.isHidden = snapshot.layout != .column

        if (previousLayout == .gallery || previousLayout == .list)
            && snapshot.layout != .gallery && snapshot.layout != .list
        {
            withdrawThumbnailViewport()
        }

        var didCompensateSlidingWindow = false
        switch snapshot.layout {
        case .list:
            let showHeader = !snapshot.listColumns.isCompact && snapshot.listColumns.showStickyHeader
            stickyHeaderView.isHidden = !showHeader
            stickyHeaderHeightConstraint.constant = showHeader ? Self.stickyHeaderHeight : 0
            if preserveViewport && (!pagedList || oldFirstRowId != newFirstRowId) {
                didCompensateSlidingWindow = compensateSlidingWindowOffset(
                    in: listCollectionView,
                    previousAnchors: preReloadVisibleAnchors,
                    newRows: snapshot.rows
                )
            }

        case .gallery:
            if preserveViewport {
                didCompensateSlidingWindow = compensateSlidingWindowOffset(
                    in: galleryCollectionView,
                    previousAnchors: preReloadVisibleAnchors,
                    newRows: snapshot.rows
                )
            }

        case .column:
            renderColumns(snapshot: snapshot, restoredAfterSearchExit: exitingSearch)
        }

        // A03/A07: Restore visual scroll anchor + pixel offset after exiting search, switching layouts,
        // or relocating a page — NEVER stomping an exact sliding-window eviction compensation!
        if !didCompensateSlidingWindow, !pagedList, !awaitingRelocation,
           rowsChanged || exitingSearch || previousSnapshot?.generation != snapshot.generation,
           snapshot.layout == .list || snapshot.layout == .gallery,
           !snapshot.rows.isEmpty
        {
            let layoutSwitched = (previousLayout != nil && previousLayout != snapshot.layout)
            let rustAnchor = host.viewViewportAnchor(sessionId: sessionId)
            let targetRowId: String?
            let targetPixelOffset: Double
            if exitingSearch, let saved = preSearchViewportAnchor,
               snapshot.rows.contains(where: { $0.rowId == saved.firstVisibleRowId })
            {
                targetRowId = saved.firstVisibleRowId
                targetPixelOffset = saved.pixelOffset
                preSearchViewportAnchor = nil
            } else if layoutSwitched, let saved = lastKnownViewportAnchor ?? rustAnchor,
                      snapshot.rows.contains(where: { $0.rowId == saved.firstVisibleRowId })
            {
                targetRowId = saved.firstVisibleRowId
                targetPixelOffset = saved.pixelOffset
            } else if let anchorRowId = snapshot.anchor?.rowId {
                targetRowId = anchorRowId
                if let rustAnchor, rustAnchor.firstVisibleRowId == anchorRowId {
                    targetPixelOffset = rustAnchor.pixelOffset
                } else if let known = lastKnownViewportAnchor, known.firstVisibleRowId == anchorRowId {
                    targetPixelOffset = known.pixelOffset
                } else {
                    targetPixelOffset = 0.0
                }
            } else {
                targetRowId = nil
                targetPixelOffset = 0.0
            }

            if let targetRowId {
                let firstId = snapshot.rows.first?.rowId ?? ""
                let anchorKey = "\(snapshot.generation)|\(snapshot.layout.rawValue)|\(firstId)|\(targetRowId)"
                if exitingSearch || layoutSwitched || lastRestoredAnchorKey != anchorKey {
                    lastRestoredAnchorKey = anchorKey
                    let activeCV = (snapshot.layout == .list) ? listCollectionView! : galleryCollectionView!
                    scrollToRowPreservingPixelOffset(
                        rowId: targetRowId,
                        pixelOffset: targetPixelOffset,
                        in: activeCV
                    )
                }
            }
        } else if didCompensateSlidingWindow {
            let firstId = snapshot.rows.first?.rowId ?? ""
            let effectiveRowId = lastKnownViewportAnchor?.firstVisibleRowId ?? snapshot.anchor?.rowId ?? firstId
            lastRestoredAnchorKey = "\(snapshot.generation)|\(snapshot.layout.rawValue)|\(firstId)|\(effectiveRowId)"
        }

        if (snapshot.layout == .gallery || snapshot.layout == .list),
           rowsChanged || previousSnapshot?.generation != snapshot.generation || previousLayout != snapshot.layout
        {
            syncThumbnailViewport()
        }
        // 3A-P1-8: Sync context changes back to Workspace so split clones & restart preserve full context.
        syncContextToWorkspaceIfChanged(snapshot)
        checkLaunchViewport()
    }

    private func configureRerandomizeControl(for snapshot: ViewSnapshot) {
        let rules = snapshot.randomOrderRules
        if rules.count > 1 {
            let actions = rules.map { rule in
                UIAction(
                    title: rule.displayLabel,
                    subtitle: "Seed \(rule.seedFingerprint.prefix(8))",
                    image: UIImage(systemName: "shuffle"),
                    identifier: UIAction.Identifier("trove.view.rerandomize.rule.\(rule.ruleKey)")
                ) { [weak self] _ in
                    guard let self else { return }
                    Task { @MainActor in
                        _ = await self.triggerReRandomize(ruleKey: rule.ruleKey)
                    }
                }
            }
            toolbarView.rerandomizeButton.menu = UIMenu(title: "Re-randomize Layer", children: actions)
            toolbarView.rerandomizeButton.showsMenuAsPrimaryAction = true
        } else {
            toolbarView.rerandomizeButton.menu = nil
            toolbarView.rerandomizeButton.showsMenuAsPrimaryAction = false
        }
    }

    private func handleViewActionFailed(_ failed: ViewActionFailedFact) {
        if failed.error.code == .conflict || failed.error.code == .versionChanged {
            activeViewConflictError = failed.error
            conflictBannerView.isHidden = false
            conflictBannerLabel.text = "View changed concurrently — reload before retrying: \(failed.error.message)"
        }
    }

    private func clearViewConflictBanner() {
        activeViewConflictError = nil
        conflictBannerView.isHidden = true
        conflictBannerLabel.text = nil
    }

    // MARK: - Viewport Anchor, Pixel Offset & Sliding-Window Eviction Compensation (A03/A07/E02)

    private typealias VisibleCell = (indexPath: IndexPath, frame: CGRect)

    private func orderedVisibleCellAttributes(in collectionView: UICollectionView) -> [VisibleCell] {
        // During scrollViewDidScroll the visible cells can still belong to the previous
        // offset. Sample the new bounds once for thumbnails, anchors and pagination.
        let bounds = collectionView.bounds
        guard !bounds.isEmpty,
              let attributes = collectionView.collectionViewLayout.layoutAttributesForElements(in: bounds)
        else { return [] }
        var entries: [VisibleCell] = []
        entries.reserveCapacity(attributes.count)
        for item in attributes where item.representedElementCategory == .cell && item.frame.intersects(bounds) {
            entries.append((item.indexPath, item.frame))
        }
        entries.sort { lhs, rhs in
            if abs(lhs.frame.minY - rhs.frame.minY) > 1.0 {
                return lhs.frame.minY < rhs.frame.minY
            }
            if abs(lhs.frame.minX - rhs.frame.minX) > 1.0 {
                return lhs.frame.minX < rhs.frame.minX
            }
            return lhs.indexPath < rhs.indexPath
        }
        return entries
    }

    private func captureVisibleRowDeltas(in collectionView: UICollectionView) -> [(rowId: String, savedDelta: CGFloat)] {
        let offsetY = collectionView.contentOffset.y
        let entries = orderedVisibleCellAttributes(in: collectionView)
        var result: [(rowId: String, savedDelta: CGFloat)] = []
        for entry in entries where entry.frame.maxY > offsetY + 0.5 {
            if let row = row(at: entry.indexPath) {
                result.append((row.rowId, entry.frame.minY - offsetY))
            }
        }
        if result.isEmpty, let first = entries.first, let row = row(at: first.indexPath) {
            result.append((row.rowId, first.frame.minY - offsetY))
        }
        return result
    }

    private func captureVisibleViewportAnchor(
        in collectionView: UICollectionView, cells: [VisibleCell]? = nil
    ) -> (firstVisibleRowId: String, visibleRowIds: [String], pixelOffset: Double)? {
        let offsetY = collectionView.contentOffset.y
        let entries = cells ?? orderedVisibleCellAttributes(in: collectionView)
        guard !entries.isEmpty else { return nil }

        let intersecting = entries.filter { $0.frame.maxY > offsetY + 0.5 }
        let ordered = intersecting.isEmpty ? entries : intersecting
        let visibleIds = ordered.compactMap { row(at: $0.indexPath)?.rowId }
        guard let firstEntry = ordered.first, let firstRow = row(at: firstEntry.indexPath) else {
            return nil
        }
        let rawOffset = Double(offsetY - firstEntry.frame.minY)
        let safeOffset = rawOffset.isFinite ? rawOffset : 0.0
        return (firstRow.rowId, visibleIds, safeOffset)
    }

    private func reportViewportAnchor(for collectionView: UICollectionView, cells: [VisibleCell]? = nil) {
        guard let captured = captureVisibleViewportAnchor(in: collectionView, cells: cells) else { return }
        lastKnownViewportAnchor = ViewportAnchorState(
            firstVisibleRowId: captured.firstVisibleRowId,
            pixelOffset: captured.pixelOffset
        )
        guard let snapshot = currentSnapshot else { return }
        let report = ViewportReport(
            generation: snapshot.generation, layout: snapshot.layout,
            first: captured.firstVisibleRowId, visible: captured.visibleRowIds, offset: captured.pixelOffset
        )
        // Keep pixel compensation synchronous. Rust receives the latest visible
        // rows, including the trailing scroll position, with one request in flight.
        pendingViewportReport = report
        guard viewportReportTask == nil else { return }
        viewportReportTask = Task { @MainActor [weak self] in
            await self?.firstPageTask?.value
            while !Task.isCancelled {
                guard let self else { return }
                guard let next = self.pendingViewportReport else {
                    self.viewportReportTask = nil
                    return
                }
                self.pendingViewportReport = nil
                guard next != self.lastViewportReport,
                      let snapshot = self.currentSnapshot,
                      snapshot.generation == next.generation, snapshot.layout == next.layout,
                      snapshot.rows.contains(where: { $0.rowId == next.first }) else { continue }
                self.lastViewportReport = next
                _ = await self.host.setViewViewportAnchor(
                    sessionId: self.sessionId, firstVisibleRowId: next.first,
                    visibleRowIds: next.visible, pixelOffset: next.offset
                )
                if !self.focusingSearch {
                    let delay = Task<Void, Never> {
                        try? await Task.sleep(for: .milliseconds(150))
                    }
                    self.viewportReportDelay = delay
                    await delay.value
                    self.viewportReportDelay = nil
                }
            }
        }
    }

    @discardableResult
    private func compensateSlidingWindowOffset(
        in collectionView: UICollectionView,
        previousAnchors: [(rowId: String, savedDelta: CGFloat)],
        newRows: [ViewRow]
    ) -> Bool {
        guard !previousAnchors.isEmpty, !newRows.isEmpty else { return false }
        collectionView.layoutIfNeeded()
        for candidate in previousAnchors {
            guard let newFlatIdx = newRows.firstIndex(where: { $0.rowId == candidate.rowId }),
                  let newIndexPath = indexPathForFlatRowIndex(newFlatIdx),
                  isValidIndexPath(newIndexPath, in: collectionView),
                  let attrs = collectionView.layoutAttributesForItem(at: newIndexPath)
            else { continue }
            let rawTargetY = attrs.frame.minY - candidate.savedDelta
            let maxOffsetY = max(0, collectionView.contentSize.height - collectionView.bounds.height)
            let clampedY = min(max(0, rawTargetY), maxOffsetY)
            isAdjustingScrollOffset = true
            collectionView.setContentOffset(CGPoint(x: collectionView.contentOffset.x, y: clampedY), animated: false)
            collectionView.layoutIfNeeded()
            isAdjustingScrollOffset = false
            let newPixelOffset = Double(clampedY - attrs.frame.minY)
            lastKnownViewportAnchor = ViewportAnchorState(
                firstVisibleRowId: candidate.rowId,
                pixelOffset: newPixelOffset.isFinite ? newPixelOffset : 0.0
            )
            return true
        }
        return false
    }

    private func scrollToRowPreservingPixelOffset(
        rowId: String,
        pixelOffset: Double,
        in collectionView: UICollectionView
    ) {
        guard let rows = currentSnapshot?.rows,
              let idx = rows.firstIndex(where: { $0.rowId == rowId }),
              let indexPath = indexPathForFlatRowIndex(idx),
              isValidIndexPath(indexPath, in: collectionView)
        else { return }
        collectionView.layoutIfNeeded()
        isAdjustingScrollOffset = true
        defer { isAdjustingScrollOffset = false }
        if let attrs = collectionView.layoutAttributesForItem(at: indexPath) {
            let safePx = pixelOffset.isFinite ? CGFloat(pixelOffset) : 0
            let rawTargetY = attrs.frame.minY + safePx
            let maxOffsetY = max(0, collectionView.contentSize.height - collectionView.bounds.height)
            let clampedY = min(max(0, rawTargetY), maxOffsetY)
            collectionView.setContentOffset(CGPoint(x: collectionView.contentOffset.x, y: clampedY), animated: false)
            collectionView.layoutIfNeeded()
        } else {
            collectionView.scrollToItem(at: indexPath, at: .top, animated: false)
        }
    }

    private func captureColumnAnchorRestoreTargets() -> ([ColumnAnchorRestoreTarget], [String: (deltaY: CGFloat, fallbackOffsetY: CGFloat)]) {
        var targets: [ColumnAnchorRestoreTarget] = []
        var fallbacks: [String: (deltaY: CGFloat, fallbackOffsetY: CGFloat)] = [:]
        for colView in columnViews {
            let anchor = colView.captureScrollAnchor()
            let key = Self.rustColumnIdentityKey(for: colView.columnState)
            let offsetPx = Int64(anchor.fallbackOffsetY.rounded())
            targets.append(ColumnAnchorRestoreTarget(
                directoryIdentityKey: key,
                columnIndex: colView.columnState.directoryKey == nil ? UInt64(max(0, colView.columnState.columnIndex)) : nil,
                rowId: anchor.rowId,
                pixelOffsetPx: offsetPx
            ))
            fallbacks[key] = (deltaY: anchor.deltaY, fallbackOffsetY: anchor.fallbackOffsetY)
        }
        return (targets, fallbacks)
    }

    /// Consumes the canonical `directoryIdentityKey` emitted directly by Rust `ColumnState` (P1-6),
    /// falling back to canonical `directoryKey` JSON or `path:<index>:<path>` for synthetic mock columns.
    nonisolated static func rustColumnIdentityKey(for state: ColumnState) -> String {
        if !state.directoryIdentityKey.isEmpty {
            return state.directoryIdentityKey
        }
        if let key = state.directoryKey {
            let encoder = JSONEncoder()
            encoder.outputFormatting = [.sortedKeys]
            if let data = try? encoder.encode(key), let canonical = String(data: data, encoding: .utf8) {
                return "dir:\(state.columnIndex):\(canonical)"
            }
        }
        return "path:\(state.columnIndex):\(state.path.joined(separator: "/"))"
    }

    private func cancelColumnAnchorRestoreIfNeeded() {
        armColumnRestoreTask?.cancel()
        armColumnRestoreTask = nil
        preSearchColumnAnchorTargets = []
        preSearchColumnFallbackDeltaByKey = [:]
        if currentSnapshot?.columnAnchorRestore != nil {
            Task { @MainActor [weak self] in
                guard let self else { return }
                _ = await self.host.dispatchView(sessionId: self.sessionId, .cancelColumnAnchorRestore)
            }
        }
    }

    /// Renders Rust's pre-computed `ViewSnapshot.renderedGroups` verbatim (Sink 6) without
    /// splitting or deduplicating `groupPath` in Swift!
    static func buildRenderedSections(from snapshot: ViewSnapshot) -> [RenderedViewSection] {
        guard !snapshot.rows.isEmpty else { return [] }
        if !snapshot.renderedGroups.isEmpty {
            return snapshot.renderedGroups.compactMap { group in
                let rawStart = Int(clamping: group.flatRowOffset)
                let rawCount = Int(clamping: group.rowCount)
                let start = max(0, min(rawStart, snapshot.rows.count))
                let end = max(start, min(start.addingReportingOverflow(rawCount).overflow ? snapshot.rows.count : start + rawCount, snapshot.rows.count))
                guard end > start else { return nil }
                return RenderedViewSection(
                    id: group.id,
                    ancestorHeaders: group.ancestorHeaders,
                    header: group.header,
                    rows: Array(snapshot.rows[start..<end]),
                    flatRowOffset: start
                )
            }
        }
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
        // The native open context omits the saved search. Never persist its intermediate plain view.
        guard pendingSearchQuery == nil else { return }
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
        let isReadOnly = (currentSnapshot?.readOnlyCeiling ?? false) || (currentTargetStatus?.readOnlyCeiling ?? false) || host.isReadOnlyEnforced
        toolbarView.setReadOnly(isReadOnly)
        refreshQuickFilterChipStates()
    }

    private func showLoadingBanner() {
        phaseBannerView.isHidden = false
        phaseBannerView.backgroundColor = .secondarySystemFill
        phaseBannerLabel.text = "Loading items…"
        phaseRetryButton.isHidden = true
    }

    private func showOpenFailure(canRetry: Bool, message: String = "Couldn’t open this view.") {
        phaseBannerView.isHidden = false
        phaseBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.14)
        let denied = host.isAuthorizationRevoked || host.localLibraryAccessDenied
        phaseBannerLabel.text = denied ? "Permission denied for this view." : message
        phaseRetryButton.isHidden = !canRetry || host.isClosed || denied
    }

    private func canRetryFirstPage(_ snapshot: ViewSnapshot) -> Bool {
        guard snapshot.rows.isEmpty, !host.isClosed, !host.isAuthorizationRevoked else { return false }
        switch snapshot.phase {
        case .stale: return true
        case .disconnected: return snapshot.lastRefreshError?.retryable ?? true
        case let .error(error): return error.retryable
        default: return false
        }
    }

    @objc private func handlePhaseRetry() {
        guard firstPageTask == nil, !phaseRetryButton.isHidden, !host.isClosed, !host.isAuthorizationRevoked else { return }
        guard let snapshot = currentSnapshot, snapshot.phase != .idle else {
            openSession()
            return
        }
        guard canRetryFirstPage(snapshot) else { return }
        firstPageTask = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.firstPageTask = nil }
            guard let current = self.currentSnapshot, current.generation == snapshot.generation,
                  current.phase == snapshot.phase, self.canRetryFirstPage(current) else { return }
            if let query = self.pendingSearchQuery, !current.search.isActive || current.search.queryText != query {
                await self.restorePendingSearch()
            } else {
                self.pendingSearchQuery = nil
                _ = await self.host.dispatchView(sessionId: self.sessionId, .applyRefresh)
            }
        }
    }

    private func renderPhaseBanner(_ snapshot: ViewSnapshot) {
        phaseRetryButton.isHidden = !canRetryFirstPage(snapshot)
        phaseBannerView.accessibilityIdentifier = "trove.view.phase-banner"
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
            phaseBannerLabel.text = snapshot.rows.isEmpty ? "Disconnected." : "Disconnected — showing cached results."
        case .stale:
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemYellow.withAlphaComponent(0.16)
            phaseBannerLabel.text = snapshot.rows.isEmpty
                ? "The library changed while loading this view."
                : "View is stale — tap Refresh to reload."
        case let .error(err):
            phaseBannerView.isHidden = false
            phaseBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.14)
            switch err.code {
            case .closed where host.localLibraryAccessDenied:
                phaseBannerLabel.text = "Permission denied for this view."
            case .closed where host.canReconnectLocalService:
                phaseBannerLabel.text = UiHostError.localLibraryDisconnected.localizedDescription
            case .deadlineExceeded: phaseBannerLabel.text = "Loading items timed out."
            case .notFound where snapshot.sourceKind == .directory:
                phaseBannerLabel.text = "This folder is unavailable. Check the mounted view."
            default: phaseBannerLabel.text = "Couldn’t load items."
            }
        case .idle, .loading, .ready, .closed:
            if snapshot.search.isActive && snapshot.search.readiness == .preparing {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemBlue.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Building search index…"
            } else if snapshot.search.isActive && snapshot.search.readiness == .catchingUp {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemTeal.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Search index catching up…"
            } else if let batchCtx = snapshot.batchContext, batchCtx.hasPendingSync {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
                phaseBannerLabel.text = "Pending Sync: \(batchCtx.pendingSyncFileIds.count) newly imported file(s) awaiting sync."
                phaseBannerView.accessibilityIdentifier = "trove.view.batch-pending-sync"
            } else if let error = snapshot.mediaError {
                phaseBannerView.isHidden = false
                phaseBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
                phaseBannerLabel.text = error.code == .versionChanged
                    ? "The library changed. Refresh this view and open the item again."
                    : "Couldn’t open this item. Check that the file is available."
            } else if snapshot.rows.isEmpty && (snapshot.phase == .idle || snapshot.phase == .loading) {
                showLoadingBanner()
            } else {
                phaseBannerView.isHidden = true
            }
        }
    }

    /// Resolves the effective `ColumnNavigatorSnapshot` for Column mode, rendering projected active search
    /// results cleanly when `snapshot.search.isActive` and restoring directory columns on search exit (A02/A04/A07).
    private func effectiveColumnNavigator(for snapshot: ViewSnapshot) -> ColumnNavigatorSnapshot? {
        if snapshot.search.isActive {
            if let nav = snapshot.columnNavigator,
               nav.columns.count == 1,
               nav.columns[0].title.hasPrefix("Search:")
            {
                return nav
            }
            let searchCol = ColumnState(
                columnIndex: 0,
                title: "Search: \(snapshot.search.queryText)",
                path: [],
                directoryKey: nil,
                generation: snapshot.generation,
                rows: snapshot.rows,
                selection: snapshot.selection,
                cursor: nil,
                hasMore: snapshot.hasNext,
                prevCursor: nil,
                hasPrev: snapshot.hasPrevious,
                windowStartIndex: 0,
                residentPageCount: snapshot.residentPageCount,
                anchor: snapshot.anchor,
                loading: snapshot.phase == .loading
            )
            let leaf = snapshot.selection.flatMap { sel in
                snapshot.rows.first(where: { $0.rowId == sel && $0.binding?.isDirectory != true })
            }
            return ColumnNavigatorSnapshot(
                breadcrumbCollapsedAncestors: [],
                visibleColumnIndices: [0],
                columns: [searchCol],
                inspectorFile: leaf
            )
        }
        return snapshot.columnNavigator
    }

    private func canGoBack(in snapshot: ViewSnapshot) -> Bool {
        !snapshot.search.isActive && (snapshot.columnNavigator?.columns.count ?? 0) > 1
    }

    private func renderBreadcrumb(_ snapshot: ViewSnapshot) {
        if snapshot.search.isActive && snapshot.layout == .column {
            breadcrumbBar.isHidden = false
            columnBackButton.isHidden = true
            breadcrumbLabel.text = "Search: \(snapshot.search.queryText)"
        } else if canGoBack(in: snapshot), let nav = snapshot.columnNavigator {
            breadcrumbBar.isHidden = false
            columnBackButton.isHidden = false
            breadcrumbLabel.text = snapshot.layout == .column && !nav.breadcrumbCollapsedAncestors.isEmpty
                ? "… / " + nav.breadcrumbCollapsedAncestors.joined(separator: " / ")
                : nav.columns.map(\.title).joined(separator: " / ")
        } else {
            breadcrumbBar.isHidden = true
        }
    }

    /// Incrementally reconciles `DirectoryColumnView`s (A02/A04/A07/E02):
    /// Preserves existing column instances, selection, and `UITableView` scroll anchors in place;
    /// removes ONLY the changed column and its descendants when a parent directory selection changes;
    /// wires bidirectional `ColumnRequestPage` / `ColumnRequestPrevPage` paging; and restores saved
    /// directory column scroll anchors upon exiting active search!
    private func renderColumns(snapshot: ViewSnapshot, restoredAfterSearchExit: Bool = false) {
        guard let navigator = effectiveColumnNavigator(for: snapshot) else {
            columnStackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
            columnViews.removeAll()
            breadcrumbBar.isHidden = true
            return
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

        // Find the longest prefix of matching directories.
        var prefixCount = 0
        while prefixCount < columnViews.count && prefixCount < desiredStates.count {
            let existing = columnViews[prefixCount]
            let incoming = desiredStates[prefixCount]
            if existing.directoryIdentityKey == DirectoryColumnIdentity(incoming) {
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
                self?.selectColumnRow(row, in: colIndex)
            }
            colView.onUserScrolled = { [weak self] in
                guard let self, self.currentSnapshot?.search.isActive != true else { return }
                self.cancelColumnAnchorRestoreIfNeeded()
            }
            colView.onOpenRow = { [weak self] row in
                self?.openRow(row)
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
            colView.onRequestPrev = { [weak self] colIndex in
                guard let self else { return }
                Task { @MainActor in
                    _ = await self.host.dispatchView(
                        sessionId: self.sessionId,
                        .columnRequestPrevPage(columnIndex: colIndex)
                    )
                }
            }
            columnViews.append(colView)
            columnStackView.addArrangedSubview(colView)
        }

        if !snapshot.search.isActive, let restore = snapshot.columnAnchorRestore {
            applyReadyColumnAnchors(restore)
        }

        if let leaf = navigator.inspectorFile {
            columnLeafLabel.text = "\(leaf.title)\n\(leaf.subtitle ?? "")"
            columnStackView.addArrangedSubview(columnLeafCard)
        }
    }

    /// Applies Rust-resolved `ReadyColumnAnchor`s verbatim without Swift continuation polling (Sink 7).
    private func applyReadyColumnAnchors(_ restore: ColumnAnchorRestoreSnapshot) {
        guard !restore.readyAnchors.isEmpty else { return }
        columnStackView.layoutIfNeeded()
        var acknowledgedColumns: [Int] = []
        for ready in restore.readyAnchors {
            let colIdx = Int(ready.columnIndex)
            guard let colView = columnViews.first(where: { $0.columnState.columnIndex == colIdx }),
                  Self.rustColumnIdentityKey(for: colView.columnState) == ready.directoryIdentityKey
            else {
                continue
            }
            let savedFallback = preSearchColumnFallbackDeltaByKey[ready.directoryIdentityKey]
            let deltaY = savedFallback?.deltaY ?? 0
            let fallbackY = savedFallback?.fallbackOffsetY ?? CGFloat(ready.pixelOffsetPx)
            colView.restoreScrollAnchor((rowId: ready.rowId, deltaY: deltaY, fallbackOffsetY: fallbackY))
            acknowledgedColumns.append(colIdx)
        }
        if restore.pendingCount == 0 {
            preSearchColumnFallbackDeltaByKey = [:]
        }
        for colIdx in acknowledgedColumns {
            Task { @MainActor [weak self] in
                guard let self else { return }
                _ = await self.host.dispatchView(
                    sessionId: self.sessionId,
                    .acknowledgeColumnAnchorApplied(columnIndex: colIdx)
                )
            }
        }
    }

    private func applyConnectionSnapshot(_ snapshot: ConnectionSnapshot) {
        if currentConnection?.phase != snapshot.phase || currentConnection?.routeGeneration != snapshot.routeGeneration {
            rowMenuGeneration &+= 1
        }
        currentConnection = snapshot
        if snapshot.phase == .unauthorized, currentSnapshot == nil {
            showOpenFailure(canRetry: false, message: "Permission denied for this view.")
        }
        refreshConnectionAndTargetBadge()
    }

    private func refreshConnectionAndTargetBadge() {
        toolbarView.apply(LibraryConnectionStatus(
            target: currentTargetStatus, connection: currentConnection,
            viewReadOnly: currentSnapshot?.readOnlyCeiling == true
        ))
    }

    private func updateInspectorVisibility() {
        guard let inspectorSpace else { return }
        let fitsBesideContent = view.bounds.width >= 660 && !currentDegradation.collapsedSearchAndSecondaryTools
        let show = inspectorVisibilityOverride ?? fitsBesideContent
        inspectorContainer.isHidden = !show
        // A manually opened inspector overlays a narrow pane without shrinking its list to zero.
        inspectorSpace.constant = show && fitsBesideContent ? -Self.inspectorWidth : 0
        toolbarView.inspectorToggleButton.accessibilityValue = show ? "Shown" : "Hidden"
    }

    // MARK: - Thumbnail Viewport Sync (List + Gallery)

    private func firstVisibleGalleryRowId() -> String? {
        guard !renderedSections.isEmpty else { return nil }
        let sorted = galleryCollectionView.indexPathsForVisibleItems.sorted()
        guard let first = sorted.first, let row = row(at: first) else { return nil }
        return row.rowId
    }

    private func visibleRowIndices(_ cells: [VisibleCell]) -> [Int] {
        cells.compactMap { flatIndex(for: $0.indexPath) }.sorted()
    }

    private func syncThumbnailViewport(scrolledIndices: [Int]? = nil) {
        guard let snapshot = currentSnapshot,
              snapshot.layout == .gallery || snapshot.layout == .list
        else { return }
        let rows = snapshot.rows
        guard !rows.isEmpty else {
            withdrawThumbnailViewport()
            return
        }

        let targetCollection: UICollectionView = (snapshot.layout == .list) ? listCollectionView : galleryCollectionView
        let requestWidth: CGFloat = (snapshot.layout == .list) ? 96 : galleryTileWidth

        let indices = scrolledIndices ?? visibleRowIndices(orderedVisibleCellAttributes(in: targetCollection))
        let visibleRange = indices.isEmpty ? Array(0..<min(rows.count, 16)) : indices

        // A new snapshot or zoom may change versions or tiers even at identical indices.
        if scrolledIndices != nil, lastThumbnailIndices == visibleRange { return }
        lastThumbnailIndices = visibleRange
        let visibleRequests = visibleRange.compactMap { idx -> ThumbnailRequest? in
            guard rows.indices.contains(idx) else { return nil }
            return Self.thumbnailRequest(for: rows[idx], tileWidth: requestWidth)
        }

        let next = min((visibleRange.last ?? 0) + 1, rows.count)
        let prefetchRequests = rows.dropFirst(next).prefix(12).compactMap {
            Self.thumbnailRequest(for: $0, tileWidth: requestWidth)
        }

        // An empty slice retires the previous viewport in Rust.
        thumbnailViewportGeneration &+= 1
        let generation = thumbnailViewportGeneration
        let paneId = self.paneId
        Task { @MainActor [weak self] in
            guard let self, self.thumbnailViewportGeneration == generation else { return }
            await self.host.updateGalleryThumbnailViewport(
                paneId: paneId,
                visible: visibleRequests,
                prefetch: prefetchRequests
            )
        }
    }

    private func withdrawThumbnailViewport() {
        lastThumbnailIndices = nil
        thumbnailViewportGeneration &+= 1
        let generation = thumbnailViewportGeneration
        let paneId = self.paneId
        Task { @MainActor [weak self] in
            guard let self, self.thumbnailViewportGeneration == generation else { return }
            await self.host.clearGalleryThumbnailViewport(paneId: paneId)
        }
    }

    private func applyDecodedThumbnail(key: ThumbnailKey, image: UIImage?) {
        if currentSnapshot?.layout == .gallery {
            for cell in galleryCollectionView.visibleCells {
                if let tile = cell as? GalleryTileCell, tile.currentThumbnailKey == key {
                    tile.applyThumbnailImage(image)
                }
            }
        } else if currentSnapshot?.layout == .list {
            for cell in listCollectionView.visibleCells {
                if let rowCell = cell as? CompactListRowCell, rowCell.currentThumbnailKey == key {
                    rowCell.applyThumbnailImage(image)
                }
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

    private func selectRowForInspector(_ row: ViewRow, intent: ViewIntent? = nil) {
        rowMenuGeneration &+= 1
        if row.binding?.isDirectory == true {
            // Directory keys are navigation targets, not item IDs for the inspector.
            dispatchViewIntent(intent ?? .select(rowId: row.rowId))
            Task { @MainActor [weak self] in
                guard let self else { return }
                _ = await self.host.dispatchInspector(paneId: self.paneId, .clear)
            }
            return
        }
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
        pendingRowSelections += 1
        Task { @MainActor in
            defer { pendingRowSelections -= 1 }
            _ = await host.dispatchView(sessionId: sessionId, intent ?? .select(rowId: row.rowId))
            _ = await host.dispatchWorkspace(.singleClickRow(tabId: currentTab, paneId: paneId, selection: selection))
            _ = await host.dispatchInspector(paneId: paneId, .select(target: target))
        }
    }

    private func switchLayout(_ layout: ViewLayout) {
        rowMenuGeneration &+= 1
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .setLayout(layout: layout))
        }
    }

    // MARK: - Target-Action Handlers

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
        guard (currentSnapshot?.randomOrderRules.count ?? 0) <= 1 else {
            // Multi-layer views present the explicit UIMenu via `showsMenuAsPrimaryAction = true`.
            return
        }
        Task { @MainActor in
            _ = await triggerRerandomize()
        }
    }

    @objc private func handleConflictReloadTapped() {
        Task { @MainActor [weak self] in
            _ = await self?.triggerConflictReload()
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

    @objc private func handleRefreshPillTapped() {
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .applyRefresh)
        }
    }

    @objc private func handleInspectorToggleTapped() {
        toggleInspectorVisibility()
    }

    @objc private func handleClearQuickFiltersTapped() {
        Task { @MainActor in
            _ = await clearQuickFilters()
        }
    }

    @objc private func handleSaveFilteredViewAsTapped() {
        Task { @MainActor in
            _ = await triggerSaveFilteredViewAs()
        }
    }

    @objc private func handleGalleryZoomChanged() {
        setGalleryTileWidth(CGFloat(galleryZoomSlider.value))
    }

    @objc private func handleColumnBackTapped() {
        cancelColumnAnchorRestoreIfNeeded()
        Task { @MainActor in
            _ = await host.dispatchView(sessionId: sessionId, .columnBack)
        }
    }

    func beginListTap(on hit: UIView?, count: Int) -> Bool {
        listTapStart = nil
        defer { if listTapStart == nil { lastListClickRowId = nil } }
        guard activeCollection === listCollectionView else { return false }
        var current = hit
        while let view = current {
            if view is UIControl { return false }
            if let cell = view as? CompactListRowCell,
               let path = listCollectionView.indexPath(for: cell),
               let row = row(at: path) {
                listTapStart = (row.rowId, count)
                return true
            }
            current = view.superview
        }
        return false
    }

    @objc private func handleListTap(_ gesture: UITapGestureRecognizer) {
        finishListTap(at: gesture.location(in: listCollectionView))
    }

    func finishListTap(at point: CGPoint) {
        defer { listTapStart = nil }
        guard let start = listTapStart, activeCollection === listCollectionView,
              let path = listCollectionView.indexPathForItem(at: point),
              let row = row(at: path), row.rowId == start.rowId else { return }
        if start.count == 2, lastListClickRowId == row.rowId {
            lastListClickRowId = nil
            openRow(row)
        } else {
            lastListClickRowId = row.rowId
            selectRowForInspector(row)
            if toolbarView.searchField.isFirstResponder {
                toolbarView.searchField.resignFirstResponder()
            }
        }
    }

    @objc private func handleGalleryDoubleTap(_ gesture: UITapGestureRecognizer) {
        let pt = gesture.location(in: galleryCollectionView)
        guard let indexPath = galleryCollectionView.indexPathForItem(at: pt),
              let row = row(at: indexPath)
        else { return }
        openRow(row)
    }
}

extension ViewPaneViewController: UIGestureRecognizerDelegate {
    func gestureRecognizer(_ gestureRecognizer: UIGestureRecognizer, shouldReceive touch: UITouch) -> Bool {
        beginListTap(on: touch.view, count: touch.tapCount)
    }
}

// MARK: - UITextFieldDelegate (IME-Safe Search)

extension ViewPaneViewController: UITextFieldDelegate {
    func textFieldShouldReturn(_ textField: UITextField) -> Bool {
        guard textField.markedTextRange == nil else { return false }
        rowMenuGeneration &+= 1
        searchDebounceTask?.cancel()
        let text = textField.text ?? ""
        dispatchedSearchTexts.append(text)
        // Rust queries on every update (including an explicit retry) and clears on blank input.
        dispatchViewIntent(.updateSearchText(text: text))
        return true
    }

    func textFieldDidEndEditing(_ textField: UITextField) {
        // Ordinary blur preserves the query. An explicit exit owns its own collapse.
        guard !resigningForSearchExit, currentSnapshot?.search.inputExpanded == true else { return }
        dispatchViewIntent(.collapseSearchInput)
    }
}

// MARK: - UICollectionViewDataSource & DelegateFlowLayout (List + Gallery)

extension ViewPaneViewController: UICollectionViewDataSource, UICollectionViewDelegateFlowLayout {
    func numberOfSections(in collectionView: UICollectionView) -> Int {
        collectionView === activeCollection ? renderedSections.count : 0
    }

    func collectionView(_ collectionView: UICollectionView, numberOfItemsInSection section: Int) -> Int {
        guard collectionView === activeCollection, renderedSections.indices.contains(section) else { return 0 }
        return renderedSections[section].rows.count
    }

    func collectionView(_ collectionView: UICollectionView, cellForItemAt indexPath: IndexPath) -> UICollectionViewCell {
        guard collectionView === activeCollection, let snapshot = currentSnapshot, let row = row(at: indexPath) else {
            staleCollectionRequestCount += 1
            Logger().fault("Collection requested a stale row at section \(indexPath.section), item \(indexPath.item)")
            let cell = collectionView.dequeueReusableCell(withReuseIdentifier: "InvalidViewRow", for: indexPath)
            var content = UIListContentConfiguration.cell()
            content.text = "Row unavailable — refresh the view."
            cell.contentConfiguration = content
            cell.accessibilityIdentifier = "trove.view.invalid-row"
            return cell
        }
        let isSelected = snapshot.selection == row.rowId

        if collectionView === listCollectionView {
            let cell = collectionView.dequeueReusableCell(
                withReuseIdentifier: CompactListRowCell.reuseId,
                for: indexPath
            ) as! CompactListRowCell
            let isReadOnly = snapshot.readOnlyCeiling || (currentTargetStatus?.readOnlyCeiling ?? false) || host.isReadOnlyEnforced
            let thumbKey = Self.thumbnailRequest(for: row, tileWidth: 96)?.key
            let decoded = thumbKey.flatMap { host.decodedThumbnail(for: $0) }
            cell.configure(
                row: row,
                sourceKind: snapshot.sourceKind,
                columnsLayout: snapshot.listColumns,
                widths: listColumnWidths,
                titleFieldKeys: fittedTitleFieldKeys,
                selected: isSelected,
                canRateView: snapshot.capabilities.canRate,
                isReadOnlyCeiling: isReadOnly,
                thumbnailKey: thumbKey,
                thumbnailImage: decoded,
                onTriggerRowAction: { [weak self, presented = RowActionTarget(row)] rowId, action, payloadJson in
                    Task { @MainActor in
                        // A retained button owns an identity, never a stale page version or index path.
                        guard let self, let current = self.currentSnapshot,
                              !current.readOnlyCeiling, self.currentTargetStatus?.readOnlyCeiling != true,
                              let target = current.rows.first(where: { $0.rowId == rowId }),
                              RowActionTarget(target) == presented,
                              target.availableActions.contains(action), action.enabled else { return }
                        _ = await self.triggerRowAction(target: presented, actionKey: action.key, payloadJson: payloadJson)
                    }
                },
                onInlineRate: { [weak self, frozenRow = row] stars in
                    Task { @MainActor in
                        _ = await self?.performInlineRowRating(row: frozenRow, stars: stars)
                    }
                }
            )
            return cell
        } else {
            let cell = collectionView.dequeueReusableCell(
                withReuseIdentifier: GalleryTileCell.reuseId,
                for: indexPath
            ) as! GalleryTileCell
            let isReadOnly = snapshot.readOnlyCeiling || (currentTargetStatus?.readOnlyCeiling ?? false) || host.isReadOnlyEnforced
            let thumbKey = Self.thumbnailRequest(for: row, tileWidth: galleryTileWidth)?.key
            let decoded = thumbKey.flatMap { host.decodedThumbnail(for: $0) }
            let ratingBadgeText = row.effectiveRating100.map { host.formatRating100Label($0) }
            cell.configure(
                row: row,
                selected: isSelected,
                canRateView: snapshot.capabilities.canRate,
                isReadOnlyCeiling: isReadOnly,
                ratingBadgeText: ratingBadgeText,
                thumbnailKey: thumbKey,
                thumbnailImage: decoded,
                onInlineRate: { [weak self, frozenRow = row] stars in
                    Task { @MainActor in
                        _ = await self?.performInlineRowRating(row: frozenRow, stars: stars)
                    }
                }
            )
            return cell
        }
    }

    func collectionView(
        _ collectionView: UICollectionView,
        viewForSupplementaryElementOfKind kind: String,
        at indexPath: IndexPath
    ) -> UICollectionReusableView {
        let header = collectionView.dequeueReusableSupplementaryView(
            ofKind: kind,
            withReuseIdentifier: ViewSectionHeaderView.reuseId,
            for: indexPath
        ) as! ViewSectionHeaderView
        guard collectionView === activeCollection, renderedSections.indices.contains(indexPath.section) else {
            staleCollectionRequestCount += 1
            Logger().fault("Collection requested a stale header at section \(indexPath.section)")
            header.showInvalidSection()
            return header
        }
        header.configure(section: renderedSections[indexPath.section])
        return header
    }

    func collectionView(
        _ collectionView: UICollectionView,
        layout collectionViewLayout: UICollectionViewLayout,
        referenceSizeForHeaderInSection section: Int
    ) -> CGSize {
        guard collectionView === activeCollection, renderedSections.indices.contains(section) else { return .zero }
        let sec = renderedSections[section]
        guard sec.hasVisibleHeader else { return .zero }
        let height: CGFloat = (!sec.ancestorHeaders.isEmpty && sec.header != nil) ? 48.0 : 28.0
        return CGSize(width: max(1, collectionView.bounds.width), height: height)
    }

    func collectionView(_ collectionView: UICollectionView, willDisplay cell: UICollectionViewCell, forItemAt indexPath: IndexPath) {
        checkLaunchViewport()
        // Prefetched cells can miss a divider drag or a page changing the action budget.
        if collectionView === listCollectionView {
            (cell as? CompactListRowCell)?.updateWidths(listColumnWidths)
        }
    }

    func collectionView(
        _ collectionView: UICollectionView,
        contextMenuConfigurationForItemsAt indexPaths: [IndexPath],
        point: CGPoint
    ) -> UIContextMenuConfiguration? {
        guard indexPaths.count == 1, let path = indexPaths.first,
              let menu = rowContextMenu(in: collectionView, at: path) else { return nil }
        let generation = rowMenuGeneration
        return UIContextMenuConfiguration(actionProvider: { [weak self] _ in
            self?.rowMenuGeneration == generation ? menu : nil
        })
    }

    func rowContextMenu(in collectionView: UICollectionView, at path: IndexPath) -> UIMenu? {
        guard collectionView === activeCollection, !isApplyingSnapshot,
              !host.isClosed, !host.isAuthorizationRevoked,
              let snapshot = currentSnapshot, snapshot.phase == .ready,
              let target = row(at: path) else { return nil }
        rowMenuGeneration &+= 1
        let generation = rowMenuGeneration
        let currentPane: @MainActor () -> ViewPaneViewController? = { [weak self, weak collectionView] in
            guard let self, let collectionView, self.rowMenuGeneration == generation,
                  !self.host.isClosed, !self.host.isAuthorizationRevoked,
                  self.activeCollection === collectionView, let current = self.row(at: path),
                  Self.canRetainListRow(current, target) else { return nil }
            return self
        }

        let actions = target.availableActions.filter { $0.scope == .row && $0.enabled }
        var items: [UIMenuElement] = []
        let canOpen = actions.contains { $0.key == "item.open" }
        let canPreview = actions.contains { $0.key == "item.preview" }
        if canOpen || canPreview {
            items.append(UIAction(
                title: canOpen ? "Open" : "Preview",
                image: UIImage(systemName: canOpen ? "play.rectangle" : "eye")
            ) { _ in
                currentPane()?.openRow(target)
            })
        }
        if (canOpen || canPreview) && target.binding?.isDirectory != true {
            items.append(UIAction(
                title: "Open in Split Pane",
                image: UIImage(systemName: "rectangle.split.2x1")
            ) { _ in
                Task { @MainActor in
                    guard let pane = currentPane() else { return }
                    if let media = target.mediaRef {
                        let openTarget = MediaOpenTarget(
                            sessionId: pane.sessionId,
                            queryGeneration: pane.currentSnapshot?.generation ?? 1,
                            rowId: target.rowId,
                            title: target.title,
                            workId: target.workId,
                            artifactId: target.binding?.artifactId,
                            bindingId: target.binding?.bindingId,
                            fileId: media.fileId,
                            expectedHash: media.expectedHash,
                            expectedSize: media.expectedSize,
                            aliasOccurrence: nil,
                            mediaKind: media.mediaKind
                        )
                        _ = await pane.host.openMediaFromView(
                            tabId: pane.resolvedTabId,
                            viewPaneId: pane.paneId,
                            target: openTarget
                        )
                    } else {
                        _ = await pane.host.dispatchView(
                            sessionId: pane.sessionId, .openMedia(rowId: target.rowId, memberIndex: nil)
                        )
                    }
                }
            })
        }
        items.append(UIAction(
            title: "Show in Inspector",
            image: UIImage(systemName: "sidebar.right")
        ) { _ in
            guard let pane = currentPane() else { return }
            pane.inspectorVisibilityOverride = true
            pane.updateInspectorVisibility()
            pane.selectRowForInspector(target)
        })

        if snapshot.capabilities.canRate, !snapshot.readOnlyCeiling,
           currentTargetStatus?.readOnlyCeiling != true, target.workId != nil {
            let hasClearAction = target.availableActions.contains {
                $0.scope == .row && ($0.key == "work.clearRating" || $0.key == "work.clear_rating")
            }
            for action in actions {
                let send: (String?) -> Void = { payload in
                    Task { @MainActor in
                        guard let pane = currentPane(), pane.currentSnapshot?.capabilities.canRate == true,
                              pane.currentSnapshot?.readOnlyCeiling == false,
                              pane.currentTargetStatus?.readOnlyCeiling != true else { return }
                        _ = await pane.triggerRowAction(
                            target: RowActionTarget(target), actionKey: action.key, payloadJson: payload
                        )
                    }
                }
                let input = action.input?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
                if let menu = CompactListRowCell.ratingMenu(
                    for: action.key, input: input, includeClear: !hasClearAction, send: send
                ) {
                    items.append(menu)
                } else if action.key == "work.clearRating" || action.key == "work.clear_rating" {
                    items.append(UIAction(title: "Clear Rating", attributes: .destructive) { _ in
                        send(input.isEmpty ? #"{"clear":true}"# : nil)
                    })
                } else if (action.key == "work.rate" || action.key == "rate_work"),
                          let stars = Int(input), (1...5).contains(stars) {
                    items.append(UIAction(title: "Rate \(stars) ★") { _ in send(nil) })
                }
            }
        }
        return UIMenu(children: items)
    }

    func collectionView(_ collectionView: UICollectionView, didSelectItemAt indexPath: IndexPath) {
        guard collectionView === galleryCollectionView, collectionView === activeCollection,
              let row = row(at: indexPath) else { return }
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
        guard !isApplyingSnapshot, !isAdjustingScrollOffset, let snapshot = currentSnapshot,
              let collection = scrollView as? UICollectionView,
              (collection === galleryCollectionView && snapshot.layout == .gallery)
                || (collection === listCollectionView && snapshot.layout == .list) else { return }
        let cells = orderedVisibleCellAttributes(in: collection)
        let indices = visibleRowIndices(cells)
        syncThumbnailViewport(scrolledIndices: indices)
        reportViewportAnchor(for: collection, cells: cells)
        triggerDirectionalPaginationIfNeeded(for: collection, snapshot: snapshot, indices: indices)
    }

    /// 3A-P1-1 & A03/A07/G01: Trigger directional next/previous page fetches when scrolling near boundaries.
    /// Uses `(generation, direction, firstRowId, lastRowId)` boundary cursors — NEVER `rows.count` —
    /// so the 3-page sliding window (e.g. steady 192 rows on page 4 -> 5 -> 6+) keeps paginating cleanly!
    private func triggerDirectionalPaginationIfNeeded(
        for collectionView: UICollectionView,
        snapshot: ViewSnapshot, indices: [Int]? = nil
    ) {
        guard snapshot.phase != .loading, !snapshot.rows.isEmpty else { return }
        let firstId = snapshot.rows.first?.rowId ?? ""
        let lastId = snapshot.rows.last?.rowId ?? ""
        let nextKey = "\(snapshot.generation)|next|\(firstId)|\(lastId)"
        let prevKey = "\(snapshot.generation)|prev|\(firstId)|\(lastId)"

        let visible = indices ?? visibleRowIndices(orderedVisibleCellAttributes(in: collectionView))
        let maxVisible = visible.last ?? 0
        let minVisible = visible.first ?? 0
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
        widths: [Double],
        activeSortField: String? = nil,
        activeSortDirection: OrderDirection? = nil
    ) {
        if self.columns == columns, self.activeSortField == activeSortField,
           self.activeSortDirection == activeSortDirection {
            guard renderedColumnWidths != widths else { return }
            renderedColumnWidths = widths
            for (item, width) in zip(columnViews, widths) {
                item.widthConstraint.constant = width
            }
            return
        }
        self.columns = columns
        self.activeSortField = activeSortField
        self.activeSortDirection = activeSortDirection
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
        lazy var widthConstraint = widthAnchor.constraint(equalToConstant: 0)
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

            let separator = UIView()
            separator.translatesAutoresizingMaskIntoConstraints = false
            separator.backgroundColor = .separator
            separator.isUserInteractionEnabled = false
            resizeHandle.addSubview(separator)
            resizeHandle.translatesAutoresizingMaskIntoConstraints = false
            resizeHandle.isUserInteractionEnabled = true
            addSubview(resizeHandle)

            widthConstraint.constant = fittedWidth
            NSLayoutConstraint.activate([
                widthConstraint,
                titleLabel.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 8),
                titleLabel.trailingAnchor.constraint(equalTo: resizeHandle.leadingAnchor, constant: -4),
                titleLabel.centerYAnchor.constraint(equalTo: centerYAnchor),

                separator.widthAnchor.constraint(equalToConstant: 1),
                separator.centerXAnchor.constraint(equalTo: resizeHandle.centerXAnchor),
                separator.topAnchor.constraint(equalTo: resizeHandle.topAnchor, constant: 4),
                separator.bottomAnchor.constraint(equalTo: resizeHandle.bottomAnchor, constant: -4),
                resizeHandle.topAnchor.constraint(equalTo: topAnchor),
                resizeHandle.bottomAnchor.constraint(equalTo: bottomAnchor),
                resizeHandle.trailingAnchor.constraint(equalTo: trailingAnchor),
                resizeHandle.widthAnchor.constraint(equalToConstant: 8),
            ])

            let tap = UITapGestureRecognizer(target: self, action: #selector(handleTap))
            let reorderPan = UIPanGestureRecognizer(target: self, action: #selector(handleReorderPan(_:)))
            let resizePan = UIPanGestureRecognizer(target: self, action: #selector(handleResizePan(_:)))

            // Require both drag gestures to fail before tap-to-sort can ever fire.
            tap.require(toFail: reorderPan)
            tap.require(toFail: resizePan)
            reorderPan.require(toFail: resizePan)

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
            case .ended, .cancelled, .failed:
                let dx = Double(gesture.translation(in: self).x)
                let newWidth = max(spec.minWidth, initialWidth + dx)
                if gesture.state == .ended { onResizeCommitted?(spec.fieldKey, newWidth) }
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
            case .ended, .cancelled, .failed:
                let dx = gesture.translation(in: self).x
                if gesture.state == .ended { onReorderCommitted?(index, dx) }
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

    func showInvalidSection() {
        ancestorContainer.isHidden = true
        primaryRow.isHidden = false
        titleLabel.text = "Section unavailable — refresh the view."
        countLabel.text = nil
        accessibilityIdentifier = "trove.view.invalid-section"
        accessibilityLabel = titleLabel.text
    }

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

// MARK: - Inline 1-Click 5-Star Rating Control (List Rows & Gallery Cards)

@MainActor
final class InlineStarRatingControl: UIView {
    private let stack = UIStackView()
    private(set) var starButtons: [UIButton] = []
    private var onRate: ((UInt8) -> Void)?
    private var currentRating100: Int64?
    private var interactive: Bool = true
    private let starPointSize: CGFloat

    init(starPointSize: CGFloat = 11.5, spacing: CGFloat = 1) {
        self.starPointSize = starPointSize
        super.init(frame: .zero)
        translatesAutoresizingMaskIntoConstraints = false
        backgroundColor = .clear

        stack.axis = .horizontal
        stack.alignment = .center
        stack.distribution = .fillEqually
        stack.spacing = spacing
        stack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stack)

        let cfg = UIImage.SymbolConfiguration(pointSize: starPointSize, weight: .regular)
        for star in 1...5 {
            let btn = UIButton(type: .system)
            btn.tag = star
            btn.setImage(UIImage(systemName: "star", withConfiguration: cfg), for: .normal)
            btn.tintColor = .tertiaryLabel
            btn.accessibilityLabel = "Rate \(star) stars"
            btn.addTarget(self, action: #selector(handleStarTapped(_:)), for: .touchUpInside)
            btn.heightAnchor.constraint(equalToConstant: 24).isActive = true
            starButtons.append(btn)
            stack.addArrangedSubview(btn)
        }

        NSLayoutConstraint.activate([
            stack.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 4),
            stack.trailingAnchor.constraint(lessThanOrEqualTo: trailingAnchor, constant: -4),
            stack.centerYAnchor.constraint(equalTo: centerYAnchor),
            stack.widthAnchor.constraint(lessThanOrEqualToConstant: 96),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        rating100: Int64?,
        interactive: Bool,
        idPrefix: String,
        emptyTint: UIColor = .tertiaryLabel,
        onRate: @escaping (UInt8) -> Void
    ) {
        self.currentRating100 = rating100
        self.interactive = interactive
        self.onRate = onRate

        let filledStars: Int
        if let score = rating100, score > 0 {
            filledStars = min(5, max(0, Int((score + 10) / 20)))
        } else {
            filledStars = 0
        }

        let filledCfg = UIImage.SymbolConfiguration(pointSize: starPointSize, weight: .semibold)
        let emptyCfg = UIImage.SymbolConfiguration(pointSize: starPointSize, weight: .regular)
        for (idx, btn) in starButtons.enumerated() {
            let starNum = idx + 1
            let isFilled = starNum <= filledStars
            btn.setImage(
                UIImage(systemName: isFilled ? "star.fill" : "star", withConfiguration: isFilled ? filledCfg : emptyCfg),
                for: .normal
            )
            btn.tintColor = isFilled ? InspectorViewController.warmGoldStarColor : emptyTint
            btn.isEnabled = interactive
            btn.alpha = interactive ? 1.0 : 0.4
            btn.accessibilityIdentifier = "\(idPrefix).star.\(starNum)"
        }
    }

    @objc private func handleStarTapped(_ sender: UIButton) {
        guard interactive else { return }
        onRate?(UInt8(max(1, min(5, sender.tag))))
    }
}

// MARK: - List Title Column Label with Embedded 4:3 Thumbnail (`48x36pt`, rounded `6pt`)

@MainActor
final class ListTitleColumnLabel: UILabel {
    static let thumbnailSize = CGSize(width: 48, height: 36)
    private static let leadingMargin: CGFloat = 6
    private static let textSpacing: CGFloat = 8

    let thumbnailContainer = UIView()
    let thumbnailImageView = UIImageView()
    let placeholderIconView = UIImageView()

    override init(frame: CGRect) {
        super.init(frame: frame)
        clipsToBounds = true
        isUserInteractionEnabled = false

        thumbnailContainer.backgroundColor = .tertiarySystemFill
        thumbnailContainer.layer.cornerRadius = 6
        thumbnailContainer.layer.cornerCurve = .continuous
        thumbnailContainer.clipsToBounds = true
        thumbnailContainer.translatesAutoresizingMaskIntoConstraints = false
        addSubview(thumbnailContainer)

        thumbnailImageView.contentMode = .scaleAspectFill
        thumbnailImageView.clipsToBounds = true
        thumbnailImageView.translatesAutoresizingMaskIntoConstraints = false
        thumbnailContainer.addSubview(thumbnailImageView)

        let cfg = UIImage.SymbolConfiguration(pointSize: 13, weight: .medium)
        placeholderIconView.image = UIImage(systemName: "doc", withConfiguration: cfg)
        placeholderIconView.tintColor = .tertiaryLabel
        placeholderIconView.contentMode = .scaleAspectFit
        placeholderIconView.translatesAutoresizingMaskIntoConstraints = false
        thumbnailContainer.addSubview(placeholderIconView)

        NSLayoutConstraint.activate([
            thumbnailContainer.leadingAnchor.constraint(equalTo: leadingAnchor, constant: Self.leadingMargin),
            thumbnailContainer.centerYAnchor.constraint(equalTo: centerYAnchor),
            thumbnailContainer.widthAnchor.constraint(equalToConstant: Self.thumbnailSize.width),
            thumbnailContainer.heightAnchor.constraint(equalToConstant: Self.thumbnailSize.height),

            thumbnailImageView.topAnchor.constraint(equalTo: thumbnailContainer.topAnchor),
            thumbnailImageView.leadingAnchor.constraint(equalTo: thumbnailContainer.leadingAnchor),
            thumbnailImageView.trailingAnchor.constraint(equalTo: thumbnailContainer.trailingAnchor),
            thumbnailImageView.bottomAnchor.constraint(equalTo: thumbnailContainer.bottomAnchor),

            placeholderIconView.centerXAnchor.constraint(equalTo: thumbnailContainer.centerXAnchor),
            placeholderIconView.centerYAnchor.constraint(equalTo: thumbnailContainer.centerYAnchor),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configureThumbnail(rowId: String, mediaKind: MediaItemKind?, image: UIImage?) {
        thumbnailContainer.accessibilityIdentifier = "trove.view.list.row.\(rowId).thumb"
        thumbnailImageView.accessibilityIdentifier = "trove.view.list.row.\(rowId).thumb.image"
        let symbol = mediaKind?.sfSymbolName ?? "doc"
        let cfg = UIImage.SymbolConfiguration(pointSize: 13, weight: .medium)
        placeholderIconView.image = UIImage(systemName: symbol, withConfiguration: cfg)
        applyThumbnailImage(image)
    }

    func applyThumbnailImage(_ image: UIImage?) {
        thumbnailImageView.image = image
        placeholderIconView.isHidden = (image != nil)
    }

    override func drawText(in rect: CGRect) {
        let insetLeft = Self.leadingMargin + Self.thumbnailSize.width + Self.textSpacing
        let insetRect = rect.inset(by: UIEdgeInsets(top: 0, left: insetLeft, bottom: 0, right: 6))
        super.drawText(in: insetRect)
    }
}

// MARK: - Compact Gallery Size Popover (`S` / `M` / `L` Presets + Continuous Slider)

@MainActor
final class GalleryZoomPopoverViewController: UIViewController {
    let zoomSlider: UISlider
    private let onSelectPreset: (CGFloat) -> Void
    private var currentWidth: CGFloat

    init(zoomSlider: UISlider, currentWidth: CGFloat, onSelectPreset: @escaping (CGFloat) -> Void) {
        self.zoomSlider = zoomSlider
        self.currentWidth = currentWidth
        self.onSelectPreset = onSelectPreset
        super.init(nibName: nil, bundle: nil)
        preferredContentSize = CGSize(width: 240, height: 102)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.view.gallery-zoom-popover"

        let titleLabel = UILabel()
        titleLabel.text = "Card Size"
        titleLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        titleLabel.textColor = .secondaryLabel

        let presetsStack = UIStackView()
        presetsStack.axis = .horizontal
        presetsStack.spacing = 6
        presetsStack.distribution = .fillEqually
        for (title, width, id) in [
            ("S", CGFloat(116), "small"),
            ("M", CGFloat(156), "medium"),
            ("L", CGFloat(220), "large"),
        ] {
            var cfg = UIButton.Configuration.tinted()
            cfg.title = title
            cfg.cornerStyle = .capsule
            cfg.contentInsets = NSDirectionalEdgeInsets(top: 3, leading: 8, bottom: 3, trailing: 8)
            let btn = UIButton(configuration: cfg)
            btn.accessibilityIdentifier = "trove.view.gallery-zoom.preset.\(id)"
            btn.addAction(UIAction { [weak self] _ in
                self?.currentWidth = width
                self?.onSelectPreset(width)
            }, for: .touchUpInside)
            presetsStack.addArrangedSubview(btn)
        }

        zoomSlider.removeFromSuperview()
        zoomSlider.translatesAutoresizingMaskIntoConstraints = false
        zoomSlider.value = Float(currentWidth)

        let stack = UIStackView(arrangedSubviews: [titleLabel, presetsStack, zoomSlider])
        stack.axis = .vertical
        stack.spacing = 8
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: view.topAnchor, constant: 10),
            stack.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: view.bottomAnchor, constant: -10),
        ])
    }
}

// MARK: - Compact List Row Cell (<= 36pt Height, 4:3 Small Thumbnails + Inline 1-Click 5-Star Rating)

final class CompactListRowCell: UICollectionViewCell {
    static let reuseId = "CompactListRowCell"

    private enum ColumnSlotKind: Equatable {
        case title
        case rating
        case text
    }

    private let stackView = UIStackView()
    private struct Geometry: Equatable {
        let compact: Bool
        let slotKinds: [ColumnSlotKind]
        let widths: [Double]
        let actions: Int
    }
    private var geometry: Geometry?
    private var columnViews: [UIView] = []
    private var titleLabelView: ListTitleColumnLabel?
    private var compactStarControl: InlineStarRatingControl?
    private var compactSummaryLabel: UILabel?
    private var widthConstraints: [NSLayoutConstraint] = []
    private(set) var currentThumbnailKey: ThumbnailKey?

    func updateWidths(_ widths: [Double]) {
        guard let geometry, widthConstraints.count == widths.count, geometry.widths != widths else { return }
        self.geometry = Geometry(
            compact: geometry.compact,
            slotKinds: geometry.slotKinds,
            widths: widths,
            actions: geometry.actions
        )
        for (constraint, width) in zip(widthConstraints, widths) {
            constraint.constant = width
        }
        contentView.setNeedsLayout()
    }

    func applyThumbnailImage(_ image: UIImage?) {
        titleLabelView?.applyThumbnailImage(image)
    }

    private func prepareColumns(_ next: Geometry) {
        guard geometry != next else { return }
        if geometry?.compact == next.compact,
           geometry?.slotKinds == next.slotKinds,
           geometry?.actions == next.actions,
           widthConstraints.count == next.widths.count
        {
            updateWidths(next.widths)
            return
        }
        geometry = next
        widthConstraints.removeAll()
        stackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
        columnViews.removeAll()
        titleLabelView = nil
        compactStarControl = nil
        compactSummaryLabel = nil

        if next.compact {
            let title = ListTitleColumnLabel()
            title.heightAnchor.constraint(equalToConstant: ViewPaneViewController.compactListRowHeight).isActive = true
            let stars = InlineStarRatingControl(starPointSize: 10.5, spacing: 0)
            stars.heightAnchor.constraint(equalToConstant: ViewPaneViewController.compactListRowHeight).isActive = true
            stars.setContentCompressionResistancePriority(.required, for: .horizontal)
            stars.setContentHuggingPriority(.required, for: .horizontal)
            let summary = UILabel()
            titleLabelView = title
            compactStarControl = stars
            compactSummaryLabel = summary

            let inner = UIStackView(arrangedSubviews: [title, stars, summary])
            inner.axis = .horizontal
            inner.alignment = .center
            inner.spacing = 6
            inner.layoutMargins = UIEdgeInsets(top: 0, left: 4, bottom: 0, right: 8)
            inner.isLayoutMarginsRelativeArrangement = true
            widthConstraints = [inner.widthAnchor.constraint(equalToConstant: next.widths[0])]
            stackView.addArrangedSubview(inner)
            columnViews = [title, stars, summary]
        } else {
            for (kind, width) in zip(next.slotKinds, next.widths) {
                let slotView: UIView
                switch kind {
                case .title:
                    let title = ListTitleColumnLabel()
                    title.heightAnchor.constraint(equalToConstant: ViewPaneViewController.compactListRowHeight).isActive = true
                    titleLabelView = title
                    slotView = title
                case .rating:
                    let stars = InlineStarRatingControl(starPointSize: 11.5, spacing: 1)
                    stars.heightAnchor.constraint(equalToConstant: ViewPaneViewController.compactListRowHeight).isActive = true
                    slotView = stars
                case .text:
                    slotView = UILabel()
                }
                widthConstraints.append(slotView.widthAnchor.constraint(equalToConstant: width))
                columnViews.append(slotView)
                stackView.addArrangedSubview(slotView)
            }
        }
        NSLayoutConstraint.activate(widthConstraints)
        if !reusableButtons.isEmpty {
            let strip = UIStackView(arrangedSubviews: reusableButtons)
            strip.axis = .horizontal
            strip.alignment = .center
            strip.spacing = 4
            strip.layoutMargins = UIEdgeInsets(top: 0, left: 6, bottom: 0, right: 6)
            strip.isLayoutMarginsRelativeArrangement = true
            stackView.addArrangedSubview(strip)
        }
    }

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
            stackView.bottomAnchor.constraint(equalTo: contentView.bottomAnchor),

            separator.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 8),
            separator.trailingAnchor.constraint(equalTo: contentView.trailingAnchor),
            separator.bottomAnchor.constraint(equalTo: contentView.bottomAnchor),
            separator.heightAnchor.constraint(equalToConstant: 0.5),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func prepareForReuse() {
        super.prepareForReuse()
        currentThumbnailKey = nil
        titleLabelView?.applyThumbnailImage(nil)
    }

    func applySelection(_ selected: Bool) {
        contentView.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.14) : .clear
    }

    private static func isRatingColumnKey(_ fieldKey: String) -> Bool {
        fieldKey.hasSuffix(".rating100") || fieldKey == "work.rating" || fieldKey == "rating100" || fieldKey == "rating"
    }

    func configure(
        row: ViewRow,
        sourceKind: ViewSourceKind,
        columnsLayout: ListColumnsLayoutSnapshot,
        widths: [Double],
        titleFieldKeys: Set<String> = [],
        selected: Bool,
        canRateView: Bool = true,
        isReadOnlyCeiling: Bool = false,
        thumbnailKey: ThumbnailKey? = nil,
        thumbnailImage: UIImage? = nil,
        onTriggerRowAction: ((String, AvailableAction, String?) -> Void)? = nil,
        onInlineRate: ((UInt8) -> Void)? = nil
    ) {
        applySelection(selected)
        accessibilityIdentifier = "trove.view.list.row.\(row.rowId)"
        currentThumbnailKey = thumbnailKey

        let rowActions = row.availableActions.filter { Self.isRowAction($0) }
        let actionButtons = bindRowActionButtons(
            rowId: row.rowId,
            actions: rowActions,
            isReadOnlyCeiling: isReadOnlyCeiling,
            onTriggerRowAction: onTriggerRowAction
        )

        let explicitlyDisabledRate = row.availableActions.contains {
            $0.scope == .row && ($0.key == "work.rate" || $0.key == "rate_work") && !$0.enabled
        }
        let inlineRateInteractive = !isReadOnlyCeiling && canRateView && row.workId != nil && !explicitlyDisabledRate
        let effectiveRating100 = row.effectiveRating100

        if columnsLayout.isCompact || columnsLayout.visibleColumns.isEmpty {
            // Narrow single-row compact auto-collapse: strictly honor `columnsLayout.visibleColumns` so
            // custom views that hide `work.source` NEVER leak `row.subtitle` / source text (A05)!
            prepareColumns(Geometry(compact: true, slotKinds: [.title, .rating, .text], widths: widths, actions: actionButtons.count))
            guard let title = titleLabelView, let stars = compactStarControl, let summary = compactSummaryLabel else {
                return
            }
            title.configureThumbnail(rowId: row.rowId, mediaKind: row.mediaRef?.mediaKind, image: thumbnailImage)
            title.text = row.title
            #if TROVE_UI_SMOKE
            title.accessibilityIdentifier = "trove.smoke.row-title"
            #endif
            title.font = .systemFont(ofSize: 13, weight: .medium)
            title.textColor = .label
            title.lineBreakMode = .byTruncatingTail
            title.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)

            let showInlineStars = (row.workId != nil || effectiveRating100 != nil)
            stars.isHidden = !showInlineStars
            if showInlineStars {
                stars.configure(
                    rating100: effectiveRating100,
                    interactive: inlineRateInteractive,
                    idPrefix: "trove.view.list.row.\(row.rowId)"
                ) { tappedStar in
                    onInlineRate?(tappedStar)
                }
            }

            let batchBadgeText = row.highlightedMemberIds.isEmpty ? nil : "+\(row.highlightedMemberIds.count) new"
            let visibleFieldKeys = Set(columnsLayout.visibleColumns.map(\.fieldKey))
            let allowsSource = visibleFieldKeys.contains("work.source") || visibleFieldKeys.contains("work.sourceProvider")

            var summaryParts: [String] = []
            if let batchBadgeText { summaryParts.append(batchBadgeText) }

            if !columnsLayout.visibleColumns.isEmpty {
                for col in columnsLayout.visibleColumns
                    where !titleFieldKeys.contains(col.fieldKey) && !Self.isRatingColumnKey(col.fieldKey)
                {
                    if let fv = row.fieldValue(for: col.fieldKey) {
                        let text = fv.value.formattedShort
                        if !text.isEmpty && text != "—" {
                            summaryParts.append(text)
                        }
                    } else if (col.fieldKey == "work.source" || col.fieldKey == "work.sourceProvider"),
                              let sub = row.subtitle, !sub.isEmpty
                    {
                        summaryParts.append(sub)
                    }
                }
            } else {
                if sourceKind != .works, let sub = row.subtitle, !sub.isEmpty {
                    summaryParts.append(sub)
                } else if allowsSource, let sub = row.subtitle, !sub.isEmpty {
                    summaryParts.append(sub)
                } else if let src = row.fieldValue(for: "work.source")?.value.formattedShort, !src.isEmpty, src != "—" {
                    summaryParts.append(src)
                }
            }

            summary.text = summaryParts.joined(separator: " • ")
            summary.isHidden = summaryParts.isEmpty
            summary.font = .systemFont(ofSize: 11, weight: row.highlightedMemberIds.isEmpty ? .regular : .semibold)
            summary.textColor = row.highlightedMemberIds.isEmpty ? .secondaryLabel : .systemGreen
            summary.textAlignment = .right
            summary.setContentCompressionResistancePriority(.defaultHigh, for: .horizontal)
            if !row.highlightedMemberIds.isEmpty {
                summary.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
            } else {
                summary.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).summary"
            }

            return
        }

        // Wide mode: align each cell strictly with fitted sticky column widths (3A-P1-13 & A05).
        let slotKinds: [ColumnSlotKind] = columnsLayout.visibleColumns.map { col in
            if titleFieldKeys.contains(col.fieldKey) {
                return .title
            }
            if Self.isRatingColumnKey(col.fieldKey) {
                return .rating
            }
            return .text
        }
        prepareColumns(Geometry(compact: false, slotKinds: slotKinds, widths: widths, actions: actionButtons.count))

        for ((col, kind), slotView) in zip(zip(columnsLayout.visibleColumns, slotKinds), columnViews) {
            switch kind {
            case .title:
                guard let titleLabel = slotView as? ListTitleColumnLabel else { continue }
                titleLabel.configureThumbnail(rowId: row.rowId, mediaKind: row.mediaRef?.mediaKind, image: thumbnailImage)
                titleLabel.font = .systemFont(ofSize: 13, weight: .medium)
                titleLabel.textColor = .label
                titleLabel.lineBreakMode = .byTruncatingTail
                let batchPrefix = row.highlightedMemberIds.isEmpty ? "" : "[+\(row.highlightedMemberIds.count) new] "
                titleLabel.text = batchPrefix + row.title
                if !row.highlightedMemberIds.isEmpty {
                    titleLabel.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
                } else {
                    titleLabel.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)"
                }
                #if TROVE_UI_SMOKE
                titleLabel.accessibilityIdentifier = "trove.smoke.row-title"
                #endif

            case .rating:
                guard let starsControl = slotView as? InlineStarRatingControl else { continue }
                let colRating: Int64? = {
                    if case let .rating100(score)? = row.fieldValue(for: col.fieldKey)?.value {
                        return score
                    }
                    return effectiveRating100
                }()
                starsControl.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)"
                starsControl.configure(
                    rating100: colRating,
                    interactive: inlineRateInteractive,
                    idPrefix: "trove.view.list.row.\(row.rowId)"
                ) { tappedStar in
                    onInlineRate?(tappedStar)
                }

            case .text:
                guard let label = slotView as? UILabel else { continue }
                label.font = .systemFont(ofSize: 12)
                label.textColor = .secondaryLabel
                label.lineBreakMode = .byTruncatingTail
                if let fv = row.fieldValue(for: col.fieldKey) {
                    label.text = "  " + fv.value.formattedShort
                    if case .empty = fv.value {
                        label.textColor = .tertiaryLabel
                    }
                    label.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)"
                } else if (col.fieldKey == "work.source" || col.fieldKey == "work.sourceProvider"),
                          let sub = row.subtitle, !sub.isEmpty
                {
                    label.text = "  " + sub
                    label.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)"
                } else {
                    label.text = "  —"
                    label.textColor = .tertiaryLabel
                    label.accessibilityIdentifier = "trove.view.list.row.\(row.rowId).col.\(col.fieldKey)"
                }
            }
        }
    }

    private static func isRowAction(_ action: AvailableAction) -> Bool {
        action.scope == .row && action.key != "item.open" && action.key != "item.preview"
    }

    static func actionWidth(for rows: [ViewRow]) -> Double {
        var count = 0
        for row in rows {
            var actions = 0
            for action in row.availableActions where isRowAction(action) { actions += 1 }
            count = max(count, actions)
        }
        return count == 0 ? 0 : Double(count) * 62 + 12
    }

    private var reusableButtons: [UIButton] = []
    private static let rowActionID = UIAction.Identifier("trove.row.action")

    private func bindRowActionButtons(
        rowId: String,
        actions: [AvailableAction],
        isReadOnlyCeiling: Bool,
        onTriggerRowAction: ((String, AvailableAction, String?) -> Void)?
    ) -> [UIButton] {
        if reusableButtons.count > actions.count {
            reusableButtons.removeLast(reusableButtons.count - actions.count)
        }
        for (index, action) in actions.enumerated() {
            let input = action.input?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            let title = Self.labelForRowAction(action.key, input: input)
            if index == reusableButtons.count {
                var config = UIButton.Configuration.plain()
                config.contentInsets = NSDirectionalEdgeInsets(top: 2, leading: 6, bottom: 2, trailing: 6)
                config.cornerStyle = .capsule
                config.background.backgroundColor = .tertiarySystemFill
                config.title = title
                config.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
                    var attrs = incoming
                    attrs.font = .systemFont(ofSize: 11, weight: .semibold)
                    return attrs
                }
                let button = UIButton(configuration: config)
                button.setContentCompressionResistancePriority(.defaultHigh, for: .horizontal)
                button.setContentHuggingPriority(.required, for: .horizontal)
                button.heightAnchor.constraint(lessThanOrEqualToConstant: 24).isActive = true
                reusableButtons.append(button)
            }
            let btn = reusableButtons[index]
            let isRateAction = action.key == "work.rate" || action.key == "rate_work"
            let actionForeground: UIColor = isRateAction ? InspectorViewController.warmGoldStarColor : .secondaryLabel
            if var config = btn.configuration {
                var changed = false
                if config.title != title {
                    config.title = title
                    changed = true
                }
                if config.baseForegroundColor != actionForeground {
                    config.baseForegroundColor = actionForeground
                    changed = true
                }
                if changed { btn.configuration = config }
            }
            btn.tintColor = actionForeground
            btn.accessibilityLabel = Self.accessibilityLabelForRowAction(action.key, input: input)
            // Reuse the control, but keep each menu bound to its original row even if
            // a presented menu outlives that row's cell.
            if btn.allControlEvents.contains(.touchUpInside) {
                btn.removeAction(identifiedBy: Self.rowActionID, for: .touchUpInside)
            }
            let isEnabled = action.enabled && !isReadOnlyCeiling
            if btn.isEnabled != isEnabled {
                btn.isEnabled = isEnabled
                btn.alpha = isEnabled ? 1.0 : 0.45
            }
            btn.accessibilityIdentifier = "trove.row.action.\(rowId).\(action.key)"

            if let menu = Self.ratingMenu(for: action.key, input: input, send: { payload in
                guard isEnabled else { return }
                onTriggerRowAction?(rowId, action, payload)
            }) {
                btn.menu = menu
                if !btn.showsMenuAsPrimaryAction { btn.showsMenuAsPrimaryAction = true }
            } else {
                if btn.showsMenuAsPrimaryAction { btn.showsMenuAsPrimaryAction = false }
                if btn.menu != nil { btn.menu = nil }
                // Leave explicit action.input values for Rust to parse.
                let isClear = action.key == "work.clearRating" || action.key == "work.clear_rating"
                let payload = isClear && input.isEmpty ? #"{"clear":true}"# : nil
                btn.addAction(UIAction(identifier: Self.rowActionID) { _ in
                    guard isEnabled else { return }
                    onTriggerRowAction?(rowId, action, payload)
                }, for: .touchUpInside)
            }
        }
        return reusableButtons
    }

    static func ratingMenu(
        for key: String, input: String, includeClear: Bool = true, send: @escaping (String?) -> Void
    ) -> UIMenu? {
        // The Rust registry's bare input descriptors carry no rating value.
        guard key == "work.rate" || key == "rate_work",
              input.isEmpty || input == "stars" || input == "preset" else { return nil }
        var choices = (1...5).reversed().map { stars in
            UIAction(title: "\(stars) ★") { _ in send(#"{"stars":\#(stars)}"#) }
        }
        if includeClear {
            choices.append(UIAction(title: "Clear Rating", attributes: .destructive) { _ in send(#"{"clear":true}"#) })
        }
        return UIMenu(title: "Rate Work", children: choices)
    }

    private static func labelForRowAction(_ key: String, input: String) -> String {
        switch key {
        case "work.rate", "rate_work":
            if let stars = Int(input), (1...5).contains(stars) {
                return "★\(stars)"
            }
            return "★"
        case "work.clearRating", "work.clear_rating":
            return "Clear"
        case "subscription.runNow":
            return "Run"
        case "subscription.toggleEnabled":
            return "Toggle"
        case "subscription.syncPaid":
            return "Sync"
        case "job.viewResults":
            return "Results"
        case "job.pause":
            return "Pause"
        case "job.resume":
            return "Resume"
        case "job.cancel":
            return "Cancel"
        case "job.retry":
            return "Retry"
        default:
            return InspectorViewController.humanLabel(forFieldKey: key)
        }
    }

    private static func accessibilityLabelForRowAction(_ key: String, input: String) -> String {
        switch key {
        case "work.rate", "rate_work":
            if let stars = Int(input), (1...5).contains(stars) {
                return "Rate \(stars) stars"
            }
            return "Rate"
        case "work.clearRating", "work.clear_rating":
            return "Clear Rating"
        default:
            return labelForRowAction(key, input: input)
        }
    }
}

// MARK: - Gallery Cover Tile Cell (Metadata Pill Badges + Inline Quick-Rate + Real Thumbnail Surface)

final class GalleryTileCell: UICollectionViewCell {
    static let reuseId = "GalleryTileCell"

    private let placeholderView = UIView()
    let thumbnailImageView = UIImageView()
    private let placeholderIconView = UIImageView()
    private let memberCountBadge = UILabel()
    private let durationBadge = UILabel()
    private let ratingPillBadge = UILabel()
    private let batchHighlightLabel = UILabel()
    private let quickRateOverlay = UIView()
    private let quickRateStars = InlineStarRatingControl(starPointSize: 10.5, spacing: 0)
    private let titleLabel = UILabel()
    private(set) var currentThumbnailKey: ThumbnailKey?
    private var isTileSelected: Bool = false
    private var isHovered: Bool = false
    private var hasRateableWork: Bool = false

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.layer.cornerRadius = 8
        contentView.layer.cornerCurve = .continuous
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

        let iconCfg = UIImage.SymbolConfiguration(pointSize: 22, weight: .light)
        placeholderIconView.image = UIImage(systemName: "photo", withConfiguration: iconCfg)
        placeholderIconView.tintColor = .tertiaryLabel
        placeholderIconView.contentMode = .scaleAspectFit
        placeholderIconView.translatesAutoresizingMaskIntoConstraints = false
        placeholderView.addSubview(placeholderIconView)

        Self.styleOverlayPill(memberCountBadge, textColor: .white)
        placeholderView.addSubview(memberCountBadge)

        Self.styleOverlayPill(durationBadge, textColor: .white)
        placeholderView.addSubview(durationBadge)

        Self.styleOverlayPill(ratingPillBadge, textColor: InspectorViewController.warmGoldStarColor)
        placeholderView.addSubview(ratingPillBadge)

        batchHighlightLabel.font = .systemFont(ofSize: 10, weight: .bold)
        batchHighlightLabel.textColor = .white
        batchHighlightLabel.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.9)
        batchHighlightLabel.layer.cornerRadius = 6
        batchHighlightLabel.clipsToBounds = true
        batchHighlightLabel.isHidden = true
        batchHighlightLabel.translatesAutoresizingMaskIntoConstraints = false
        placeholderView.addSubview(batchHighlightLabel)

        quickRateOverlay.backgroundColor = UIColor(white: 0.06, alpha: 0.78)
        quickRateOverlay.layer.cornerRadius = 8
        quickRateOverlay.layer.cornerCurve = .continuous
        quickRateOverlay.layer.borderWidth = 0.5
        quickRateOverlay.layer.borderColor = UIColor.white.withAlphaComponent(0.16).cgColor
        quickRateOverlay.isHidden = true
        quickRateOverlay.translatesAutoresizingMaskIntoConstraints = false
        quickRateOverlay.addSubview(quickRateStars)
        placeholderView.addSubview(quickRateOverlay)

        titleLabel.font = .systemFont(ofSize: 12, weight: .medium)
        titleLabel.textColor = .label
        titleLabel.lineBreakMode = .byTruncatingTail
        titleLabel.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(titleLabel)

        let hover = UIHoverGestureRecognizer(target: self, action: #selector(handleHover(_:)))
        contentView.addGestureRecognizer(hover)

        NSLayoutConstraint.activate([
            placeholderView.topAnchor.constraint(equalTo: contentView.topAnchor),
            placeholderView.leadingAnchor.constraint(equalTo: contentView.leadingAnchor),
            placeholderView.trailingAnchor.constraint(equalTo: contentView.trailingAnchor),
            placeholderView.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -32),

            thumbnailImageView.topAnchor.constraint(equalTo: placeholderView.topAnchor),
            thumbnailImageView.leadingAnchor.constraint(equalTo: placeholderView.leadingAnchor),
            thumbnailImageView.trailingAnchor.constraint(equalTo: placeholderView.trailingAnchor),
            thumbnailImageView.bottomAnchor.constraint(equalTo: placeholderView.bottomAnchor),

            placeholderIconView.centerXAnchor.constraint(equalTo: placeholderView.centerXAnchor),
            placeholderIconView.centerYAnchor.constraint(equalTo: placeholderView.centerYAnchor),

            memberCountBadge.topAnchor.constraint(equalTo: placeholderView.topAnchor, constant: 6),
            memberCountBadge.leadingAnchor.constraint(equalTo: placeholderView.leadingAnchor, constant: 6),
            memberCountBadge.heightAnchor.constraint(equalToConstant: 18),

            batchHighlightLabel.topAnchor.constraint(equalTo: placeholderView.topAnchor, constant: 6),
            batchHighlightLabel.trailingAnchor.constraint(equalTo: placeholderView.trailingAnchor, constant: -6),

            ratingPillBadge.leadingAnchor.constraint(equalTo: placeholderView.leadingAnchor, constant: 6),
            ratingPillBadge.bottomAnchor.constraint(equalTo: placeholderView.bottomAnchor, constant: -6),
            ratingPillBadge.heightAnchor.constraint(equalToConstant: 18),

            durationBadge.trailingAnchor.constraint(equalTo: placeholderView.trailingAnchor, constant: -6),
            durationBadge.bottomAnchor.constraint(equalTo: placeholderView.bottomAnchor, constant: -6),
            durationBadge.heightAnchor.constraint(equalToConstant: 18),

            quickRateOverlay.centerXAnchor.constraint(equalTo: placeholderView.centerXAnchor),
            quickRateOverlay.bottomAnchor.constraint(equalTo: placeholderView.bottomAnchor, constant: -28),
            quickRateOverlay.heightAnchor.constraint(equalToConstant: 24),
            quickRateOverlay.widthAnchor.constraint(equalToConstant: 92),

            quickRateStars.topAnchor.constraint(equalTo: quickRateOverlay.topAnchor),
            quickRateStars.bottomAnchor.constraint(equalTo: quickRateOverlay.bottomAnchor),
            quickRateStars.leadingAnchor.constraint(equalTo: quickRateOverlay.leadingAnchor),
            quickRateStars.trailingAnchor.constraint(equalTo: quickRateOverlay.trailingAnchor),

            titleLabel.topAnchor.constraint(equalTo: placeholderView.bottomAnchor, constant: 6),
            titleLabel.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 6),
            titleLabel.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -6),
        ])
    }

    private static func styleOverlayPill(_ label: UILabel, textColor: UIColor) {
        label.font = .monospacedDigitSystemFont(ofSize: 10.5, weight: .semibold)
        label.textColor = textColor
        label.backgroundColor = UIColor(white: 0.06, alpha: 0.74)
        label.layer.cornerRadius = 6
        label.layer.cornerCurve = .continuous
        label.layer.borderWidth = 0.5
        label.layer.borderColor = UIColor.white.withAlphaComponent(0.14).cgColor
        label.clipsToBounds = true
        label.isHidden = true
        label.translatesAutoresizingMaskIntoConstraints = false
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func prepareForReuse() {
        super.prepareForReuse()
        currentThumbnailKey = nil
        thumbnailImageView.image = nil
        placeholderIconView.isHidden = false
        memberCountBadge.isHidden = true
        durationBadge.isHidden = true
        ratingPillBadge.isHidden = true
        batchHighlightLabel.isHidden = true
        quickRateOverlay.isHidden = true
        isHovered = false
        isTileSelected = false
        hasRateableWork = false
    }

    func configure(
        row: ViewRow,
        selected: Bool,
        canRateView: Bool = true,
        isReadOnlyCeiling: Bool = false,
        ratingBadgeText: String? = nil,
        thumbnailKey: ThumbnailKey? = nil,
        thumbnailImage: UIImage? = nil,
        onInlineRate: ((UInt8) -> Void)? = nil
    ) {
        currentThumbnailKey = thumbnailKey
        titleLabel.text = row.title
        #if TROVE_UI_SMOKE
        titleLabel.accessibilityIdentifier = "trove.smoke.row-title"
        #endif
        let iconCfg = UIImage.SymbolConfiguration(pointSize: 22, weight: .light)
        placeholderIconView.image = UIImage(
            systemName: row.binding?.isDirectory == true ? "folder" : row.mediaRef?.mediaKind.sfSymbolName ?? "photo",
            withConfiguration: iconCfg
        )
        applyThumbnailImage(thumbnailImage)

        // Video / audio duration dark-pill badge (tabular numerals)
        if let durationMs = row.durationMs {
            durationBadge.isHidden = false
            durationBadge.text = "  \(ViewRow.formatDurationMs(durationMs))  "
            durationBadge.accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId).duration"
        } else {
            durationBadge.isHidden = true
            durationBadge.text = nil
            durationBadge.accessibilityIdentifier = nil
        }

        // Multi-member count dark-pill badge
        if let count = row.memberCount, count > 1 {
            memberCountBadge.isHidden = false
            memberCountBadge.text = "  \(count)  "
            memberCountBadge.accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId).member-count"
        } else {
            memberCountBadge.isHidden = true
            memberCountBadge.text = nil
            memberCountBadge.accessibilityIdentifier = nil
        }

        // Warm gold rating star badge when rated
        if let score = row.effectiveRating100 {
            let label = ratingBadgeText ?? "\(max(0, score / 20))★"
            ratingPillBadge.isHidden = false
            ratingPillBadge.text = "  \(label)  "
            ratingPillBadge.accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId).rating-badge"
        } else {
            ratingPillBadge.isHidden = true
            ratingPillBadge.text = nil
            ratingPillBadge.accessibilityIdentifier = nil
        }

        if !row.highlightedMemberIds.isEmpty {
            batchHighlightLabel.isHidden = false
            batchHighlightLabel.text = " +\(row.highlightedMemberIds.count) new "
            batchHighlightLabel.accessibilityIdentifier = "trove.view.batch-highlight.\(row.rowId)"
        } else {
            batchHighlightLabel.isHidden = true
        }

        let explicitlyDisabledRate = row.availableActions.contains {
            $0.scope == .row && ($0.key == "work.rate" || $0.key == "rate_work") && !$0.enabled
        }
        hasRateableWork = row.workId != nil && !explicitlyDisabledRate
        let interactive = !isReadOnlyCeiling && canRateView && hasRateableWork
        quickRateStars.accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId).stars"
        quickRateStars.configure(
            rating100: row.effectiveRating100,
            interactive: interactive,
            idPrefix: "trove.view.gallery.tile.\(row.rowId)",
            emptyTint: UIColor.white.withAlphaComponent(0.55)
        ) { tappedStar in
            onInlineRate?(tappedStar)
        }

        applySelection(selected)
        accessibilityIdentifier = "trove.view.gallery.tile.\(row.rowId)"
    }

    func applySelection(_ selected: Bool) {
        isTileSelected = selected
        let color: UIColor? = selected ? .tintColor : (batchHighlightLabel.isHidden ? nil : .systemGreen)
        contentView.layer.borderWidth = color == nil ? 0 : 2
        contentView.layer.borderColor = color?.cgColor
        updateQuickRateVisibility()
    }

    func applyThumbnailImage(_ image: UIImage?) {
        thumbnailImageView.image = image
        placeholderIconView.isHidden = (image != nil)
    }

    private func updateQuickRateVisibility() {
        quickRateOverlay.isHidden = !(hasRateableWork && (isTileSelected || isHovered))
    }

    @objc private func handleHover(_ gesture: UIHoverGestureRecognizer) {
        switch gesture.state {
        case .began, .changed:
            isHovered = true
        case .ended, .cancelled:
            isHovered = false
        default:
            break
        }
        updateQuickRateVisibility()
    }
}

// MARK: - Single Directory Column View (Incremental Column Layout A02/A07)

private enum DirectoryColumnIdentity: Hashable {
    case directory(index: Int, key: JSONValue)
    case display(index: Int, path: [String], title: String)

    init(_ state: ColumnState) {
        if let key = state.directoryKey {
            self = .directory(index: state.columnIndex, key: key)
        } else {
            self = .display(index: state.columnIndex, path: state.path, title: state.title)
        }
    }
}

@MainActor
private final class DirectoryColumnView: UIView, UITableViewDataSource, UITableViewDelegate {
    private(set) var columnState: ColumnState
    var directoryIdentityKey: DirectoryColumnIdentity { DirectoryColumnIdentity(columnState) }
    var columnTableView: UITableView { tableView }

    var onSelectRow: ((Int, ViewRow) -> Void)?
    var onOpenRow: ((ViewRow) -> Void)?
    var onRequestMore: ((Int) -> Void)?
    var onRequestPrev: ((Int) -> Void)?
    var onUserScrolled: (() -> Void)?

    private let headerLabel = UILabel()
    private let tableView = UITableView(frame: .zero, style: .plain)
    private var lastNextRequestKey: String?
    private var lastPrevRequestKey: String?
    private var isAdjustingScrollOffset = false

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
        doubleTap.delaysTouchesEnded = false
        doubleTap.cancelsTouchesInView = false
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

    /// Captures the topmost visible row and its visual delta for scroll-anchor restoration across search exit.
    func captureScrollAnchor() -> (rowId: String?, deltaY: CGFloat, fallbackOffsetY: CGFloat) {
        let offsetY = tableView.contentOffset.y
        let candidates = captureVisibleRowDeltas()
        if let first = candidates.first {
            return (first.rowId, first.savedDelta, offsetY)
        }
        return (nil, 0, offsetY)
    }

    func restoreScrollAnchor(_ anchor: (rowId: String?, deltaY: CGFloat, fallbackOffsetY: CGFloat)) {
        tableView.layoutIfNeeded()
        isAdjustingScrollOffset = true
        defer { isAdjustingScrollOffset = false }
        let maxOffsetY = max(0, tableView.contentSize.height - tableView.bounds.height)
        if let rowId = anchor.rowId,
           let idx = columnState.rows.firstIndex(where: { $0.rowId == rowId })
        {
            let rect = tableView.rectForRow(at: IndexPath(row: idx, section: 0))
            let targetY = min(max(0, rect.minY - anchor.deltaY), maxOffsetY)
            tableView.setContentOffset(CGPoint(x: 0, y: targetY), animated: false)
            return
        }
        let clampedY = min(max(0, anchor.fallbackOffsetY), maxOffsetY)
        tableView.setContentOffset(CGPoint(x: 0, y: clampedY), animated: false)
    }

    private func captureVisibleRowDeltas() -> [(rowId: String, savedDelta: CGFloat)] {
        let offsetY = tableView.contentOffset.y
        let visiblePaths: [IndexPath]
        if let direct = tableView.indexPathsForVisibleRows, !direct.isEmpty {
            visiblePaths = direct.sorted()
        } else if tableView.bounds.width > 0 && tableView.bounds.height > 0 {
            let rect = CGRect(origin: tableView.contentOffset, size: tableView.bounds.size)
            visiblePaths = (tableView.indexPathsForRows(in: rect) ?? []).sorted()
        } else {
            visiblePaths = []
        }
        var out: [(rowId: String, savedDelta: CGFloat)] = []
        for path in visiblePaths where columnState.rows.indices.contains(path.row) {
            let rowRect = tableView.rectForRow(at: path)
            if rowRect.maxY > offsetY + 0.5 {
                out.append((columnState.rows[path.row].rowId, rowRect.minY - offsetY))
            }
        }
        if out.isEmpty, let first = visiblePaths.first, columnState.rows.indices.contains(first.row) {
            let rowRect = tableView.rectForRow(at: first)
            out.append((columnState.rows[first.row].rowId, rowRect.minY - offsetY))
        }
        return out
    }

    /// Updates column state IN PLACE while preserving `tableView.contentOffset`, compensating sliding-window
    /// page eviction/prepend shifts with ZERO visual jump, and resetting per-column pagination dedup keys (A02/E02).
    func update(columnState incoming: ColumnState) {
        let previous = self.columnState
        let windowBoundaryChanged = previous.generation != incoming.generation
            || previous.rows.first?.rowId != incoming.rows.first?.rowId
            || previous.rows.last?.rowId != incoming.rows.last?.rowId
            || previous.rows.count != incoming.rows.count
        if windowBoundaryChanged || (!incoming.loading && previous.loading) {
            lastNextRequestKey = nil
            lastPrevRequestKey = nil
        }

        let windowOriginShifted = previous.rows.first?.rowId != nil
            && incoming.rows.first?.rowId != nil
            && previous.rows.first?.rowId != incoming.rows.first?.rowId
        let preReloadAnchors = windowOriginShifted ? captureVisibleRowDeltas() : []
        let preservedOffset = tableView.contentOffset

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
                    applySelection(incoming.selection == row.rowId, to: cell)
                }
            }
            return
        }

        isAdjustingScrollOffset = true
        defer { isAdjustingScrollOffset = false }
        tableView.reloadData()
        tableView.layoutIfNeeded()
        let maxOffsetY = max(0, tableView.contentSize.height - tableView.bounds.height)

        if windowOriginShifted {
            for candidate in preReloadAnchors {
                if let newIdx = incoming.rows.firstIndex(where: { $0.rowId == candidate.rowId }) {
                    let rect = tableView.rectForRow(at: IndexPath(row: newIdx, section: 0))
                    let targetY = min(max(0, rect.minY - candidate.savedDelta), maxOffsetY)
                    tableView.setContentOffset(CGPoint(x: preservedOffset.x, y: targetY), animated: false)
                    return
                }
            }
        }

        let clampedOffset = CGPoint(x: preservedOffset.x, y: min(max(0, preservedOffset.y), maxOffsetY))
        if preservedOffset.y > 0 {
            tableView.setContentOffset(clampedOffset, animated: false)
        }
    }

    func evaluatePaginationForCurrentScroll() {
        guard !isAdjustingScrollOffset, !columnState.loading, !columnState.rows.isEmpty else { return }
        let firstId = columnState.rows.first?.rowId ?? ""
        let lastId = columnState.rows.last?.rowId ?? ""
        let dedupKey = "\(columnState.generation)|\(firstId)|\(lastId)"

        let visibleRows = (tableView.indexPathsForVisibleRows ?? []).map(\.row)
        let maxVisible = visibleRows.max() ?? 0
        let minVisible = visibleRows.min() ?? 0
        let nearBottom = (tableView.contentSize.height > 0 &&
            tableView.contentOffset.y + tableView.bounds.height >= tableView.contentSize.height - 120)
            || (!visibleRows.isEmpty && maxVisible >= max(0, columnState.rows.count - 3))
        let nearTop = tableView.contentOffset.y <= 64
            || (!visibleRows.isEmpty && minVisible <= 2)

        if columnState.hasMore && nearBottom && lastNextRequestKey != dedupKey {
            lastNextRequestKey = dedupKey
            onRequestMore?(columnState.columnIndex)
        } else if columnState.hasPrev && nearTop && lastPrevRequestKey != dedupKey {
            lastPrevRequestKey = dedupKey
            onRequestPrev?(columnState.columnIndex)
        }
    }

    func scrollViewWillBeginDragging(_ scrollView: UIScrollView) {
        onUserScrolled?()
    }

    func scrollViewDidScroll(_ scrollView: UIScrollView) {
        evaluatePaginationForCurrentScroll()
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
        applySelection(columnState.selection == row.rowId, to: cell)
        return cell
    }

    private func applySelection(_ selected: Bool, to cell: UITableViewCell) {
        var background = UIBackgroundConfiguration.clear()
        background.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.16) : .clear
        cell.backgroundConfiguration = background
        if selected { cell.accessibilityTraits.insert(.selected) }
        else { cell.accessibilityTraits.remove(.selected) }
    }

    func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: false)
        guard columnState.rows.indices.contains(indexPath.row) else { return }
        onSelectRow?(columnState.columnIndex, columnState.rows[indexPath.row])
    }

    func tableView(_ tableView: UITableView, willDisplay cell: UITableViewCell, forRowAt indexPath: IndexPath) {
        guard !isAdjustingScrollOffset, !columnState.loading, !columnState.rows.isEmpty else { return }
        let firstId = columnState.rows.first?.rowId ?? ""
        let lastId = columnState.rows.last?.rowId ?? ""
        let dedupKey = "\(columnState.generation)|\(firstId)|\(lastId)"
        if columnState.hasMore && indexPath.row >= max(0, columnState.rows.count - 3) && lastNextRequestKey != dedupKey {
            lastNextRequestKey = dedupKey
            onRequestMore?(columnState.columnIndex)
        } else if columnState.hasPrev && indexPath.row <= 2 && lastPrevRequestKey != dedupKey {
            lastPrevRequestKey = dedupKey
            onRequestPrev?(columnState.columnIndex)
        }
    }

    @objc private func handleDoubleTap(_ gesture: UITapGestureRecognizer) {
        let pt = gesture.location(in: tableView)
        guard let indexPath = tableView.indexPathForRow(at: pt),
              columnState.rows.indices.contains(indexPath.row)
        else { return }
        let row = columnState.rows[indexPath.row]
        // A folder is already opened by the first click.
        if row.binding?.isDirectory != true { onOpenRow?(row) }
    }
}
