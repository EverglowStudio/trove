import UIKit
import TroveFfiApple

/// Display density mode for the left sidebar itself (independent of per-tab `SidebarPinState`).
enum SidebarDisplayWidthMode: String, Sendable, Equatable {
    case expanded
    case compactIcons

    var preferredWidth: CGFloat {
        switch self {
        case .expanded: return 224
        case .compactIcons: return 68
        }
    }
}

/// Keep endpoint identity in the settings affordances without giving node IDs
/// control of the width of either the pane toolbar or the sidebar.
struct LibraryConnectionStatus {
    let badge: String
    let sidebar: String
    let details: String
    let symbol: String
    let tint: UIColor

    @MainActor
    init(target: TargetStatusSnapshot?, connection: ConnectionSnapshot?, viewReadOnly: Bool = false) {
        let remote = target?.libraryIsRemote == true
        let library = remote ? "Remote Library" : "Local Library"
        var warnings: [String] = []
        var icon = remote ? "externaldrive.connected.to.line.below" : "internaldrive"
        var color = UIColor.secondaryLabel
        var saved: String?

        if let connection {
            let pending = connection.pendingSyncCount
            let conflict = connection.syncCommits.values.contains {
                if case .conflict = $0.state { return true }
                return false
            }
            if conflict { warnings.append("Sync Conflict") }
            if connection.closed {
                warnings.append("Closed")
            } else {
                switch connection.phase {
                case .unauthorized: warnings.append("Unauthorized")
                case .offline: warnings.append("Offline")
                case .daemonUnavailable: warnings.append("Daemon Offline")
                case .connecting: warnings.append("Connecting")
                case .reconnecting: warnings.append("Reconnecting")
                case .connected: break
                }
            }
            if pending > 0 { warnings.append("Pending Sync (\(pending))") }
            if connection.lastError != nil { warnings.append("Connection Error") }
            if connection.remoteConfirmedCount > 0 {
                saved = "Remote Confirmed"
            } else if connection.localSavedCount > 0 {
                saved = "Local Saved"
            }

            if conflict || connection.lastError != nil || connection.phase == .unauthorized {
                icon = "exclamationmark.triangle.fill"
                color = .systemRed
            } else if !warnings.isEmpty {
                icon = connection.closed || connection.phase == .offline || connection.phase == .daemonUnavailable
                    ? "icloud.slash" : "arrow.triangle.2.circlepath"
                color = .systemOrange
            }
        }
        if viewReadOnly || target?.readOnlyCeiling == true {
            if warnings.isEmpty {
                icon = "lock.fill"
                color = .systemOrange
            }
            warnings.append("Read-Only")
        }

        var parts = warnings
        if let saved { parts.append(saved) }
        var description = [target?.targetSummaryText ?? library]
        if let connection {
            let summary = connection.badgeText
            description.append(summary)
            for part in parts where !summary.contains(part) && !(part == "Read-Only" && target?.readOnlyCeiling == true) {
                description.append(part)
            }
            if let error = connection.lastError { description.append(error.message) }
        } else if viewReadOnly && target?.readOnlyCeiling != true {
            description.append("Read-Only")
        }
        if let target {
            if remote { parts.append(target.libraryNodeId) }
            if let node = target.managementNodeId, !node.isEmpty, node != target.libraryNodeId {
                parts.append("Mgmt: \(node)")
            }
        }
        badge = parts.isEmpty ? (remote ? "Remote" : "Local") : parts.joined(separator: " · ")
        sidebar = warnings.first ?? library
        details = description.joined(separator: " • ")
        symbol = icon
        tint = color
    }

    @MainActor
    func apply(to button: UIButton, compact: Bool) {
        var config = button.configuration ?? .plain()
        config.title = compact ? nil : sidebar
        config.image = UIImage(systemName: symbol)
        config.preferredSymbolConfigurationForImage = UIImage.SymbolConfiguration(pointSize: 13, weight: .regular)
        config.imagePadding = 8
        config.contentInsets = NSDirectionalEdgeInsets(top: 6, leading: 10, bottom: 6, trailing: 10)
        config.baseForegroundColor = tint
        config.background.backgroundColor = .clear
        config.background.cornerRadius = 6
        config.titleLineBreakMode = .byTruncatingTail
        config.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 12.5, weight: .regular)
            return attrs
        }
        button.configuration = config
        button.tintColor = tint
        button.backgroundColor = .clear
        button.accessibilityLabel = "Library Connection"
        button.accessibilityValue = details
        button.accessibilityHint = "Opens connection settings"
        button.toolTip = details
    }
}

final class LibraryConnectionButton: UIButton {
    var onOpen: (() -> Void)?

    var text: String? {
        get { title(for: .normal) }
        set { setTitle(newValue, for: .normal) }
    }

    override init(frame: CGRect) {
        super.init(frame: frame)
        addTarget(self, action: #selector(openSettings), for: .primaryActionTriggered)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    @objc private func openSettings() {
        onOpen?()
    }

    override func accessibilityActivate() -> Bool {
        guard isEnabled, onOpen != nil else { return false }
        sendActions(for: .primaryActionTriggered)
        return true
    }
}

/// Pure UIKit 3-state Sidebar driven exclusively by Rust `WorkspaceSnapshot.sidebar` and `viewsCatalog`.
/// - Top: Icon-Only compact strip (`SidebarPinState.iconOnly`, hover/focus close on split tabs)
/// - Middle: Normal pinned views (`SidebarPinState.normal`)
/// - Hairline divider (no section headers) + Unpinned temporary/split tabs (`SidebarPinState.unpinned`, with `×`)
/// - Optional Catalog drawer rows for any built-in/custom `trove:view` not yet opened as a tab + `+ New View`
/// - Fixed bottom footer (outside scroll view, never scrolled off-screen): `Routes` and `Jobs` (with `JobsBadge`)
@MainActor
final class SidebarViewController: UIViewController {
    static let builtinOrder: [String] = [
        "subscriptions",
        "recent_imports",
        "rated",
        "native",
        "imported-file",
        "stash",
        "similar",
    ]

    enum Section: Int, CaseIterable, Sendable {
        case iconOnly = 0
        case normal = 1
        case unpinned = 2
        case catalog = 3
    }

    enum Item: Hashable, Sendable {
        case tab(tabId: String, pinState: SidebarPinState)
        case catalogView(viewId: String, title: String)
    }

    let host: UiHostController

    private(set) var widthMode: SidebarDisplayWidthMode = .expanded
    var onWidthModeChanged: ((SidebarDisplayWidthMode) -> Void)?

    private var workspaceObserverToken: UUID?
    private var catalogObserverToken: UUID?
    private var targetStatusObserverToken: UUID?
    private var connectionObserverToken: UUID?

    private var currentWorkspace: WorkspaceSnapshot?
    private var currentCatalog: ViewListEnvelope = .init()
    private var currentTargetStatus: TargetStatusSnapshot?
    private var currentConnection: ConnectionSnapshot?

    private let materialBackgroundView = UIVisualEffectView(effect: UIBlurEffect(style: .systemChromeMaterial))
    private let headerBar = UIView()
    private let appTitleLabel = UILabel()
    private let toggleWidthButton = UIButton(type: .system)
    private let newViewHeaderButton = UIButton(type: .system)

    private var collectionView: UICollectionView!
    private var dataSource: UICollectionViewDiffableDataSource<Section, Item>!

    private let footerDivider = UIView()
    private let fixedFooterStack = UIStackView()
    let targetStatusButton = LibraryConnectionButton(frame: .zero)
    private let routesButton = UIButton(type: .system)
    private let onlineButton = UIButton(type: .system)
    private let jobsButton = UIButton(type: .system)
    private let jobsBadgeLabel = UILabel()

    init(host: UiHostController) {
        self.host = host
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        let host = self.host
        let wsToken = workspaceObserverToken
        let catToken = catalogObserverToken
        let targetToken = targetStatusObserverToken
        let connToken = connectionObserverToken
        Task { @MainActor in
            if let wsToken { host.removeWorkspaceObserver(wsToken) }
            if let catToken { host.removeViewsCatalogObserver(catToken) }
            if let targetToken { host.removeTargetStatusObserver(targetToken) }
            if let connToken { host.removeConnectionObserver(connToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .secondarySystemBackground
        view.accessibilityIdentifier = "trove.sidebar"

        configureMaterialBackground()
        configureHeader()
        configureCollectionView()
        configureFixedFooter()
        installConstraints()

        workspaceObserverToken = host.observeWorkspace { [weak self] snapshot in
            self?.applyWorkspace(snapshot)
        }
        catalogObserverToken = host.observeViewsCatalog { [weak self] catalog in
            self?.currentCatalog = catalog
            self?.reloadSnapshot()
        }
        targetStatusObserverToken = host.observeTargetStatus { [weak self] status in
            self?.currentTargetStatus = status
            self?.updateTargetStatusButton()
        }
        connectionObserverToken = host.observeConnection { [weak self] conn in
            self?.currentConnection = conn
            self?.updateTargetStatusButton()
        }
        updateWidthModeAppearance()
        updateTargetStatusButton()
    }

    func toggleWidthMode() {
        widthMode = (widthMode == .expanded) ? .compactIcons : .expanded
        updateWidthModeAppearance()
        onWidthModeChanged?(widthMode)
    }

    func setWidthMode(_ mode: SidebarDisplayWidthMode) {
        guard widthMode != mode else { return }
        widthMode = mode
        updateWidthModeAppearance()
        onWidthModeChanged?(widthMode)
    }

    /// Programmatic reorder helper testable directly in XCTest and invoked by drag-and-drop.
    func reorderTab(tabId: String, targetIndex: Int) {
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.reorderTabInSection(tabId: tabId, targetIndex: targetIndex))
        }
    }

    /// Programmatic pin-state move helper testable directly in XCTest and invoked by cross-section drop/context menu.
    func moveTab(tabId: String, to pinState: SidebarPinState, targetIndex: Int? = nil) {
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setTabPinState(tabId: tabId, pinState: pinState, targetIndex: targetIndex))
        }
    }

    /// Exposed for testing: returns the fixed bottom buttons so tests can verify they sit outside the scroll view.
    var fixedBottomControls: [UIButton] {
        [routesButton, jobsButton]
    }

    var sidebarCollectionView: UICollectionView {
        collectionView
    }

    // MARK: - View Setup

    private func configureMaterialBackground() {
        materialBackgroundView.translatesAutoresizingMaskIntoConstraints = false
        materialBackgroundView.isUserInteractionEnabled = false
        materialBackgroundView.accessibilityIdentifier = "trove.sidebar.material"
        view.insertSubview(materialBackgroundView, at: 0)
        NSLayoutConstraint.activate([
            materialBackgroundView.topAnchor.constraint(equalTo: view.topAnchor),
            materialBackgroundView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            materialBackgroundView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            materialBackgroundView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    private func configureHeader() {
        headerBar.translatesAutoresizingMaskIntoConstraints = false
        headerBar.backgroundColor = .clear
        view.addSubview(headerBar)

        appTitleLabel.text = "Trove"
        appTitleLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        appTitleLabel.textColor = .secondaryLabel
        appTitleLabel.translatesAutoresizingMaskIntoConstraints = false

        configureHeaderIconButton(
            toggleWidthButton,
            symbol: "sidebar.left",
            id: "trove.sidebar.toggle-width",
            label: "Toggle Sidebar Mode"
        )
        toggleWidthButton.addTarget(self, action: #selector(handleToggleWidth), for: .touchUpInside)

        configureHeaderIconButton(
            newViewHeaderButton,
            symbol: "plus",
            id: "trove.sidebar.new-view",
            label: "New View…"
        )
        newViewHeaderButton.addTarget(self, action: #selector(handleNewView), for: .touchUpInside)

        headerBar.addSubview(appTitleLabel)
        headerBar.addSubview(toggleWidthButton)
        headerBar.addSubview(newViewHeaderButton)

        NSLayoutConstraint.activate([
            appTitleLabel.leadingAnchor.constraint(equalTo: headerBar.leadingAnchor, constant: 14),
            appTitleLabel.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            newViewHeaderButton.trailingAnchor.constraint(equalTo: toggleWidthButton.leadingAnchor, constant: -4),
            newViewHeaderButton.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),
            newViewHeaderButton.widthAnchor.constraint(equalToConstant: 28),
            newViewHeaderButton.heightAnchor.constraint(equalToConstant: 28),

            toggleWidthButton.trailingAnchor.constraint(equalTo: headerBar.trailingAnchor, constant: -8),
            toggleWidthButton.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),
            toggleWidthButton.widthAnchor.constraint(equalToConstant: 28),
            toggleWidthButton.heightAnchor.constraint(equalToConstant: 28),
        ])
    }

    private func configureHeaderIconButton(
        _ button: UIButton,
        symbol: String,
        id: String,
        label: String
    ) {
        var config = UIButton.Configuration.plain()
        config.image = UIImage(systemName: symbol)
        config.preferredSymbolConfigurationForImage = UIImage.SymbolConfiguration(pointSize: 13, weight: .medium)
        config.baseForegroundColor = .secondaryLabel
        config.background.backgroundColor = .clear
        config.contentInsets = .zero
        button.configuration = config
        button.tintColor = .secondaryLabel
        button.accessibilityIdentifier = id
        button.accessibilityLabel = label
        button.toolTip = label
        button.translatesAutoresizingMaskIntoConstraints = false
    }

    private func configureCollectionView() {
        let layout = makeLayout()
        collectionView = UICollectionView(frame: .zero, collectionViewLayout: layout)
        collectionView.translatesAutoresizingMaskIntoConstraints = false
        collectionView.backgroundColor = .clear
        collectionView.delegate = self
        collectionView.dragDelegate = self
        collectionView.dropDelegate = self
        collectionView.dragInteractionEnabled = true
        collectionView.alwaysBounceVertical = true
        collectionView.accessibilityIdentifier = "trove.sidebar.list"
        view.addSubview(collectionView)

        let iconCellReg = UICollectionView.CellRegistration<SidebarIconCell, Item> { [weak self] cell, _, item in
            guard let self, case let .tab(tabId, _) = item, let tab = self.currentWorkspace?.tabs[tabId] else { return }
            let isSelected = self.currentWorkspace?.activeFixedEntry == nil && self.currentWorkspace?.activeTabId == tabId
            cell.configure(tab: tab, selected: isSelected) { [weak self] in
                Task { @MainActor in
                    _ = await self?.host.dispatchWorkspace(.closeTab(tabId: tabId))
                }
            }
        }

        let rowCellReg = UICollectionView.CellRegistration<SidebarRowCell, Item> { [weak self] cell, _, item in
            guard let self else { return }
            switch item {
            case let .tab(tabId, pinState):
                guard let tab = self.currentWorkspace?.tabs[tabId] else { return }
                let isSelected = self.currentWorkspace?.activeFixedEntry == nil && self.currentWorkspace?.activeTabId == tabId
                let showClose = (pinState == .unpinned) || tab.isSplitTab
                cell.configure(
                    title: tab.title,
                    symbolName: Self.symbolName(for: tab),
                    selected: isSelected,
                    compact: self.widthMode == .compactIcons,
                    showClose: showClose && self.widthMode == .expanded,
                    accessibilityId: "trove.sidebar.tab.\(tabId)"
                ) { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.dispatchWorkspace(.closeTab(tabId: tabId))
                    }
                }
            case let .catalogView(viewId, title):
                cell.configure(
                    title: title,
                    symbolName: Self.symbolName(forViewId: viewId),
                    selected: false,
                    compact: self.widthMode == .compactIcons,
                    showClose: false,
                    accessibilityId: "trove.sidebar.catalog.\(viewId)"
                )
            }
        }

        let dividerReg = UICollectionView.SupplementaryRegistration<SidebarDividerView>(
            elementKind: SidebarDividerView.elementKind
        ) { _, _, _ in }

        dataSource = UICollectionViewDiffableDataSource<Section, Item>(collectionView: collectionView) { cv, indexPath, item in
            if case .tab(_, .iconOnly) = item {
                return cv.dequeueConfiguredReusableCell(using: iconCellReg, for: indexPath, item: item)
            }
            return cv.dequeueConfiguredReusableCell(using: rowCellReg, for: indexPath, item: item)
        }

        dataSource.supplementaryViewProvider = { cv, kind, indexPath in
            guard kind == SidebarDividerView.elementKind else { return nil }
            return cv.dequeueConfiguredReusableSupplementary(using: dividerReg, for: indexPath)
        }
    }

    private func makeLayout() -> UICollectionViewCompositionalLayout {
        UICollectionViewCompositionalLayout { [weak self] sectionIndex, _ in
            guard let section = self?.dataSource?.snapshot().sectionIdentifiers[safe: sectionIndex] else { return nil }
            let isCompact = self?.widthMode == .compactIcons

            if section == .iconOnly {
                let itemSize = NSCollectionLayoutSize(widthDimension: .absolute(40), heightDimension: .absolute(36))
                let item = NSCollectionLayoutItem(layoutSize: itemSize)
                let groupSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .absolute(38))
                let group = NSCollectionLayoutGroup.horizontal(layoutSize: groupSize, subitems: [item])
                group.interItemSpacing = .fixed(4)
                let sec = NSCollectionLayoutSection(group: group)
                sec.contentInsets = NSDirectionalEdgeInsets(top: 4, leading: 8, bottom: 4, trailing: 8)
                return sec
            }

            let rowHeight: CGFloat = isCompact ? 36 : 32
            let itemSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .absolute(rowHeight))
            let item = NSCollectionLayoutItem(layoutSize: itemSize)
            let group = NSCollectionLayoutGroup.vertical(layoutSize: itemSize, subitems: [item])
            let sec = NSCollectionLayoutSection(group: group)
            sec.interGroupSpacing = 2
            sec.contentInsets = NSDirectionalEdgeInsets(top: 4, leading: 6, bottom: 4, trailing: 6)

            if section == .unpinned || section == .catalog {
                let headerSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .absolute(9))
                let header = NSCollectionLayoutBoundarySupplementaryItem(
                    layoutSize: headerSize,
                    elementKind: SidebarDividerView.elementKind,
                    alignment: .top
                )
                sec.boundarySupplementaryItems = [header]
            }
            return sec
        }
    }

    private func configureFixedFooter() {
        footerDivider.translatesAutoresizingMaskIntoConstraints = false
        footerDivider.backgroundColor = .separator
        view.addSubview(footerDivider)

        fixedFooterStack.axis = .vertical
        fixedFooterStack.spacing = 4
        fixedFooterStack.translatesAutoresizingMaskIntoConstraints = false
        fixedFooterStack.accessibilityIdentifier = "trove.sidebar.fixed-bottom"
        view.addSubview(fixedFooterStack)

        configureFooterButton(
            targetStatusButton,
            title: "Local Library",
            symbol: "externaldrive.connected.to.line.below",
            id: "trove.sidebar.fixed.target-status"
        )
        targetStatusButton.onOpen = { [weak self] in self?.host.onOpenTargetConfiguration?() }
        targetStatusButton.titleLabel?.lineBreakMode = .byTruncatingTail

        configureFooterButton(
            routesButton,
            title: "Routes",
            symbol: "point.3.connected.trianglepath.dotted",
            id: "trove.sidebar.fixed.routes"
        )
        routesButton.addTarget(self, action: #selector(handleRoutesTapped), for: .touchUpInside)
        configureFooterButton(
            jobsButton,
            title: "Jobs",
            symbol: "tray.full",
            id: "trove.sidebar.fixed.jobs"
        )
        jobsButton.addTarget(self, action: #selector(handleJobsTapped), for: .touchUpInside)

        jobsBadgeLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .semibold)
        jobsBadgeLabel.textAlignment = .center
        jobsBadgeLabel.layer.cornerRadius = 8
        jobsBadgeLabel.clipsToBounds = true
        jobsBadgeLabel.isHidden = true
        jobsBadgeLabel.translatesAutoresizingMaskIntoConstraints = false
        jobsBadgeLabel.accessibilityIdentifier = "trove.sidebar.fixed.jobs-badge"
        jobsButton.addSubview(jobsBadgeLabel)

        NSLayoutConstraint.activate([
            jobsBadgeLabel.trailingAnchor.constraint(equalTo: jobsButton.trailingAnchor, constant: -8),
            jobsBadgeLabel.centerYAnchor.constraint(equalTo: jobsButton.centerYAnchor),
            jobsBadgeLabel.heightAnchor.constraint(equalToConstant: 16),
            jobsBadgeLabel.widthAnchor.constraint(greaterThanOrEqualToConstant: 20),
        ])

        fixedFooterStack.addArrangedSubview(targetStatusButton)
        if host.library != nil {
            configureFooterButton(onlineButton, title: "Media", symbol: "play.rectangle.on.rectangle",
                                  id: "trove.sidebar.media")
            onlineButton.addTarget(self, action: #selector(openMedia), for: .touchUpInside)
            fixedFooterStack.addArrangedSubview(onlineButton)
        }
        fixedFooterStack.addArrangedSubview(routesButton)
        fixedFooterStack.addArrangedSubview(jobsButton)
    }

    private func configureFooterButton(
        _ button: UIButton,
        title: String,
        symbol: String,
        id: String
    ) {
        var config = UIButton.Configuration.plain()
        config.title = title
        config.image = UIImage(systemName: symbol)
        config.preferredSymbolConfigurationForImage = UIImage.SymbolConfiguration(pointSize: 13, weight: .regular)
        config.imagePadding = 8
        config.contentInsets = NSDirectionalEdgeInsets(top: 6, leading: 10, bottom: 6, trailing: 10)
        config.baseForegroundColor = .secondaryLabel
        config.background.backgroundColor = .clear
        config.background.cornerRadius = 6
        config.titleLineBreakMode = .byTruncatingTail
        config.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 12.5, weight: .regular)
            return attrs
        }
        button.configuration = config
        button.tintColor = .secondaryLabel
        button.backgroundColor = .clear
        button.contentHorizontalAlignment = .leading
        button.layer.cornerRadius = 6
        button.accessibilityIdentifier = id
        button.heightAnchor.constraint(equalToConstant: 32).isActive = true
    }

    private func installConstraints() {
        NSLayoutConstraint.activate([
            headerBar.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            headerBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            headerBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            headerBar.heightAnchor.constraint(equalToConstant: 40),

            collectionView.topAnchor.constraint(equalTo: headerBar.bottomAnchor),
            collectionView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            collectionView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            collectionView.bottomAnchor.constraint(equalTo: footerDivider.topAnchor),

            footerDivider.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 8),
            footerDivider.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -8),
            footerDivider.heightAnchor.constraint(equalToConstant: 1.0 / max(1.0, UIScreen.main.scale)),
            footerDivider.bottomAnchor.constraint(equalTo: fixedFooterStack.topAnchor, constant: -6),

            fixedFooterStack.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 6),
            fixedFooterStack.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -6),
            fixedFooterStack.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -8),
        ])
    }

    // MARK: - Snapshot Rendering

    private func applyWorkspace(_ snapshot: WorkspaceSnapshot) {
        let previous = currentWorkspace
        currentWorkspace = snapshot
        updateFooterSelection(snapshot)
        reloadSnapshot(previous: previous)
    }

    private func updateFooterSelection(_ snapshot: WorkspaceSnapshot) {
        let activeFixed = snapshot.activeFixedEntry
        applyFooterSelection(to: routesButton, selected: activeFixed == .routes)
        applyFooterSelection(to: jobsButton, selected: activeFixed == .jobs)
        applyFooterSelection(to: onlineButton, selected: false)

        if let jobsEntry = snapshot.fixedBottom.first(where: { $0.kind == .jobs }),
           let badge = jobsEntry.jobsBadge,
           badge.activeCount > 0 || badge.hasError
        {
            jobsBadgeLabel.isHidden = false
            jobsBadgeLabel.text = badge.activeCount > 0 ? " \(badge.activeCount) " : " ! "
            jobsBadgeLabel.backgroundColor = badge.hasError ? .systemRed : .tintColor
            jobsBadgeLabel.textColor = .white
        } else {
            jobsBadgeLabel.isHidden = true
        }
    }

    private func applyFooterSelection(to button: UIButton, selected: Bool) {
        guard var config = button.configuration else { return }
        config.baseForegroundColor = selected ? .tintColor : .secondaryLabel
        config.background.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.14) : .clear
        config.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .systemFont(ofSize: 12.5, weight: selected ? .medium : .regular)
            return attrs
        }
        button.configuration = config
        button.tintColor = selected ? .tintColor : .secondaryLabel
        button.backgroundColor = .clear
    }

    private func updateWidthModeAppearance() {
        guard isViewLoaded else { return }
        let isCompact = widthMode == .compactIcons
        appTitleLabel.isHidden = isCompact
        newViewHeaderButton.isHidden = isCompact
        routesButton.configuration?.title = isCompact ? nil : "Routes"
        onlineButton.configuration?.title = isCompact ? nil : "Media"
        jobsButton.configuration?.title = isCompact ? nil : "Jobs"
        updateTargetStatusButton()
        collectionView.collectionViewLayout.invalidateLayout()
        reloadSnapshot()
    }

    private func updateTargetStatusButton() {
        guard isViewLoaded else { return }
        let isCompact = widthMode == .compactIcons
        let status = LibraryConnectionStatus(target: currentTargetStatus, connection: currentConnection)
        status.apply(to: targetStatusButton, compact: isCompact)
    }

    private func reloadSnapshot(previous: WorkspaceSnapshot? = nil) {
        guard isViewLoaded else { return }
        var snap = NSDiffableDataSourceSnapshot<Section, Item>()
        guard let ws = currentWorkspace else {
            dataSource.apply(snap, animatingDifferences: false)
            return
        }

        let sidebar = ws.sidebar
        let iconItems = sidebar.iconOnlyTabs.map { Item.tab(tabId: $0.tabId, pinState: .iconOnly) }
        let normalItems = sidebar.normalTabs.map { Item.tab(tabId: $0.tabId, pinState: .normal) }
        let unpinnedItems = sidebar.unpinnedTabs.map { Item.tab(tabId: $0.tabId, pinState: .unpinned) }

        if !iconItems.isEmpty {
            snap.appendSections([.iconOnly])
            snap.appendItems(iconItems, toSection: .iconOnly)
        }
        if !normalItems.isEmpty {
            snap.appendSections([.normal])
            snap.appendItems(normalItems, toSection: .normal)
        }
        if !unpinnedItems.isEmpty {
            snap.appendSections([.unpinned])
            snap.appendItems(unpinnedItems, toSection: .unpinned)
        }

        // Surface any builtin preset or persisted custom `trove:view` not currently opened as a tab.
        // Normalize aliases (e.g. preset `imported_file` vs tab `imported-file`) and suppress
        // persisted directory mounts already represented by an open builtin tab to avoid duplicates.
        let openCanonicalViewIds: Set<String> = Set(ws.tabs.values.compactMap { tab in
            switch tab.kind {
            case let .independent(viewId): return Self.canonicalViewId(for: viewId)
            case let .split(_, sourceViewId): return Self.canonicalViewId(for: sourceViewId)
            }
        })

        var builtinsByCanonicalId: [String: AppBuiltinViewPreset] = [:]
        var openLinkedPersistedIds: Set<String> = []
        for preset in currentCatalog.builtin {
            let canonical = Self.canonicalViewId(for: preset.id)
            if builtinsByCanonicalId[canonical] == nil {
                builtinsByCanonicalId[canonical] = preset
            }
            if openCanonicalViewIds.contains(canonical),
               case let .directory(viewId: linkedId?, _) = preset.spec.source
            {
                openLinkedPersistedIds.insert(linkedId)
            }
        }

        var emittedCanonicalIds = openCanonicalViewIds
        var catalogItems: [Item] = []
        for presetId in Self.builtinOrder {
            if emittedCanonicalIds.insert(presetId).inserted {
                let title = builtinsByCanonicalId[presetId]?.spec.name ?? Self.defaultTitle(forBuiltin: presetId)
                catalogItems.append(.catalogView(viewId: presetId, title: title))
            }
        }
        for preset in currentCatalog.builtin {
            let canonical = Self.canonicalViewId(for: preset.id)
            if emittedCanonicalIds.insert(canonical).inserted {
                catalogItems.append(.catalogView(viewId: canonical, title: preset.spec.name))
            }
        }
        for record in currentCatalog.persisted where record.enabled {
            guard !openLinkedPersistedIds.contains(record.itemId) else { continue }
            let canonical = Self.canonicalViewId(for: record.itemId)
            if emittedCanonicalIds.insert(canonical).inserted {
                catalogItems.append(.catalogView(viewId: record.itemId, title: record.spec.name))
            }
        }

        if !catalogItems.isEmpty {
            snap.appendSections([.catalog])
            snap.appendItems(catalogItems, toSection: .catalog)
        }

        // The diffable identity is stable across title, selection and width changes.
        let existing = Set(dataSource.snapshot().itemIdentifiers)
        let changed = snap.itemIdentifiers.filter { item in
            guard existing.contains(item) else { return false }
            guard let previous else { return true }
            guard case let .tab(id, _) = item else { return false }
            let wasSelected = previous.activeFixedEntry == nil && previous.activeTabId == id
            let selected = ws.activeFixedEntry == nil && ws.activeTabId == id
            return wasSelected != selected || previous.tabs[id]?.title != ws.tabs[id]?.title
                || previous.tabs[id]?.kind != ws.tabs[id]?.kind
        }
        snap.reconfigureItems(changed)
        dataSource.apply(snap, animatingDifferences: false)
    }

    // MARK: - Actions

    @objc private func handleToggleWidth() {
        toggleWidthMode()
    }

    @objc private func handleNewView() {
        host.onOpenViewEditor?(nil)
    }

    @objc private func handleRoutesTapped() {
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .routes))
            host.onOpenManagementSection?(.routes)
        }
    }

    @objc private func openMedia() {
        guard let browser = host.onlineMedia, presentedViewController == nil else { return }
        let root = MediaSourcesController(browser: browser)
        let navigation = UINavigationController(rootViewController: root)
        navigation.modalPresentationStyle = .fullScreen
        present(navigation, animated: true)
    }

    @objc private func handleJobsTapped() {
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .jobs))
            host.onOpenManagementSection?(.jobs)
        }
    }

    // MARK: - Symbol & Canonical Alias Helpers

    static func canonicalViewId(for rawId: String) -> String {
        let trimmed = rawId.trimmingCharacters(in: .whitespacesAndNewlines)
        switch trimmed.lowercased() {
        case "imported-file", "imported_file": return "imported-file"
        case "recent_imports", "recent-imports": return "recent_imports"
        case "subscriptions": return "subscriptions"
        case "rated": return "rated"
        case "native": return "native"
        case "stash": return "stash"
        case "similar": return "similar"
        default: return trimmed
        }
    }

    static func symbolName(for tab: WorkspaceTab) -> String {
        switch tab.kind {
        case let .independent(viewId):
            return symbolName(forViewId: viewId)
        case .split:
            return "rectangle.split.2x1"
        }
    }

    static func symbolName(forViewId viewId: String) -> String {
        switch canonicalViewId(for: viewId) {
        case "subscriptions": return "dot.radiowaves.left.and.right"
        case "recent_imports": return "clock.arrow.circlepath"
        case "rated": return "star"
        case "native": return "folder"
        case "imported-file": return "doc.on.doc"
        case "stash": return "tray.and.arrow.down"
        case "similar": return "square.on.square"
        default: return "square.grid.2x2"
        }
    }

    static func defaultTitle(forBuiltin id: String) -> String {
        switch canonicalViewId(for: id) {
        case "subscriptions": return "Subscriptions"
        case "recent_imports": return "Recent Imports"
        case "rated": return "Rated"
        case "native": return "Native"
        case "imported-file": return "Imported Files"
        case "stash": return "Stash"
        case "similar": return "Similar"
        default: return id
        }
    }
}

// MARK: - UICollectionViewDelegate & Context Menus

extension SidebarViewController: UICollectionViewDelegate {
    func collectionView(_ collectionView: UICollectionView, didSelectItemAt indexPath: IndexPath) {
        collectionView.deselectItem(at: indexPath, animated: false)
        guard let item = dataSource.itemIdentifier(for: indexPath) else { return }
        switch item {
        case let .tab(tabId, _):
            Task { @MainActor in
                _ = await host.dispatchWorkspace(.selectTab(tabId: tabId))
            }
        case let .catalogView(viewId, title):
            Task { @MainActor in
                let tabId = "tab-\(viewId)-\(UUID().uuidString.prefix(6))"
                _ = await host.dispatchWorkspace(.addViewTab(
                    tabId: tabId,
                    viewId: viewId,
                    title: title,
                    layout: nil,
                    select: true
                ))
            }
        }
    }

    func collectionView(
        _ collectionView: UICollectionView,
        contextMenuConfigurationForItemsAt indexPaths: [IndexPath],
        point: CGPoint
    ) -> UIContextMenuConfiguration? {
        guard let indexPath = indexPaths.first,
              let item = dataSource.itemIdentifier(for: indexPath),
              case let .tab(tabId, currentPin) = item,
              let tab = currentWorkspace?.tabs[tabId]
        else {
            return nil
        }

        return UIContextMenuConfiguration(actionProvider: { [weak self] _ in
            guard let self else { return nil }
            var actions: [UIAction] = []
            if currentPin != .iconOnly {
                actions.append(UIAction(title: "Pin as Icon", image: UIImage(systemName: "pin.square")) { _ in
                    self.moveTab(tabId: tabId, to: .iconOnly)
                })
            }
            if currentPin != .normal {
                actions.append(UIAction(title: "Pin to Sidebar", image: UIImage(systemName: "pin")) { _ in
                    self.moveTab(tabId: tabId, to: .normal)
                })
            }
            if currentPin != .unpinned {
                actions.append(UIAction(title: "Unpin", image: UIImage(systemName: "pin.slash")) { _ in
                    self.moveTab(tabId: tabId, to: .unpinned)
                })
            }
            if case let .independent(viewId) = tab.kind {
                actions.append(UIAction(title: "Edit View…", image: UIImage(systemName: "slider.horizontal.3")) { _ in
                    self.host.onOpenViewEditor?(viewId)
                })
            }
            if currentPin == .unpinned || tab.isSplitTab {
                actions.append(UIAction(title: "Close Tab", image: UIImage(systemName: "xmark"), attributes: .destructive) { _ in
                    Task { @MainActor in
                        _ = await self.host.dispatchWorkspace(.closeTab(tabId: tabId))
                    }
                })
            }
            return UIMenu(children: actions)
        })
    }
}

// MARK: - Native UICollectionView Drag & Drop Reorder / Cross-Section Pin State / PaneTree Drop (B02)

extension SidebarViewController: UICollectionViewDragDelegate, UICollectionViewDropDelegate {
    /// Produces the unified `WorkspaceDragPayload` drag item for a sidebar item (used by BOTH
    /// `UICollectionViewDragDelegate` and XCTest Sidebar -> PaneTree drop verification).
    func dragItem(for item: Item) -> UIDragItem? {
        switch item {
        case let .tab(tabId, pinState):
            let primaryPaneId = currentWorkspace?.tabs[tabId]?.root.collectPanes().first?.paneId
            let payload = WorkspaceDragPayload.sidebarTab(
                tabId: tabId,
                pinState: pinState,
                primaryPaneId: primaryPaneId
            )
            let provider = NSItemProvider(object: tabId as NSString)
            let dragItem = UIDragItem(itemProvider: provider)
            dragItem.localObject = payload
            return dragItem
        case let .catalogView(viewId, title):
            let payload = WorkspaceDragPayload.catalogView(viewId: viewId, title: title)
            let provider = NSItemProvider(object: viewId as NSString)
            let dragItem = UIDragItem(itemProvider: provider)
            dragItem.localObject = payload
            return dragItem
        }
    }

    func dragItems(for indexPath: IndexPath) -> [UIDragItem] {
        guard let item = dataSource.itemIdentifier(for: indexPath),
              let dragItem = dragItem(for: item)
        else {
            return []
        }
        return [dragItem]
    }

    func collectionView(
        _ collectionView: UICollectionView,
        itemsForBeginning session: any UIDragSession,
        at indexPath: IndexPath
    ) -> [UIDragItem] {
        dragItems(for: indexPath)
    }

    func collectionView(
        _ collectionView: UICollectionView,
        dropSessionDidUpdate session: any UIDropSession,
        withDestinationIndexPath destinationIndexPath: IndexPath?
    ) -> UICollectionViewDropProposal {
        guard session.localDragSession != nil,
              let payload = session.items.first?.localObject as? WorkspaceDragPayload,
              case .sidebarTab = payload
        else {
            return UICollectionViewDropProposal(operation: .forbidden)
        }
        if let dest = destinationIndexPath,
           let section = dataSource.snapshot().sectionIdentifiers[safe: dest.section],
           section == .catalog
        {
            return UICollectionViewDropProposal(operation: .forbidden)
        }
        return UICollectionViewDropProposal(operation: .move, intent: .insertAtDestinationIndexPath)
    }

    func collectionView(
        _ collectionView: UICollectionView,
        performDropWith coordinator: any UICollectionViewDropCoordinator
    ) {
        guard let payload = coordinator.items.first?.dragItem.localObject as? WorkspaceDragPayload,
              case let .sidebarTab(tabId, sourcePin, _) = payload
        else {
            return
        }

        let sections = dataSource.snapshot().sectionIdentifiers
        let dest = coordinator.destinationIndexPath
        let destSection: Section
        let targetIndex: Int
        if let dest, let sec = sections[safe: dest.section], sec != .catalog {
            destSection = sec
            targetIndex = dest.item
        } else {
            destSection = Self.section(for: sourcePin)
            targetIndex = max(0, dataSource.snapshot().numberOfItems(inSection: destSection) - 1)
        }

        let targetPin = Self.pinState(for: destSection)
        if targetPin == sourcePin {
            reorderTab(tabId: tabId, targetIndex: targetIndex)
        } else {
            moveTab(tabId: tabId, to: targetPin, targetIndex: targetIndex)
        }
    }

    private static func section(for pin: SidebarPinState) -> Section {
        switch pin {
        case .iconOnly: return .iconOnly
        case .normal: return .normal
        case .unpinned: return .unpinned
        }
    }

    private static func pinState(for section: Section) -> SidebarPinState {
        switch section {
        case .iconOnly: return .iconOnly
        case .normal, .catalog: return .normal
        case .unpinned: return .unpinned
        }
    }
}

// MARK: - Sidebar Cells & Hairline Divider

private final class SidebarIconCell: UICollectionViewCell {
    private let iconView = UIImageView()
    private let closeButton = UIButton(type: .system)
    private var onClose: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.layer.cornerRadius = 8
        iconView.contentMode = .scaleAspectFit
        iconView.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(iconView)

        closeButton.setImage(UIImage(systemName: "xmark.circle.fill"), for: .normal)
        closeButton.tintColor = .secondaryLabel
        closeButton.isHidden = true
        closeButton.translatesAutoresizingMaskIntoConstraints = false
        closeButton.addTarget(self, action: #selector(handleClose), for: .touchUpInside)
        contentView.addSubview(closeButton)

        NSLayoutConstraint.activate([
            iconView.centerXAnchor.constraint(equalTo: contentView.centerXAnchor),
            iconView.centerYAnchor.constraint(equalTo: contentView.centerYAnchor),
            iconView.widthAnchor.constraint(equalToConstant: 18),
            iconView.heightAnchor.constraint(equalToConstant: 18),

            closeButton.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 1),
            closeButton.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -1),
            closeButton.widthAnchor.constraint(equalToConstant: 14),
            closeButton.heightAnchor.constraint(equalToConstant: 14),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(tab: WorkspaceTab, selected: Bool, onClose: @escaping () -> Void) {
        self.onClose = onClose
        let symbolConfig = UIImage.SymbolConfiguration(pointSize: 14, weight: .regular)
        iconView.image = UIImage(systemName: SidebarViewController.symbolName(for: tab), withConfiguration: symbolConfig)
        iconView.tintColor = selected ? .tintColor : .secondaryLabel
        contentView.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.14) : .clear
        closeButton.isHidden = !(selected && tab.isSplitTab)
        accessibilityIdentifier = "trove.sidebar.icon.\(tab.tabId)"
        accessibilityLabel = tab.title
    }

    @objc private func handleClose() {
        onClose?()
    }
}

private final class SidebarRowCell: UICollectionViewCell {
    private let iconView = UIImageView()
    private let titleLabel = UILabel()
    private let closeButton = UIButton(type: .system)
    private var onClose: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.layer.cornerRadius = 6

        iconView.contentMode = .scaleAspectFit
        iconView.translatesAutoresizingMaskIntoConstraints = false

        titleLabel.font = .systemFont(ofSize: 13, weight: .regular)
        titleLabel.lineBreakMode = .byTruncatingTail
        titleLabel.translatesAutoresizingMaskIntoConstraints = false

        closeButton.setImage(UIImage(systemName: "xmark"), for: .normal)
        closeButton.tintColor = .secondaryLabel
        closeButton.translatesAutoresizingMaskIntoConstraints = false
        closeButton.addTarget(self, action: #selector(handleClose), for: .touchUpInside)

        contentView.addSubview(iconView)
        contentView.addSubview(titleLabel)
        contentView.addSubview(closeButton)

        NSLayoutConstraint.activate([
            iconView.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 10),
            iconView.centerYAnchor.constraint(equalTo: contentView.centerYAnchor),
            iconView.widthAnchor.constraint(equalToConstant: 16),
            iconView.heightAnchor.constraint(equalToConstant: 16),

            titleLabel.leadingAnchor.constraint(equalTo: iconView.trailingAnchor, constant: 8),
            titleLabel.centerYAnchor.constraint(equalTo: contentView.centerYAnchor),
            titleLabel.trailingAnchor.constraint(lessThanOrEqualTo: closeButton.leadingAnchor, constant: -4),

            closeButton.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -6),
            closeButton.centerYAnchor.constraint(equalTo: contentView.centerYAnchor),
            closeButton.widthAnchor.constraint(equalToConstant: 20),
            closeButton.heightAnchor.constraint(equalToConstant: 20),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        title: String,
        symbolName: String,
        selected: Bool,
        compact: Bool,
        showClose: Bool,
        accessibilityId: String,
        onClose: (() -> Void)? = nil
    ) {
        self.onClose = onClose
        let symbolConfig = UIImage.SymbolConfiguration(pointSize: 13.5, weight: .regular)
        iconView.image = UIImage(systemName: symbolName, withConfiguration: symbolConfig)
        iconView.tintColor = selected ? .tintColor : .secondaryLabel
        titleLabel.text = title
        titleLabel.isHidden = compact
        titleLabel.font = .systemFont(ofSize: 13, weight: selected ? .semibold : .regular)
        titleLabel.textColor = selected ? .tintColor : .label
        contentView.backgroundColor = selected ? UIColor.tintColor.withAlphaComponent(0.14) : .clear
        closeButton.isHidden = !showClose
        accessibilityIdentifier = accessibilityId
        accessibilityLabel = title
    }

    @objc private func handleClose() {
        onClose?()
    }
}

private final class SidebarDividerView: UICollectionReusableView {
    static let elementKind = "trove.sidebar.divider"
    private let line = UIView()

    override init(frame: CGRect) {
        super.init(frame: frame)
        line.backgroundColor = .separator
        line.translatesAutoresizingMaskIntoConstraints = false
        addSubview(line)
        NSLayoutConstraint.activate([
            line.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 10),
            line.trailingAnchor.constraint(equalTo: trailingAnchor, constant: -10),
            line.centerYAnchor.constraint(equalTo: centerYAnchor),
            line.heightAnchor.constraint(equalToConstant: 1.0 / max(1.0, UIScreen.main.scale)),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }
}

private extension Array {
    subscript(safe index: Int) -> Element? {
        indices.contains(index) ? self[index] : nil
    }
}
