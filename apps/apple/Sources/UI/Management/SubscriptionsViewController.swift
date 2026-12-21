import UIKit

/// Pure-UIKit P4 Subscriptions Management controller (C01, C02, C03, F04).
/// Displays provider-grouped sections with per-group pagination, capability-driven Add/Edit forms,
/// inline future-schedule toggles, Run Now tracking (`request_id` vs `run_command_id` + Withdraw vs Cancel),
/// live progress mirror without mutating config or settled history, and capability-gated Paid Sync modal.
@MainActor
final class SubscriptionsViewController: UIViewController {
    enum Item: Hashable, Sendable {
        case subscription(providerId: String, subscriptionId: String)
        case emptyGroupPlaceholder(providerId: String)
        case loadMore(providerId: String)
    }

    let host: UiHostController
    /// Callback when the user clicks "View Job" on a running subscription.
    var onJumpToJob: ((String) -> Void)?

    private(set) var currentSnapshot: SubscriptionOpsSnapshot?
    private(set) var currentRoutesSnapshot: RouteOpsSnapshot?
    private(set) var activeViewConfiguration: SubscriptionViewConfiguration = .defaultAll
    private(set) var presentedEditorSheet: SubscriptionEditorSheetViewController?
    private(set) var presentedPaidSyncModal: PaidSyncModalViewController?

    /// Auditable incremental-update counters (F04): proves progress ticks & settlement NEVER call full `reloadData()`
    /// and ONLY reconfigure the exact affected row(s)!
    private(set) var fullReloadCount: Int = 0
    private(set) var lastReconfiguredItems: [Item] = []
    private(set) var totalReconfiguredItemCount: Int = 0

    private var managementToken: UUID?
    private var managementClearedToken: UUID?
    let observerId = "apple-subs-\(UUID().uuidString.prefix(8))"
    private(set) var acquiredObservationKeys: Set<JobObservationKey> = []
    private var autoLoadedGroupIds: Set<String> = []
    private var isObservingVisible = false
    private var didInitialLoad = false

    private let headerBar = UIView()
    private let titleLabel = UILabel()
    let refreshButton = UIButton(type: .system)
    let reconcileButton = UIButton(type: .system)

    let errorBannerView = UIView()
    let errorBannerLabel = UILabel()
    let receiptBannerView = UIView()
    let receiptBannerLabel = UILabel()

    var collectionView: UICollectionView!
    private var dataSource: UICollectionViewDiffableDataSource<String, Item>!
    private var groupsById: [String: ProviderGroupState] = [:]
    private var rowsByKey: [String: SubscriptionRowState] = [:]
    private var previousGroupsById: [String: ProviderGroupState] = [:]
    private var previousRowsByKey: [String: SubscriptionRowState] = [:]
    private var previousViewConfiguration: SubscriptionViewConfiguration = .defaultAll

    init(host: UiHostController) {
        self.host = host
        super.init(nibName: nil, bundle: nil)
        title = "Subscriptions"
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        let host = self.host
        let token = managementToken
        let clearedToken = managementClearedToken
        Task { @MainActor in
            if let token { host.removeManagementObserver(token) }
            if let clearedToken { host.removeManagementClearedObserver(clearedToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.management.subscriptions"

        configureHeaderAndBanners()
        configureCollectionView()
        installConstraints()

        managementToken = host.observeManagement { [weak self] mgmt in
            self?.applyManagementSnapshot(mgmt)
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            self?.handleManagementCleared()
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        isObservingVisible = true
        _ = try? host.ensureManagementSession()
        if !didInitialLoad, host.managementDriver != nil {
            didInitialLoad = true
            Task { @MainActor in
                await hydrateSubscriptionsAndRoutes()
            }
        }
        syncActiveObservations()
    }

    /// Independently hydrates BOTH subscription provider groups AND route nodes/pools regardless of cold-start order (C04).
    func hydrateSubscriptionsAndRoutes() async {
        _ = try? host.ensureManagementSession()
        _ = await host.dispatchSubscription(.loadProviderGroups)
        _ = await host.dispatchRoute(.loadRoutes)
    }

    /// Applies the active composed `trove:view` definition (configured columns & actions) to this controller (F04).
    /// When the progress column is hidden, immediately releases all live progress observers without cancelling jobs!
    func applyViewConfiguration(_ configuration: SubscriptionViewConfiguration) {
        let changed = (activeViewConfiguration != configuration)
        activeViewConfiguration = configuration
        title = configuration.title
        if isViewLoaded {
            titleLabel.text = configuration.title
        }
        syncActiveObservations()
        if changed, isViewLoaded, let subs = currentSnapshot {
            applyCollectionSnapshot(subs.groups)
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        releaseAllObservations()
    }

    override func willMove(toParent parent: UIViewController?) {
        super.willMove(toParent: parent)
        if parent == nil {
            releaseAllObservations()
        }
    }

    // MARK: - Public Testable Entry Points

    func openAddSubscriptionSheet(for providerId: String) -> SubscriptionEditorSheetViewController? {
        guard activeViewConfiguration.showAddAction,
              let group = groupsById[providerId],
              group.canAddSubscription
        else { return nil }
        let sheet = SubscriptionEditorSheetViewController(
            host: host,
            group: group,
            existingRow: nil,
            routes: currentRoutesSnapshot
        )
        presentedEditorSheet = sheet
        presentSheetIfAttached(sheet)
        return sheet
    }

    func openEditSubscriptionSheet(for providerId: String, subscriptionId: String) -> SubscriptionEditorSheetViewController? {
        guard activeViewConfiguration.showEditAction,
              let group = groupsById[providerId],
              let row = group.entries.first(where: { $0.subscriptionId == subscriptionId })
        else { return nil }
        let sheet = SubscriptionEditorSheetViewController(
            host: host,
            group: group,
            existingRow: row,
            routes: currentRoutesSnapshot
        )
        presentedEditorSheet = sheet
        presentSheetIfAttached(sheet)
        return sheet
    }

    func openPaidSyncModal(for providerId: String) -> PaidSyncModalViewController? {
        guard activeViewConfiguration.showSyncPaidAction,
              let group = groupsById[providerId],
              group.supportsPaidSync
        else { return nil }
        let modal = PaidSyncModalViewController(
            host: host,
            group: group,
            routes: currentRoutesSnapshot
        )
        presentedPaidSyncModal = modal
        presentSheetIfAttached(modal)
        return modal
    }

    /// Immediately clears all cached subscription & modal state on auth revocation or session replacement (3B-P0-4).
    private func handleManagementCleared() {
        currentSnapshot = nil
        currentRoutesSnapshot = nil
        groupsById.removeAll()
        rowsByKey.removeAll()
        previousGroupsById.removeAll()
        previousRowsByKey.removeAll()
        lastReconfiguredItems.removeAll()
        autoLoadedGroupIds.removeAll()
        acquiredObservationKeys.removeAll()
        didInitialLoad = false
        errorBannerView.isHidden = true
        receiptBannerView.isHidden = true
        if let editor = presentedEditorSheet {
            if editor.presentingViewController != nil || editor.navigationController?.presentingViewController != nil {
                editor.dismiss(animated: false)
            }
            presentedEditorSheet = nil
        }
        if let paid = presentedPaidSyncModal {
            if paid.presentingViewController != nil || paid.navigationController?.presentingViewController != nil {
                paid.dismiss(animated: false)
            }
            presentedPaidSyncModal = nil
        }
        if isViewLoaded {
            applyCollectionSnapshot([])
        }
    }

    func releaseAllObservations() {
        isObservingVisible = false
        guard !acquiredObservationKeys.isEmpty else { return }
        let keys = Array(acquiredObservationKeys)
        acquiredObservationKeys.removeAll()
        let observer = observerId
        let host = self.host
        Task { @MainActor in
            for key in keys {
                _ = await host.dispatchActivity(.releaseObservation(key: key, observerId: observer))
            }
        }
    }

    // MARK: - Snapshot Application

    private func applyManagementSnapshot(_ mgmt: ManagementSnapshot) {
        currentRoutesSnapshot = mgmt.routes
        let subs = mgmt.subscriptions
        currentSnapshot = subs

        if let err = subs.lastError {
            errorBannerView.isHidden = false
            errorBannerLabel.text = "[\(err.code.rawValue)] \(err.message)"
        } else {
            errorBannerView.isHidden = true
        }

        if let receipt = subs.lastPaidSyncReceipt {
            receiptBannerView.isHidden = false
            receiptBannerLabel.text = "Paid Sync Applied (\(receipt.previewId)): created \(receipt.createdCount), reused \(receipt.reusedCount), paused \(receipt.pausedCount), conflicts \(receipt.conflictCount)\(receipt.duplicate ? " [duplicate]" : "")"
        } else {
            receiptBannerView.isHidden = true
        }

        groupsById = Dictionary(uniqueKeysWithValues: subs.groups.map { ($0.providerId, $0) })
        rowsByKey.removeAll()
        for group in subs.groups {
            for row in group.entries {
                rowsByKey["\(group.providerId)::\(row.subscriptionId)"] = row
            }
        }

        applyCollectionSnapshot(subs.groups)
        syncActiveObservations()

        // 3B-P1-8: Automatically load initial group pages for non-empty provider groups whose rows aren't fetched yet.
        if !subs.closed {
            var groupsToLoad: [String] = []
            for group in subs.groups {
                if group.totalSubscriptionCount > 0,
                   group.entries.isEmpty,
                   !group.loadingPage,
                   !autoLoadedGroupIds.contains(group.providerId)
                {
                    autoLoadedGroupIds.insert(group.providerId)
                    groupsToLoad.append(group.providerId)
                }
            }
            if !groupsToLoad.isEmpty {
                let host = self.host
                Task { @MainActor in
                    for providerId in groupsToLoad {
                        _ = await host.dispatchSubscription(.loadGroupPage(providerId: providerId, reset: true))
                    }
                }
            }
        }
    }

    private func applyCollectionSnapshot(_ groups: [ProviderGroupState]) {
        guard isViewLoaded else { return }
        var snap = NSDiffableDataSourceSnapshot<String, Item>()
        for group in groups {
            snap.appendSections([group.providerId])
            var items: [Item] = group.entries.map {
                Item.subscription(providerId: group.providerId, subscriptionId: $0.subscriptionId)
            }
            if items.isEmpty {
                items.append(.emptyGroupPlaceholder(providerId: group.providerId))
            }
            if group.hasMore {
                items.append(.loadMore(providerId: group.providerId))
            }
            snap.appendItems(items, toSection: group.providerId)
        }

        // F04: Incremental per-row diff/reconfigure — NEVER call `collectionView.reloadData()`!
        let existingItems = Set(dataSource.snapshot().itemIdentifiers)
        let configChanged = (activeViewConfiguration != previousViewConfiguration)
        var changedItems: [Item] = []

        for group in groups {
            let oldGroup = previousGroupsById[group.providerId]
            for row in group.entries {
                let item = Item.subscription(providerId: group.providerId, subscriptionId: row.subscriptionId)
                guard existingItems.contains(item) else { continue }
                let key = "\(group.providerId)::\(row.subscriptionId)"
                if configChanged || previousRowsByKey[key] != row {
                    changedItems.append(item)
                }
            }
            let placeholder = Item.emptyGroupPlaceholder(providerId: group.providerId)
            if group.entries.isEmpty && existingItems.contains(placeholder) {
                if oldGroup?.canAddSubscription != group.canAddSubscription
                    || oldGroup?.unavailableReason != group.unavailableReason
                {
                    changedItems.append(placeholder)
                }
            }
            let loadMore = Item.loadMore(providerId: group.providerId)
            if group.hasMore && existingItems.contains(loadMore) {
                if oldGroup?.loadingPage != group.loadingPage || oldGroup?.hasMore != group.hasMore {
                    changedItems.append(loadMore)
                }
            }
        }

        let currentSnap = dataSource.snapshot()
        let structureUnchanged = currentSnap.sectionIdentifiers == snap.sectionIdentifiers
            && currentSnap.itemIdentifiers == snap.itemIdentifiers
        let anyHeaderChanged = configChanged || groups.contains { group in
            Self.groupHeaderChanged(old: previousGroupsById[group.providerId], new: group)
        }
        if structureUnchanged && changedItems.isEmpty && !anyHeaderChanged {
            previousGroupsById = groupsById
            previousRowsByKey = rowsByKey
            previousViewConfiguration = activeViewConfiguration
            return
        }

        if !changedItems.isEmpty {
            snap.reconfigureItems(changedItems)
            lastReconfiguredItems = changedItems
            totalReconfiguredItemCount += changedItems.count
        }

        let oldGroupsSnapshot = previousGroupsById
        previousGroupsById = groupsById
        previousRowsByKey = rowsByKey
        previousViewConfiguration = activeViewConfiguration

        if !structureUnchanged || !changedItems.isEmpty {
            dataSource.apply(snap, animatingDifferences: false)
        }

        // Update any changed visible section headers in place without full table reload.
        for (secIdx, group) in groups.enumerated() {
            guard configChanged || Self.groupHeaderChanged(old: oldGroupsSnapshot[group.providerId], new: group) else { continue }
            let headerIndexPath = IndexPath(item: 0, section: secIdx)
            if let headerView = collectionView.supplementaryView(
                forElementKind: UICollectionView.elementKindSectionHeader,
                at: headerIndexPath
            ) as? ProviderGroupHeaderView {
                headerView.configure(
                    group: group,
                    viewConfiguration: activeViewConfiguration,
                    onAdd: { [weak self] in _ = self?.openAddSubscriptionSheet(for: group.providerId) },
                    onSyncPaid: { [weak self] in _ = self?.openPaidSyncModal(for: group.providerId) }
                )
            }
        }
    }

    private static func groupHeaderChanged(old: ProviderGroupState?, new: ProviderGroupState) -> Bool {
        guard let old else { return true }
        return old.label != new.label
            || old.totalSubscriptionCount != new.totalSubscriptionCount
            || old.pluginAvailable != new.pluginAvailable
            || old.authorized != new.authorized
            || old.unavailableReason != new.unavailableReason
            || old.providerRouteOverride != new.providerRouteOverride
            || old.routeReady != new.routeReady
            || old.routeUnavailableReason != new.routeUnavailableReason
            || old.canAddSubscription != new.canAddSubscription
            || old.supportsPaidSync != new.supportsPaidSync
            || old.scopedAccounts != new.scopedAccounts
    }

    private func syncActiveObservations() {
        guard isObservingVisible, let subs = currentSnapshot else { return }
        var desiredKeys = Set<JobObservationKey>()
        // F04: Only observe live job progress when the active composed subscription view actually displays
        // the progress column! Hiding progress immediately releases observations while jobs continue running.
        if activeViewConfiguration.observesLiveProgress {
            // 3B-P0-5 & 3B-P1-14: Read authoritative Rust `row.observationKey` (canonical `"trove"` namespace!).
            for group in subs.groups {
                for row in group.entries {
                    if let key = row.observationKey {
                        desiredKeys.insert(key)
                    }
                }
            }
        }
        let toAcquire = desiredKeys.subtracting(acquiredObservationKeys)
        let toRelease = acquiredObservationKeys.subtracting(desiredKeys)
        acquiredObservationKeys = desiredKeys

        guard !toAcquire.isEmpty || !toRelease.isEmpty else { return }
        let observer = observerId
        let host = self.host
        Task { @MainActor in
            for key in toAcquire {
                _ = await host.dispatchActivity(.acquireObservation(key: key, observerId: observer))
            }
            for key in toRelease {
                _ = await host.dispatchActivity(.releaseObservation(key: key, observerId: observer))
            }
        }
    }

    // MARK: - View Construction

    private func configureHeaderAndBanners() {
        headerBar.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(headerBar)

        titleLabel.text = "Subscriptions"
        titleLabel.font = .systemFont(ofSize: 18, weight: .semibold)
        titleLabel.translatesAutoresizingMaskIntoConstraints = false

        var refreshCfg = UIButton.Configuration.tinted()
        refreshCfg.title = "Refresh"
        refreshCfg.image = UIImage(systemName: "arrow.clockwise")
        refreshCfg.imagePadding = 4
        refreshButton.configuration = refreshCfg
        refreshButton.accessibilityIdentifier = "trove.subscriptions.refresh"
        refreshButton.addTarget(self, action: #selector(handleRefresh), for: .touchUpInside)
        refreshButton.translatesAutoresizingMaskIntoConstraints = false

        var reconcileCfg = UIButton.Configuration.bordered()
        reconcileCfg.title = "Reconcile Pending"
        reconcileButton.configuration = reconcileCfg
        reconcileButton.accessibilityIdentifier = "trove.subscriptions.reconcile"
        reconcileButton.addTarget(self, action: #selector(handleReconcile), for: .touchUpInside)
        reconcileButton.translatesAutoresizingMaskIntoConstraints = false

        headerBar.addSubview(titleLabel)
        headerBar.addSubview(reconcileButton)
        headerBar.addSubview(refreshButton)

        errorBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.12)
        errorBannerView.layer.cornerRadius = 8
        errorBannerView.isHidden = true
        errorBannerView.translatesAutoresizingMaskIntoConstraints = false
        errorBannerView.accessibilityIdentifier = "trove.subscriptions.error-banner"
        errorBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        errorBannerLabel.textColor = .systemRed
        errorBannerLabel.numberOfLines = 0
        errorBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        errorBannerView.addSubview(errorBannerLabel)
        NSLayoutConstraint.activate([
            errorBannerLabel.topAnchor.constraint(equalTo: errorBannerView.topAnchor, constant: 8),
            errorBannerLabel.leadingAnchor.constraint(equalTo: errorBannerView.leadingAnchor, constant: 10),
            errorBannerLabel.trailingAnchor.constraint(equalTo: errorBannerView.trailingAnchor, constant: -10),
            errorBannerLabel.bottomAnchor.constraint(equalTo: errorBannerView.bottomAnchor, constant: -8),
        ])

        receiptBannerView.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.12)
        receiptBannerView.layer.cornerRadius = 8
        receiptBannerView.isHidden = true
        receiptBannerView.translatesAutoresizingMaskIntoConstraints = false
        receiptBannerView.accessibilityIdentifier = "trove.subscriptions.receipt-banner"
        receiptBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        receiptBannerLabel.textColor = .systemGreen
        receiptBannerLabel.numberOfLines = 0
        receiptBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        receiptBannerView.addSubview(receiptBannerLabel)
        NSLayoutConstraint.activate([
            receiptBannerLabel.topAnchor.constraint(equalTo: receiptBannerView.topAnchor, constant: 8),
            receiptBannerLabel.leadingAnchor.constraint(equalTo: receiptBannerView.leadingAnchor, constant: 10),
            receiptBannerLabel.trailingAnchor.constraint(equalTo: receiptBannerView.trailingAnchor, constant: -10),
            receiptBannerLabel.bottomAnchor.constraint(equalTo: receiptBannerView.bottomAnchor, constant: -8),
        ])

        NSLayoutConstraint.activate([
            titleLabel.leadingAnchor.constraint(equalTo: headerBar.leadingAnchor, constant: 16),
            titleLabel.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            refreshButton.trailingAnchor.constraint(equalTo: headerBar.trailingAnchor, constant: -16),
            refreshButton.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            reconcileButton.trailingAnchor.constraint(equalTo: refreshButton.leadingAnchor, constant: -8),
            reconcileButton.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),
        ])
    }

    private func configureCollectionView() {
        let layout = UICollectionViewCompositionalLayout { _, _ in
            let itemSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .estimated(130))
            let item = NSCollectionLayoutItem(layoutSize: itemSize)
            let groupSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .estimated(130))
            let group = NSCollectionLayoutGroup.vertical(layoutSize: groupSize, subitems: [item])
            let section = NSCollectionLayoutSection(group: group)
            section.interGroupSpacing = 8
            section.contentInsets = NSDirectionalEdgeInsets(top: 8, leading: 16, bottom: 16, trailing: 16)

            let headerSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .estimated(52))
            let header = NSCollectionLayoutBoundarySupplementaryItem(
                layoutSize: headerSize,
                elementKind: UICollectionView.elementKindSectionHeader,
                alignment: .top
            )
            header.pinToVisibleBounds = true
            section.boundarySupplementaryItems = [header]
            return section
        }

        collectionView = UICollectionView(frame: .zero, collectionViewLayout: layout)
        collectionView.translatesAutoresizingMaskIntoConstraints = false
        collectionView.backgroundColor = .systemBackground
        collectionView.accessibilityIdentifier = "trove.subscriptions.collection"
        view.addSubview(collectionView)

        let rowReg = UICollectionView.CellRegistration<SubscriptionRowCell, Item> { [weak self] cell, _, item in
            guard let self,
                  case let .subscription(providerId, subId) = item,
                  let row = self.rowsByKey["\(providerId)::\(subId)"]
            else { return }
            cell.configure(
                row: row,
                viewConfiguration: self.activeViewConfiguration,
                onToggleEnabled: { [weak self] enabled in
                    let commandId = UUIDv7.generate()
                    Task { @MainActor in
                        _ = await self?.host.dispatchSubscription(.toggleEnabled(
                            commandId: commandId,
                            subscriptionId: subId,
                            enabled: enabled,
                            clearCredentialPause: false
                        ))
                    }
                },
                onEdit: { [weak self] in
                    _ = self?.openEditSubscriptionSheet(for: providerId, subscriptionId: subId)
                },
                onRunNow: { [weak self] in
                    let requestId = UUIDv7.generate()
                    Task { @MainActor in
                        _ = await self?.host.runSubscriptionNow(
                            requestId: requestId,
                            subscriptionId: subId,
                            expectedRevision: row.revision,
                            enqueueIfBusy: true
                        )
                    }
                },
                onWithdrawPending: { [weak self] reqId in
                    Task { @MainActor in
                        _ = await self?.host.withdrawPendingRunNow(
                            subscriptionId: subId,
                            requestId: reqId,
                            expectedRevision: row.revision
                        )
                    }
                },
                onJumpToJob: { [weak self] runId in
                    self?.onJumpToJob?(runId)
                },
                onCancelRunningJob: { [weak self] runId in
                    Task { @MainActor in
                        _ = await self?.host.cancelJob(runCommandId: runId)
                    }
                }
            )
        }

        let placeholderReg = UICollectionView.CellRegistration<SubscriptionActionCell, Item> { [weak self] cell, _, item in
            guard let self else { return }
            switch item {
            case let .emptyGroupPlaceholder(providerId):
                let group = self.groupsById[providerId]
                let text = group?.canAddSubscription == true
                    ? "No subscriptions in this provider group yet. Use + Add above."
                    : "No subscriptions (\(group?.unavailableReason ?? "Unavailable"))."
                cell.configure(title: text, buttonTitle: nil, id: "trove.subscriptions.empty.\(providerId)", onTap: nil)
            case let .loadMore(providerId):
                let loading = self.groupsById[providerId]?.loadingPage ?? false
                cell.configure(
                    title: loading ? "Loading more subscriptions…" : "More subscriptions available in this group",
                    buttonTitle: loading ? nil : "Load More",
                    id: "trove.subscriptions.load-more.\(providerId)"
                ) { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.dispatchSubscription(.loadGroupPage(providerId: providerId, reset: false))
                    }
                }
            case .subscription:
                break
            }
        }

        let headerReg = UICollectionView.SupplementaryRegistration<ProviderGroupHeaderView>(
            elementKind: UICollectionView.elementKindSectionHeader
        ) { [weak self] header, _, indexPath in
            guard let self else { return }
            let sections = self.dataSource.snapshot().sectionIdentifiers
            guard sections.indices.contains(indexPath.section),
                  let group = self.groupsById[sections[indexPath.section]]
            else { return }
            header.configure(
                group: group,
                viewConfiguration: self.activeViewConfiguration,
                onAdd: { [weak self] in
                    _ = self?.openAddSubscriptionSheet(for: group.providerId)
                },
                onSyncPaid: { [weak self] in
                    _ = self?.openPaidSyncModal(for: group.providerId)
                }
            )
        }

        dataSource = UICollectionViewDiffableDataSource<String, Item>(collectionView: collectionView) { cv, indexPath, item in
            switch item {
            case .subscription:
                return cv.dequeueConfiguredReusableCell(using: rowReg, for: indexPath, item: item)
            case .emptyGroupPlaceholder, .loadMore:
                return cv.dequeueConfiguredReusableCell(using: placeholderReg, for: indexPath, item: item)
            }
        }
        dataSource.supplementaryViewProvider = { cv, kind, indexPath in
            guard kind == UICollectionView.elementKindSectionHeader else { return nil }
            return cv.dequeueConfiguredReusableSupplementary(using: headerReg, for: indexPath)
        }
    }

    private func installConstraints() {
        let bannerStack = UIStackView(arrangedSubviews: [errorBannerView, receiptBannerView])
        bannerStack.axis = .vertical
        bannerStack.spacing = 6
        bannerStack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(bannerStack)

        NSLayoutConstraint.activate([
            headerBar.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            headerBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            headerBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            headerBar.heightAnchor.constraint(equalToConstant: 48),

            bannerStack.topAnchor.constraint(equalTo: headerBar.bottomAnchor, constant: 4),
            bannerStack.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 16),
            bannerStack.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -16),

            collectionView.topAnchor.constraint(equalTo: bannerStack.bottomAnchor, constant: 4),
            collectionView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            collectionView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            collectionView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    private func presentSheetIfAttached(_ controller: UIViewController) {
        let nav = UINavigationController(rootViewController: controller)
        nav.modalPresentationStyle = .formSheet
        if presentedViewController == nil && view.window != nil {
            present(nav, animated: true)
        }
    }

    @objc private func handleRefresh() {
        autoLoadedGroupIds.removeAll()
        let groupsToReload = groupsById.values
            .filter { $0.totalSubscriptionCount > 0 || !$0.entries.isEmpty }
            .map(\.providerId)
        Task { @MainActor in
            await hydrateSubscriptionsAndRoutes()
            for providerId in groupsToReload {
                _ = await host.dispatchSubscription(.loadGroupPage(providerId: providerId, reset: true))
            }
        }
    }

    @objc private func handleReconcile() {
        Task { @MainActor in
            _ = await host.dispatchSubscription(.reconcileRunNow)
        }
    }
}

// MARK: - Provider Section Header

final class ProviderGroupHeaderView: UICollectionReusableView {
    let titleLabel = UILabel()
    let statusLabel = UILabel()
    let addButton = UIButton(type: .system)
    let syncPaidButton = UIButton(type: .system)

    private var onAdd: (() -> Void)?
    private var onSyncPaid: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        backgroundColor = .secondarySystemBackground

        titleLabel.font = .systemFont(ofSize: 14, weight: .semibold)
        statusLabel.font = .systemFont(ofSize: 11)
        statusLabel.textColor = .secondaryLabel
        statusLabel.numberOfLines = 0

        let leftStack = UIStackView(arrangedSubviews: [titleLabel, statusLabel])
        leftStack.axis = .vertical
        leftStack.spacing = 2

        var addCfg = UIButton.Configuration.tinted()
        addCfg.title = "+ Add"
        addButton.configuration = addCfg
        addButton.addTarget(self, action: #selector(handleAdd), for: .touchUpInside)

        var syncCfg = UIButton.Configuration.bordered()
        syncCfg.title = "Sync Paid…"
        syncPaidButton.configuration = syncCfg
        syncPaidButton.addTarget(self, action: #selector(handleSyncPaid), for: .touchUpInside)

        let row = UIStackView(arrangedSubviews: [leftStack, syncPaidButton, addButton])
        row.axis = .horizontal
        row.spacing = 8
        row.alignment = .center
        row.translatesAutoresizingMaskIntoConstraints = false
        addSubview(row)

        NSLayoutConstraint.activate([
            row.topAnchor.constraint(equalTo: topAnchor, constant: 8),
            row.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 16),
            row.trailingAnchor.constraint(equalTo: trailingAnchor, constant: -16),
            row.bottomAnchor.constraint(equalTo: bottomAnchor, constant: -8),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        group: ProviderGroupState,
        viewConfiguration: SubscriptionViewConfiguration = .defaultAll,
        onAdd: @escaping () -> Void,
        onSyncPaid: @escaping () -> Void
    ) {
        self.onAdd = onAdd
        self.onSyncPaid = onSyncPaid

        accessibilityIdentifier = "trove.subscriptions.group.\(group.providerId)"
        titleLabel.text = "\(group.label) (\(group.totalSubscriptionCount))"

        var statusParts: [String] = []
        if !group.pluginAvailable {
            statusParts.append("Plugin unavailable: \(group.unavailableReason ?? "missing")")
        } else if !group.authorized {
            statusParts.append("Unauthorized: \(group.unavailableReason ?? "restricted")")
        }
        if let override = group.providerRouteOverride {
            statusParts.append("Provider override: \(override.displayLabel)")
        }
        if !group.routeReady {
            statusParts.append("Route unavailable: \(group.routeUnavailableReason ?? "unconfigured")")
        }
        statusLabel.text = statusParts.isEmpty ? "\(group.scopedAccounts.count) account(s)" : statusParts.joined(separator: " · ")
        statusLabel.textColor = (!group.canAddSubscription || !group.routeReady) ? .systemOrange : .secondaryLabel

        addButton.isHidden = !viewConfiguration.showAddAction
        addButton.isEnabled = viewConfiguration.showAddAction && group.canAddSubscription
        addButton.accessibilityIdentifier = "trove.subscriptions.add.\(group.providerId)"

        // Capability-driven & view-action-gated ONLY — never hardcoded site names!
        let allowSyncPaid = viewConfiguration.showSyncPaidAction && group.supportsPaidSync
        syncPaidButton.isHidden = !allowSyncPaid
        syncPaidButton.isEnabled = allowSyncPaid && group.canAddSubscription
        syncPaidButton.accessibilityIdentifier = "trove.subscriptions.sync-paid.\(group.providerId)"
    }

    @objc private func handleAdd() { onAdd?() }
    @objc private func handleSyncPaid() { onSyncPaid?() }
}

// MARK: - Subscription Row Cell (4 Authoritative Planes)

final class SubscriptionRowCell: UICollectionViewCell {
    let nameLabel = UILabel()
    let configMetaLabel = UILabel()
    let nextRunLabel = UILabel()
    let scheduleToggleSwitch = UISwitch()
    let scheduleHintLabel = UILabel()
    let routeLabel = UILabel()
    let liveProgressLabel = UILabel()
    let runNowStatusLabel = UILabel()
    let settledHistoryLabel = UILabel()

    let editButton = UIButton(type: .system)
    let runNowButton = UIButton(type: .system)
    let withdrawPendingButton = UIButton(type: .system)
    let viewJobButton = UIButton(type: .system)
    let cancelRunningJobButton = UIButton(type: .system)

    private var onToggleEnabled: ((Bool) -> Void)?
    private var onEdit: (() -> Void)?
    private var onRunNow: (() -> Void)?
    private var onWithdrawPending: ((String) -> Void)?
    private var onJumpToJob: ((String) -> Void)?
    private var onCancelRunningJob: ((String) -> Void)?
    private var pendingRequestId: String?
    private var activeRunId: String?
    private var isConfiguring = false

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.backgroundColor = .secondarySystemBackground
        contentView.layer.cornerRadius = 10

        nameLabel.font = .systemFont(ofSize: 14, weight: .semibold)
        configMetaLabel.font = .systemFont(ofSize: 11)
        configMetaLabel.textColor = .secondaryLabel
        configMetaLabel.numberOfLines = 0

        nextRunLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        nextRunLabel.textColor = .secondaryLabel
        nextRunLabel.numberOfLines = 0

        scheduleHintLabel.font = .systemFont(ofSize: 10)
        scheduleHintLabel.textColor = .secondaryLabel
        scheduleHintLabel.text = "Schedule (future only)"
        scheduleToggleSwitch.addTarget(self, action: #selector(handleToggle), for: .valueChanged)

        routeLabel.font = .systemFont(ofSize: 11, weight: .medium)
        routeLabel.numberOfLines = 0

        liveProgressLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .medium)
        liveProgressLabel.textColor = .systemBlue
        liveProgressLabel.numberOfLines = 0

        runNowStatusLabel.font = .systemFont(ofSize: 11, weight: .medium)
        runNowStatusLabel.textColor = .systemIndigo
        runNowStatusLabel.numberOfLines = 0

        settledHistoryLabel.font = .systemFont(ofSize: 11)
        settledHistoryLabel.textColor = .secondaryLabel
        settledHistoryLabel.numberOfLines = 0

        editButton.setTitle("Edit", for: .normal)
        editButton.addTarget(self, action: #selector(handleEdit), for: .touchUpInside)

        var runCfg = UIButton.Configuration.filled()
        runCfg.title = "Run Now"
        runNowButton.configuration = runCfg
        runNowButton.addTarget(self, action: #selector(handleRunNow), for: .touchUpInside)

        var withdrawCfg = UIButton.Configuration.tinted()
        withdrawCfg.title = "Withdraw Pending"
        withdrawCfg.baseForegroundColor = .systemOrange
        withdrawPendingButton.configuration = withdrawCfg
        withdrawPendingButton.addTarget(self, action: #selector(handleWithdraw), for: .touchUpInside)

        var viewJobCfg = UIButton.Configuration.bordered()
        viewJobCfg.title = "View Job"
        viewJobButton.configuration = viewJobCfg
        viewJobButton.addTarget(self, action: #selector(handleJumpToJob), for: .touchUpInside)

        var cancelJobCfg = UIButton.Configuration.tinted()
        cancelJobCfg.title = "Cancel Running Job"
        cancelJobCfg.baseForegroundColor = .systemRed
        cancelRunningJobButton.configuration = cancelJobCfg
        cancelRunningJobButton.addTarget(self, action: #selector(handleCancelJob), for: .touchUpInside)

        let topRight = UIStackView(arrangedSubviews: [scheduleHintLabel, scheduleToggleSwitch, editButton])
        topRight.axis = .horizontal
        topRight.spacing = 6
        topRight.alignment = .center

        let topRow = UIStackView(arrangedSubviews: [nameLabel, topRight])
        topRow.axis = .horizontal
        topRow.spacing = 8
        topRow.alignment = .center

        let actionsRow = UIStackView(arrangedSubviews: [runNowButton, withdrawPendingButton, viewJobButton, cancelRunningJobButton])
        actionsRow.axis = .horizontal
        actionsRow.spacing = 8

        let stack = UIStackView(arrangedSubviews: [
            topRow,
            configMetaLabel,
            nextRunLabel,
            routeLabel,
            liveProgressLabel,
            runNowStatusLabel,
            settledHistoryLabel,
            actionsRow,
        ])
        stack.axis = .vertical
        stack.spacing = 5
        stack.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(stack)

        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 10),
            stack.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -10),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(
        row: SubscriptionRowState,
        viewConfiguration: SubscriptionViewConfiguration = .defaultAll,
        onToggleEnabled: @escaping (Bool) -> Void,
        onEdit: @escaping () -> Void,
        onRunNow: @escaping () -> Void,
        onWithdrawPending: @escaping (String) -> Void,
        onJumpToJob: @escaping (String) -> Void,
        onCancelRunningJob: @escaping (String) -> Void
    ) {
        isConfiguring = true
        defer { isConfiguring = false }

        self.onToggleEnabled = onToggleEnabled
        self.onEdit = onEdit
        self.onRunNow = onRunNow
        self.onWithdrawPending = onWithdrawPending
        self.onJumpToJob = onJumpToJob
        self.onCancelRunningJob = onCancelRunningJob

        accessibilityIdentifier = "trove.subscriptions.row.\(row.subscriptionId)"
        nameLabel.text = row.draft.title
        scheduleToggleSwitch.isOn = row.draft.config.enabled
        scheduleToggleSwitch.accessibilityIdentifier = "trove.subscriptions.toggle.\(row.subscriptionId)"
        editButton.accessibilityIdentifier = "trove.subscriptions.edit.\(row.subscriptionId)"
        runNowButton.accessibilityIdentifier = "trove.subscriptions.run-now.\(row.subscriptionId)"
        withdrawPendingButton.accessibilityIdentifier = "trove.subscriptions.withdraw.\(row.subscriptionId)"
        viewJobButton.accessibilityIdentifier = "trove.subscriptions.view-job.\(row.subscriptionId)"
        cancelRunningJobButton.accessibilityIdentifier = "trove.subscriptions.cancel-job.\(row.subscriptionId)"

        // Plane 1: Persisted Config + C01 `next_run_at_ms`
        let intervalMin = max(1, row.draft.config.intervalSecs / 60)
        var metaParts: [String] = []
        if viewConfiguration.showScheduleColumn {
            metaParts.append("Kind: \(row.draft.kind.rawValue)")
            metaParts.append("Target: \(row.draft.externalId.namespace):\(row.draft.externalId.value)")
            metaParts.append("Every \(intervalMin)m")
        }
        if viewConfiguration.showAccountColumn, let acct = row.draft.config.accountRef {
            metaParts.append("Account: \(acct)")
        }
        if let blocked = row.blockedReason {
            metaParts.append("Blocked: \(blocked)")
        }
        configMetaLabel.text = metaParts.joined(separator: " · ")
        configMetaLabel.isHidden = metaParts.isEmpty

        if let nextRunMs = row.effectiveNextRunAtMs {
            nextRunLabel.text = "Next run: \(Self.formatTimestampMs(nextRunMs))"
        } else if !row.draft.config.enabled {
            nextRunLabel.text = "Next run: Schedule paused"
        } else {
            nextRunLabel.text = "Next run: Pending schedule"
        }
        nextRunLabel.accessibilityIdentifier = "trove.subscriptions.next-run.\(row.subscriptionId)"
        nextRunLabel.isHidden = !viewConfiguration.showNextRunColumn

        scheduleHintLabel.isHidden = !viewConfiguration.showToggleAction
        scheduleToggleSwitch.isHidden = !viewConfiguration.showToggleAction
        scheduleToggleSwitch.isEnabled = viewConfiguration.canToggleEnabled
        editButton.isHidden = !viewConfiguration.showEditAction
        editButton.isEnabled = viewConfiguration.showEditAction

        // Plane 2: Effective Route + Frozen Active Route
        var routeParts = ["Next route: \(row.effectiveRoute.summaryText)"]
        if let activeRoute = row.activeRouteChoice {
            routeParts.append("Active run frozen route: \(activeRoute.displayLabel)")
        }
        routeLabel.text = routeParts.joined(separator: " | ")
        routeLabel.textColor = row.effectiveRoute.ready ? .label : .systemOrange
        routeLabel.isHidden = !viewConfiguration.showRouteColumn

        // Plane 3: Live Progress & RunNow State (gated by composed view's progress column!)
        if viewConfiguration.showProgressColumn, let live = row.liveProgress {
            liveProgressLabel.isHidden = false
            let pctText = live.percent.map { "\($0)%" } ?? "…"
            let rateText = live.ratePerSec.map { String(format: "%.1f/s", $0) } ?? "—"
            let etaText = live.stale ? "Stale" : (live.etaSeconds.map { "\($0)s" } ?? "—")
            liveProgressLabel.text = "Live [\(live.runCommandId)]: \(live.phase) · \(pctText) · \(rateText) · ETA \(etaText)"
            liveProgressLabel.textColor = live.stale ? .systemOrange : .systemBlue
        } else {
            liveProgressLabel.isHidden = true
        }

        if let rn = row.runNow, viewConfiguration.showProgressColumn || viewConfiguration.showRunNowAction {
            runNowStatusLabel.isHidden = false
            runNowStatusLabel.text = "Run Now: \(rn.displayLabel)"
        } else {
            runNowStatusLabel.isHidden = true
        }

        // 3B-P0-5 & 3B-P1-14: Strictly read authoritative Rust eligibility flags & observation key!
        pendingRequestId = row.canWithdrawPending ? row.runNow?.requestId : nil
        let resolvedRunId = row.observationKey?.runCommandId ?? row.activeRunCommandId ?? row.runNow?.runCommandId
        activeRunId = resolvedRunId

        runNowButton.isHidden = !viewConfiguration.showRunNowAction
        withdrawPendingButton.isHidden = !(viewConfiguration.showRunNowAction && row.canWithdrawPending && pendingRequestId != nil)
        viewJobButton.isHidden = !(viewConfiguration.showViewJobAction && resolvedRunId != nil)
        cancelRunningJobButton.isHidden = !(viewConfiguration.showCancelJobAction && row.canCancelActiveJob && resolvedRunId != nil)
        cancelRunningJobButton.isEnabled = viewConfiguration.showCancelJobAction && row.canCancelActiveJob && resolvedRunId != nil

        // Plane 4: Settled Historical Run Summary (never fabricated from first active run!)
        if let settled = row.lastSettledRun {
            var hist = "Last settled [\(settled.commandId)]: \(settled.state) · imported \(settled.published), skipped \(settled.skipped), failed \(settled.failed)"
            if settled.projectionQuarantined > 0 {
                hist += ", quarantined \(settled.projectionQuarantined)"
            }
            if let diag = settled.diagnosticLabel {
                hist += " (\(diag))"
            }
            settledHistoryLabel.text = hist
        } else {
            settledHistoryLabel.text = "Last settled: No runs yet"
        }
        settledHistoryLabel.accessibilityIdentifier = "trove.subscriptions.settled.\(row.subscriptionId)"
        settledHistoryLabel.isHidden = !viewConfiguration.showLastRunColumn
    }

    private static func formatTimestampMs(_ ms: Int64) -> String {
        let date = Date(timeIntervalSince1970: TimeInterval(ms) / 1000.0)
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withFullDate, .withTime, .withSpaceBetweenDateAndTime, .withColonSeparatorInTime]
        formatter.timeZone = TimeZone(secondsFromGMT: 0)
        return formatter.string(from: date) + " UTC"
    }

    @objc private func handleToggle() {
        guard !isConfiguring, scheduleToggleSwitch.isEnabled else { return }
        onToggleEnabled?(scheduleToggleSwitch.isOn)
    }

    @objc private func handleEdit() { onEdit?() }
    @objc private func handleRunNow() { onRunNow?() }

    @objc private func handleWithdraw() {
        if let reqId = pendingRequestId {
            onWithdrawPending?(reqId)
        }
    }

    @objc private func handleJumpToJob() {
        if let runId = activeRunId {
            onJumpToJob?(runId)
        }
    }

    @objc private func handleCancelJob() {
        if let runId = activeRunId {
            onCancelRunningJob?(runId)
        }
    }
}

private final class SubscriptionActionCell: UICollectionViewCell {
    private let label = UILabel()
    private let button = UIButton(type: .system)
    private var onTap: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        label.font = .systemFont(ofSize: 12)
        label.textColor = .secondaryLabel
        label.numberOfLines = 0
        button.addTarget(self, action: #selector(handleTap), for: .touchUpInside)

        let stack = UIStackView(arrangedSubviews: [label, button])
        stack.axis = .horizontal
        stack.spacing = 8
        stack.alignment = .center
        stack.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 8),
            stack.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -8),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(title: String, buttonTitle: String?, id: String, onTap: (() -> Void)?) {
        self.onTap = onTap
        accessibilityIdentifier = id
        label.text = title
        if let buttonTitle {
            button.isHidden = false
            button.setTitle(buttonTitle, for: .normal)
            button.accessibilityIdentifier = "\(id).button"
        } else {
            button.isHidden = true
        }
    }

    @objc private func handleTap() { onTap?() }
}

// MARK: - Capability-Driven Add / Edit Subscription Sheet (C01)

@MainActor
final class SubscriptionEditorSheetViewController: UIViewController {
    private enum PendingSubmission {
        case create(providerId: String, externalId: ExternalId, existingIds: Set<String>)
        case update(providerId: String, subscriptionId: String, expectedRevision: UInt64)
    }

    let host: UiHostController
    let group: ProviderGroupState
    let existingRow: SubscriptionRowState?
    private(set) var routes: RouteOpsSnapshot?

    /// Accounts exposed to the user — strictly scoped to `group.providerId` (zero cross-provider leakage!).
    let availableAccounts: [ProviderAccountOption]
    private(set) var availableInitialWindows: [SubscriptionInitialWindowKind]
    private(set) var availableVideoQualities: [SubscriptionVideoQuality]
    private(set) var currentRouteChoices: [(label: String, route: SubscriptionRoute)] = []
    private(set) var isAwaitingSettlement = false

    private var didEditRoutePolicy = false
    private var didEditInitialWindow = false
    private var didEditSinceDate = false
    private var didEditVideoQuality = false
    private let originalSinceValue: String?
    private var pendingSubmission: PendingSubmission?
    private var managementToken: UUID?
    private var managementClearedToken: UUID?

    let titleField = UITextField()
    let kindSegmentedControl = UISegmentedControl(items: ["Creator / Identity", "Collection"])
    let namespaceField = UITextField()
    let targetField = UITextField()
    let intervalField = UITextField()
    let enabledSwitch = UISwitch()
    let accountSegmentedControl = UISegmentedControl()
    let routeSegmentedControl = UISegmentedControl()
    let initialWindowLabel = UILabel()
    let initialWindowControl = UISegmentedControl()
    let sinceDateContainer = UIStackView()
    let sinceDatePicker = UIDatePicker()
    let videoQualityLabel = UILabel()
    let videoQualityControl = UISegmentedControl()
    let validationErrorLabel = UILabel()
    let submitButton = UIButton(type: .system)

    init(
        host: UiHostController,
        group: ProviderGroupState,
        existingRow: SubscriptionRowState?,
        routes: RouteOpsSnapshot?
    ) {
        self.host = host
        self.group = group
        self.existingRow = existingRow
        self.routes = routes
        self.availableAccounts = group.scopedAccounts

        if case let .since(raw)? = existingRow?.draft.config.initialWindow {
            self.originalSinceValue = raw
        } else {
            self.originalSinceValue = nil
        }

        let initialKind = existingRow?.draft.kind ?? .publicIdentity
        let initialTarget = existingRow?.draft.externalId.value ?? ""
        let targetCaps = group.manifestMetadata?.subscriptions?.forTarget(kind: initialKind, target: initialTarget)
        self.availableInitialWindows = targetCaps?.initialWindows ?? []
        self.availableVideoQualities = targetCaps?.videoQualities ?? []

        super.init(nibName: nil, bundle: nil)
        title = existingRow == nil ? "Add \(group.label) Subscription" : "Edit Subscription"
        modalPresentationStyle = .formSheet
        preferredContentSize = CGSize(width: 520, height: 600)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    deinit {
        let host = self.host
        let token = managementToken
        let clearedToken = managementClearedToken
        Task { @MainActor in
            if let token { host.removeManagementObserver(token) }
            if let clearedToken { host.removeManagementClearedObserver(clearedToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.subscriptions.editor-sheet"

        navigationItem.leftBarButtonItem = UIBarButtonItem(title: "Cancel", style: .plain, target: self, action: #selector(handleCancel))

        let scroll = UIScrollView()
        scroll.translatesAutoresizingMaskIntoConstraints = false
        let stack = UIStackView()
        stack.axis = .vertical
        stack.spacing = 10
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scroll)
        scroll.addSubview(stack)

        NSLayoutConstraint.activate([
            scroll.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scroll.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scroll.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scroll.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor),

            stack.topAnchor.constraint(equalTo: scroll.contentLayoutGuide.topAnchor, constant: 16),
            stack.leadingAnchor.constraint(equalTo: scroll.frameLayoutGuide.leadingAnchor, constant: 16),
            stack.trailingAnchor.constraint(equalTo: scroll.frameLayoutGuide.trailingAnchor, constant: -16),
            stack.bottomAnchor.constraint(equalTo: scroll.contentLayoutGuide.bottomAnchor, constant: -16),
        ])

        titleField.borderStyle = .roundedRect
        titleField.placeholder = "Subscription Title"
        titleField.text = existingRow?.draft.title
        // 3B-P1-9: Title update is not supported by UpdateSubscription; disable in edit mode.
        titleField.isEnabled = (existingRow == nil)
        titleField.accessibilityIdentifier = "trove.subscriptions.form.title"

        kindSegmentedControl.selectedSegmentIndex = existingRow?.draft.kind == .collection ? 1 : 0
        kindSegmentedControl.isEnabled = (existingRow == nil)
        kindSegmentedControl.addTarget(self, action: #selector(handleTargetInputsChanged), for: .valueChanged)

        namespaceField.borderStyle = .roundedRect
        namespaceField.placeholder = "Target Namespace (e.g. \(group.providerId))"
        namespaceField.text = existingRow?.draft.externalId.namespace ?? group.providerId
        namespaceField.isEnabled = (existingRow == nil)

        targetField.borderStyle = .roundedRect
        targetField.placeholder = "Target Identifier"
        targetField.text = existingRow?.draft.externalId.value
        targetField.isEnabled = (existingRow == nil)
        targetField.accessibilityIdentifier = "trove.subscriptions.form.target"
        targetField.addTarget(self, action: #selector(handleTargetInputsChanged), for: .editingChanged)

        intervalField.borderStyle = .roundedRect
        intervalField.placeholder = "Interval Seconds (e.g. 3600)"
        intervalField.keyboardType = .numberPad
        intervalField.text = String(existingRow?.draft.config.intervalSecs ?? 3600)

        enabledSwitch.isOn = existingRow?.draft.config.enabled ?? true
        let enabledRow = UIStackView(arrangedSubviews: [makeFieldLabel("Enable Future Schedule"), enabledSwitch])
        enabledRow.axis = .horizontal
        enabledRow.alignment = .center

        // Account selector strictly scoped to `group.scopedAccounts`!
        accountSegmentedControl.removeAllSegments()
        accountSegmentedControl.insertSegment(withTitle: "None", at: 0, animated: false)
        for (idx, acct) in availableAccounts.enumerated() {
            let label = acct.enabled ? acct.label : "\(acct.label) (Disabled)"
            accountSegmentedControl.insertSegment(withTitle: label, at: idx + 1, animated: false)
        }
        if let existingAcct = existingRow?.draft.config.accountRef,
           let idx = availableAccounts.firstIndex(where: { $0.accountId == existingAcct })
        {
            accountSegmentedControl.selectedSegmentIndex = idx + 1
        } else {
            accountSegmentedControl.selectedSegmentIndex = 0
        }
        accountSegmentedControl.accessibilityIdentifier = "trove.subscriptions.form.account"

        // Route choices (Inherit, Direct + enabled nodes/pools, preserving any existing route policy!)
        rebuildRouteSegmentedControl(preserving: existingRow?.draft.config.routePolicy)
        routeSegmentedControl.addTarget(self, action: #selector(handleRouteChanged), for: .valueChanged)

        initialWindowLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        initialWindowLabel.textColor = .secondaryLabel
        initialWindowLabel.text = "Initial Window (Provider Capability)"
        initialWindowControl.accessibilityIdentifier = "trove.subscriptions.form.initial-window"
        initialWindowControl.addTarget(self, action: #selector(handleInitialWindowChanged), for: .valueChanged)

        sinceDatePicker.datePickerMode = .dateAndTime
        sinceDatePicker.preferredDatePickerStyle = .compact
        sinceDatePicker.accessibilityIdentifier = "trove.subscriptions.form.since-date"
        if let rawSince = originalSinceValue, let parsed = Self.parseISO8601(rawSince) {
            sinceDatePicker.date = parsed
        }
        sinceDatePicker.addTarget(self, action: #selector(handleSinceDateChanged), for: .valueChanged)

        sinceDateContainer.axis = .horizontal
        sinceDateContainer.spacing = 8
        sinceDateContainer.alignment = .center
        sinceDateContainer.addArrangedSubview(makeFieldLabel("Since Timestamp"))
        sinceDateContainer.addArrangedSubview(sinceDatePicker)
        sinceDateContainer.isHidden = true

        videoQualityLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        videoQualityLabel.textColor = .secondaryLabel
        videoQualityLabel.text = "Video Quality (Provider Capability)"
        videoQualityControl.accessibilityIdentifier = "trove.subscriptions.form.video-quality"
        videoQualityControl.addTarget(self, action: #selector(handleVideoQualityChanged), for: .valueChanged)

        validationErrorLabel.font = .systemFont(ofSize: 12, weight: .medium)
        validationErrorLabel.textColor = .systemRed
        validationErrorLabel.numberOfLines = 0
        validationErrorLabel.isHidden = true
        validationErrorLabel.accessibilityIdentifier = "trove.subscriptions.form.error"

        var submitCfg = UIButton.Configuration.filled()
        submitCfg.title = existingRow == nil ? "Create Subscription" : "Save Changes"
        submitButton.configuration = submitCfg
        submitButton.accessibilityIdentifier = "trove.subscriptions.form.submit"
        submitButton.addTarget(self, action: #selector(handleSubmit), for: .touchUpInside)

        stack.addArrangedSubview(makeFieldLabel("Title"))
        stack.addArrangedSubview(titleField)
        stack.addArrangedSubview(makeFieldLabel("Kind"))
        stack.addArrangedSubview(kindSegmentedControl)
        stack.addArrangedSubview(makeFieldLabel("External Identity"))
        stack.addArrangedSubview(namespaceField)
        stack.addArrangedSubview(targetField)
        stack.addArrangedSubview(makeFieldLabel("Account (Scoped to \(group.label))"))
        stack.addArrangedSubview(accountSegmentedControl)
        stack.addArrangedSubview(makeFieldLabel("Route Policy"))
        stack.addArrangedSubview(routeSegmentedControl)
        stack.addArrangedSubview(makeFieldLabel("Schedule Interval (Seconds)"))
        stack.addArrangedSubview(intervalField)
        stack.addArrangedSubview(enabledRow)
        stack.addArrangedSubview(initialWindowLabel)
        stack.addArrangedSubview(initialWindowControl)
        stack.addArrangedSubview(sinceDateContainer)
        stack.addArrangedSubview(videoQualityLabel)
        stack.addArrangedSubview(videoQualityControl)
        stack.addArrangedSubview(validationErrorLabel)
        stack.addArrangedSubview(submitButton)

        applyCapabilityControls(preserveExisting: existingRow != nil)

        managementToken = host.observeManagement { [weak self] mgmt in
            guard let self else { return }
            if self.routes != mgmt.routes {
                let previouslySelected: SubscriptionRoute? = self.currentRouteChoices.indices.contains(self.routeSegmentedControl.selectedSegmentIndex)
                    ? self.currentRouteChoices[self.routeSegmentedControl.selectedSegmentIndex].route
                    : self.existingRow?.draft.config.routePolicy
                self.routes = mgmt.routes
                self.rebuildRouteSegmentedControl(preserving: previouslySelected)
            }
            self.evaluatePendingSubmission(mgmt)
        }
        if routes == nil || (routes?.catalog.nodes.isEmpty == true && routes?.catalog.pools.isEmpty == true) {
            Task { @MainActor [weak self] in
                guard let self else { return }
                _ = await self.host.dispatchRoute(.loadRoutes)
            }
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            guard let self else { return }
            self.pendingSubmission = nil
            self.isAwaitingSettlement = false
            self.submitButton.isEnabled = true
            if self.presentingViewController != nil || self.navigationController?.presentingViewController != nil {
                self.dismiss(animated: false)
            }
        }
    }

    /// Re-evaluates target-specific capabilities in Create mode when Kind or Target changes (3B-P1-9).
    func refreshTargetCapabilities() {
        guard existingRow == nil else { return }
        let kind: SubscriptionKind = kindSegmentedControl.selectedSegmentIndex == 1 ? .collection : .publicIdentity
        let target = (targetField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let targetCaps = group.manifestMetadata?.subscriptions?.forTarget(kind: kind, target: target)
        let newWindows = targetCaps?.initialWindows ?? []
        let newQualities = targetCaps?.videoQualities ?? []
        let previousWindow = availableInitialWindows.indices.contains(initialWindowControl.selectedSegmentIndex)
            ? availableInitialWindows[initialWindowControl.selectedSegmentIndex]
            : nil
        let previousQuality = availableVideoQualities.indices.contains(videoQualityControl.selectedSegmentIndex)
            ? availableVideoQualities[videoQualityControl.selectedSegmentIndex]
            : nil

        availableInitialWindows = newWindows
        availableVideoQualities = newQualities
        applyCapabilityControls(
            preserveExisting: false,
            preferredWindow: previousWindow ?? targetCaps?.defaultInitialWindow,
            preferredQuality: previousQuality
        )
    }

    private func applyCapabilityControls(
        preserveExisting: Bool,
        preferredWindow: SubscriptionInitialWindowKind? = nil,
        preferredQuality: SubscriptionVideoQuality? = nil
    ) {
        // Initial window control
        initialWindowControl.removeAllSegments()
        if availableInitialWindows.isEmpty {
            initialWindowLabel.isHidden = true
            initialWindowControl.isHidden = true
            sinceDateContainer.isHidden = true
        } else {
            initialWindowLabel.isHidden = false
            initialWindowControl.isHidden = false
            for (idx, w) in availableInitialWindows.enumerated() {
                initialWindowControl.insertSegment(withTitle: w.displayLabel, at: idx, animated: false)
            }
            let targetKind = preserveExisting ? existingRow?.draft.config.initialWindow?.kind : preferredWindow
            if let targetKind, let idx = availableInitialWindows.firstIndex(of: targetKind) {
                initialWindowControl.selectedSegmentIndex = idx
            } else {
                initialWindowControl.selectedSegmentIndex = 0
            }
            updateSincePickerVisibility()
        }

        // Video quality control
        videoQualityControl.removeAllSegments()
        if availableVideoQualities.isEmpty {
            videoQualityLabel.isHidden = true
            videoQualityControl.isHidden = true
        } else {
            videoQualityLabel.isHidden = false
            videoQualityControl.isHidden = false
            for (idx, q) in availableVideoQualities.enumerated() {
                videoQualityControl.insertSegment(withTitle: q.rawValue.capitalized, at: idx, animated: false)
            }
            let targetQuality = preserveExisting ? existingRow?.draft.config.filters.videoQuality : preferredQuality
            if let targetQuality, let idx = availableVideoQualities.firstIndex(of: targetQuality) {
                videoQualityControl.selectedSegmentIndex = idx
            } else {
                videoQualityControl.selectedSegmentIndex = 0
            }
        }
    }

    private func updateSincePickerVisibility() {
        let selectedIsSince = availableInitialWindows.indices.contains(initialWindowControl.selectedSegmentIndex)
            && availableInitialWindows[initialWindowControl.selectedSegmentIndex] == .since
        sinceDateContainer.isHidden = !selectedIsSince
    }

    func submitForm() async {
        let title = existingRow?.draft.title ?? (titleField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let interval = UInt32(intervalField.text ?? "") ?? (existingRow?.draft.config.intervalSecs ?? 3600)
        let selectedAccountId: String?
        if accountSegmentedControl.selectedSegmentIndex > 0,
           availableAccounts.indices.contains(accountSegmentedControl.selectedSegmentIndex - 1)
        {
            selectedAccountId = availableAccounts[accountSegmentedControl.selectedSegmentIndex - 1].accountId
        } else {
            selectedAccountId = nil
        }

        // 3B-P1-9: Preserve untouched routePolicy, initialWindow, `.since(ts)`, and videoQuality in Update mode!
        let chosenRoute: SubscriptionRoute
        if let existing = existingRow, !didEditRoutePolicy {
            chosenRoute = existing.draft.config.routePolicy
        } else if currentRouteChoices.indices.contains(routeSegmentedControl.selectedSegmentIndex) {
            chosenRoute = currentRouteChoices[routeSegmentedControl.selectedSegmentIndex].route
        } else {
            chosenRoute = existingRow?.draft.config.routePolicy ?? .inherit
        }

        let chosenWindow: SubscriptionInitialWindow?
        if let existing = existingRow, !didEditInitialWindow && !didEditSinceDate {
            chosenWindow = existing.draft.config.initialWindow
        } else if !availableInitialWindows.isEmpty,
                  availableInitialWindows.indices.contains(initialWindowControl.selectedSegmentIndex)
        {
            switch availableInitialWindows[initialWindowControl.selectedSegmentIndex] {
            case .currentMonth:
                chosenWindow = .currentMonth
            case .currentYear:
                chosenWindow = .currentYear
            case .all:
                chosenWindow = .all
            case .headOnly:
                chosenWindow = .headOnly
            case .since:
                if !didEditSinceDate, let raw = originalSinceValue {
                    chosenWindow = .since(raw)
                } else {
                    chosenWindow = .since(Self.formatISO8601(sinceDatePicker.date))
                }
            }
        } else {
            chosenWindow = existingRow?.draft.config.initialWindow
        }

        let chosenQuality: SubscriptionVideoQuality?
        if let existing = existingRow, !didEditVideoQuality {
            chosenQuality = existing.draft.config.filters.videoQuality
        } else if !availableVideoQualities.isEmpty,
                  availableVideoQualities.indices.contains(videoQualityControl.selectedSegmentIndex)
        {
            chosenQuality = availableVideoQualities[videoQualityControl.selectedSegmentIndex]
        } else {
            chosenQuality = existingRow?.draft.config.filters.videoQuality
        }

        let filters = SubscriptionFilters(
            includeTags: existingRow?.draft.config.filters.includeTags ?? [],
            excludeTags: existingRow?.draft.config.filters.excludeTags ?? [],
            titleInclude: existingRow?.draft.config.filters.titleInclude,
            titleExclude: existingRow?.draft.config.filters.titleExclude,
            includeTagMode: existingRow?.draft.config.filters.includeTagMode,
            tagMatch: existingRow?.draft.config.filters.tagMatch,
            mediaKinds: existingRow?.draft.config.filters.mediaKinds ?? [],
            r18: existingRow?.draft.config.filters.r18,
            accessibleOnly: existingRow?.draft.config.filters.accessibleOnly,
            paid: existingRow?.draft.config.filters.paid,
            includeAttachments: existingRow?.draft.config.filters.includeAttachments,
            videoQuality: chosenQuality
        )

        // 3B-P1-7: Authoritative executor node_id resolved by Rust (`ManagementSnapshot.nodeId`), never Apple hostname!
        let executionNodeId = existingRow?.draft.config.executionNodeId
            ?? host.managementSnapshot?.nodeId
            ?? routes?.nodeId
            ?? "local"

        let createKind: SubscriptionKind = kindSegmentedControl.selectedSegmentIndex == 1 ? .collection : .publicIdentity
        let createTarget = (targetField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let defaultManualOnly = group.manifestMetadata?.subscriptions?
            .forTarget(kind: createKind, target: createTarget)?
            .manualOnly ?? false

        let config = SubscriptionConfig(
            enabled: enabledSwitch.isOn,
            intervalSecs: interval,
            manualOnly: existingRow?.draft.config.manualOnly ?? defaultManualOnly,
            filters: filters,
            routePolicy: chosenRoute,
            executionNodeId: executionNodeId,
            parentItemId: existingRow?.draft.config.parentItemId,
            accountRef: selectedAccountId,
            initialWindow: chosenWindow
        )

        validationErrorLabel.isHidden = true
        submitButton.isEnabled = false
        isAwaitingSettlement = true

        let commandId = UUIDv7.generate()
        let updated: ManagementSnapshot?
        if let existing = existingRow {
            pendingSubmission = .update(
                providerId: group.providerId,
                subscriptionId: existing.subscriptionId,
                expectedRevision: existing.revision
            )
            updated = await host.dispatchSubscription(.updateSubscription(
                commandId: commandId,
                providerId: group.providerId,
                subscriptionId: existing.subscriptionId,
                expectedRevision: existing.revision,
                config: config
            ))
        } else {
            let kind: SubscriptionKind = kindSegmentedControl.selectedSegmentIndex == 1 ? .collection : .publicIdentity
            let externalId = ExternalId(
                namespace: (namespaceField.text ?? group.providerId).trimmingCharacters(in: .whitespacesAndNewlines),
                value: (targetField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
            )
            let existingIds = Set(
                (host.managementSnapshot?.subscriptions.groups
                    .first(where: { $0.providerId == group.providerId })?.entries ?? group.entries)
                    .map(\.subscriptionId)
            )
            pendingSubmission = .create(
                providerId: group.providerId,
                externalId: externalId,
                existingIds: existingIds
            )
            let draft = SubscriptionDraft(
                kind: kind,
                title: title,
                externalId: externalId,
                sourceProvider: group.providerId,
                config: config
            )
            updated = await host.dispatchSubscription(.createSubscription(
                commandId: commandId,
                providerId: group.providerId,
                draft: draft
            ))
        }

        if let updated {
            evaluatePendingSubmission(updated)
        } else {
            pendingSubmission = nil
            isAwaitingSettlement = false
            submitButton.isEnabled = true
            validationErrorLabel.isHidden = false
            validationErrorLabel.text = "Management session unavailable."
        }
    }

    /// 3B-P1-9: Dismisses the form ONLY once the write settles cleanly; keeps form open with visible error on failure!
    private func evaluatePendingSubmission(_ mgmt: ManagementSnapshot) {
        guard let pending = pendingSubmission else { return }
        if let err = mgmt.subscriptions.lastError {
            pendingSubmission = nil
            isAwaitingSettlement = false
            submitButton.isEnabled = true
            validationErrorLabel.isHidden = false
            validationErrorLabel.text = "[\(err.code.rawValue)] \(err.message)"
            return
        }

        let settled: Bool
        switch pending {
        case let .update(providerId, subscriptionId, expectedRevision):
            let groupEntries = mgmt.subscriptions.groups
                .first(where: { $0.providerId == providerId })?.entries ?? []
            if let row = groupEntries.first(where: { $0.subscriptionId == subscriptionId }) {
                settled = row.revision > expectedRevision
            } else {
                settled = false
            }
        case let .create(providerId, externalId, existingIds):
            let groupEntries = mgmt.subscriptions.groups
                .first(where: { $0.providerId == providerId })?.entries ?? []
            settled = groupEntries.contains { row in
                !existingIds.contains(row.subscriptionId) || row.draft.externalId == externalId
            }
        }

        if settled {
            pendingSubmission = nil
            isAwaitingSettlement = false
            submitButton.isEnabled = true
            if presentingViewController != nil || navigationController?.presentingViewController != nil {
                dismiss(animated: true)
            }
        }
    }

    private func rebuildRouteSegmentedControl(preserving preferredRoute: SubscriptionRoute?) {
        currentRouteChoices = buildRouteChoices()
        routeSegmentedControl.removeAllSegments()
        for (idx, item) in currentRouteChoices.enumerated() {
            routeSegmentedControl.insertSegment(withTitle: item.label, at: idx, animated: false)
        }
        if let preferredRoute,
           let idx = currentRouteChoices.firstIndex(where: { $0.route == preferredRoute })
        {
            routeSegmentedControl.selectedSegmentIndex = idx
        } else if !currentRouteChoices.isEmpty {
            routeSegmentedControl.selectedSegmentIndex = 0
        }
    }

    private func buildRouteChoices() -> [(label: String, route: SubscriptionRoute)] {
        var choices: [(String, SubscriptionRoute)] = [
            ("Inherit", .inherit),
        ]
        if routes?.catalog.directEnabled ?? true {
            choices.append(("Direct", .direct))
        }
        if let catalog = routes?.catalog {
            for node in catalog.nodes where node.enabled {
                choices.append(("Node: \(node.name)", .node(node.id)))
            }
            for pool in catalog.pools {
                choices.append(("Pool: \(pool.id)", .pool(pool.id)))
            }
        }
        // Preserve any already-saved route policy (e.g., disabled node, `.direct`, or `.local`) so editing never clobbers it!
        if let existingPolicy = existingRow?.draft.config.routePolicy,
           !choices.contains(where: { $0.1 == existingPolicy })
        {
            choices.append((existingPolicy.asRouteChoiceValue.displayLabel, existingPolicy))
        }
        return choices
    }

    private func makeFieldLabel(_ text: String) -> UILabel {
        let label = UILabel()
        label.font = .systemFont(ofSize: 12, weight: .semibold)
        label.textColor = .secondaryLabel
        label.text = text
        return label
    }

    private static func formatISO8601(_ date: Date) -> String {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime]
        return formatter.string(from: date)
    }

    private static func parseISO8601(_ raw: String) -> Date? {
        let full = ISO8601DateFormatter()
        full.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        if let d = full.date(from: raw) { return d }
        let basic = ISO8601DateFormatter()
        basic.formatOptions = [.withInternetDateTime]
        if let d = basic.date(from: raw) { return d }
        let dayOnly = ISO8601DateFormatter()
        dayOnly.formatOptions = [.withFullDate]
        return dayOnly.date(from: raw)
    }

    @objc private func handleTargetInputsChanged() {
        refreshTargetCapabilities()
    }

    @objc private func handleRouteChanged() {
        didEditRoutePolicy = true
    }

    @objc private func handleInitialWindowChanged() {
        didEditInitialWindow = true
        updateSincePickerVisibility()
    }

    @objc private func handleSinceDateChanged() {
        didEditSinceDate = true
    }

    @objc private func handleVideoQualityChanged() {
        didEditVideoQuality = true
    }

    @objc private func handleSubmit() {
        Task { @MainActor in await submitForm() }
    }

    @objc private func handleCancel() {
        pendingSubmission = nil
        isAwaitingSettlement = false
        dismiss(animated: true)
    }
}

// MARK: - Paid Subscription Sync Modal (C03)

@MainActor
final class PaidSyncModalViewController: UIViewController {
    let host: UiHostController
    let group: ProviderGroupState
    let routes: RouteOpsSnapshot?

    let availableAccounts: [ProviderAccountOption]
    private var managementToken: UUID?
    private var managementClearedToken: UUID?
    private var pendingCancelPreviewTask: Task<Void, Never>?
    private(set) var currentPreview: PaidSyncPreviewState?
    private(set) var currentReceipt: PaidSyncApplyReceiptState?

    let accountControl = UISegmentedControl()
    let fetchPreviewButton = UIButton(type: .system)
    let warningBannerView = UIView()
    let warningBannerLabel = UILabel()
    let summaryCountsLabel = UILabel()
    let expiryCountdownLabel = UILabel()
    let itemsStack = UIStackView()
    let pauseMissingSwitch = UISwitch()
    let pauseMissingReasonLabel = UILabel()
    let confirmApplyButton = UIButton(type: .system)
    let receiptBoxView = UIView()
    let receiptLabel = UILabel()

    var selectedAccountId: String? {
        guard availableAccounts.indices.contains(accountControl.selectedSegmentIndex) else { return nil }
        return availableAccounts[accountControl.selectedSegmentIndex].accountId
    }

    init(
        host: UiHostController,
        group: ProviderGroupState,
        routes: RouteOpsSnapshot?
    ) {
        self.host = host
        self.group = group
        self.routes = routes
        self.availableAccounts = group.scopedAccounts
        super.init(nibName: nil, bundle: nil)
        title = "Sync Paid Subscriptions — \(group.label)"
        modalPresentationStyle = .formSheet
        preferredContentSize = CGSize(width: 600, height: 600)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    deinit {
        let host = self.host
        let token = managementToken
        let clearedToken = managementClearedToken
        Task { @MainActor in
            if let token { host.removeManagementObserver(token) }
            if let clearedToken { host.removeManagementClearedObserver(clearedToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.paid-sync.modal"

        navigationItem.leftBarButtonItem = UIBarButtonItem(title: "Close", style: .plain, target: self, action: #selector(handleClose))

        buildHierarchy()

        managementToken = host.observeManagement { [weak self] mgmt in
            self?.applyManagementSnapshot(mgmt)
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            self?.handleManagementCleared()
        }
    }

    /// Switches selected account and IMMEDIATELY invalidates any preview/receipt from the previous account (3B-P0-1).
    func selectAccount(at index: Int) {
        guard availableAccounts.indices.contains(index) else { return }
        accountControl.selectedSegmentIndex = index
        handleAccountChanged()
    }

    func requestPreview() async {
        // Cancel any queued account-switch cancel task so it cannot race and wipe the new preview!
        pendingCancelPreviewTask?.cancel()
        pendingCancelPreviewTask = nil
        guard let accountId = selectedAccountId else { return }
        // 3B-P0-2: Never silently default to `.direct` — pass explicit provider override or `.inherit`!
        let route = group.providerRouteOverride ?? .inherit
        _ = await host.dispatchSubscription(.requestPaidSyncPreview(
            providerId: group.providerId,
            accountId: accountId,
            route: route
        ))
    }

    func confirmApply() async {
        // 3B-P0-1 & 3B-P0-5: Bind apply strictly to selectedAccountId + authoritative Rust `isExpired` & `canApplyPauseMissing`!
        guard let preview = currentPreview,
              let accountId = selectedAccountId,
              preview.provider == group.providerId,
              preview.accountId == accountId,
              !preview.isExpired
        else { return }
        let allowPauseMissing = preview.canApplyPauseMissing
            && preview.complete
            && preview.indeterminateCount == 0
            && pauseMissingSwitch.isOn
        _ = await host.dispatchSubscription(.confirmApplyPaidSync(
            commandId: UUIDv7.generate(),
            previewId: preview.previewId,
            accountId: accountId,
            pauseMissing: allowPauseMissing
        ))
    }

    private func invalidateDisplayedPreview(message: String) {
        currentPreview = nil
        currentReceipt = nil
        itemsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        warningBannerView.isHidden = true
        summaryCountsLabel.text = message
        expiryCountdownLabel.text = ""
        pauseMissingSwitch.isOn = false
        pauseMissingSwitch.isEnabled = false
        pauseMissingReasonLabel.text = ""
        confirmApplyButton.isEnabled = false
        renderReceipt()
    }

    private func handleManagementCleared() {
        invalidateDisplayedPreview(message: "Management session disconnected.")
        if presentingViewController != nil || navigationController?.presentingViewController != nil {
            dismiss(animated: false)
        }
    }

    private func applyManagementSnapshot(_ mgmt: ManagementSnapshot) {
        let selectedAcct = selectedAccountId
        let previousPreviewId = currentPreview?.previewId

        // 3B-P0-1: Match preview strictly by `(nodeId, workspaceId, provider, selectedAccountId)`!
        let matchedPreview: PaidSyncPreviewState? = mgmt.subscriptions.paidSyncPreview.flatMap { preview in
            guard preview.nodeId == mgmt.subscriptions.nodeId,
                  preview.workspaceId == mgmt.subscriptions.workspaceId,
                  preview.provider == group.providerId,
                  let selectedAcct,
                  preview.accountId == selectedAcct
            else {
                return nil
            }
            return preview
        }

        if previousPreviewId != matchedPreview?.previewId {
            pauseMissingSwitch.isOn = false
        }

        currentPreview = matchedPreview
        if let matchedPreview {
            if let last = matchedPreview.lastReceipt, last.previewId == matchedPreview.previewId {
                currentReceipt = last
            } else if let top = mgmt.subscriptions.lastPaidSyncReceipt, top.previewId == matchedPreview.previewId {
                currentReceipt = top
            } else {
                currentReceipt = nil
            }
        } else {
            currentReceipt = nil
        }

        itemsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }

        guard let preview = matchedPreview else {
            invalidateDisplayedPreview(message: "Select an authorized account and fetch a read-only preview.")
            return
        }

        // 3B-P0-5 & C03: Read authoritative Rust `preview.isExpired`, `canApplyPauseMissing`,
        // `indeterminateCount`, and `warnings` directly!
        let expired = preview.isExpired
        let hasIndeterminate = preview.indeterminateCount > 0
        let canPauseMissing = preview.canApplyPauseMissing && preview.complete && !hasIndeterminate && !expired

        let indeterminateSummary = hasIndeterminate ? " · Indeterminate \(preview.indeterminateCount)" : ""
        summaryCountsLabel.text = "Preview \(preview.previewId) (batch \(preview.batchId), v\(preview.ruleVersion)): Added \(preview.addedCount) · Existing \(preview.existingCount) · Conflict \(preview.conflictCount) · May Pause \(preview.mayPauseCount)\(indeterminateSummary)"
        expiryCountdownLabel.text = expired
            ? "Expired — fetch a fresh preview before applying."
            : "Valid until \(preview.expiresAtMs)ms (account: \(preview.accountId))"
        expiryCountdownLabel.textColor = expired ? .systemRed : .secondaryLabel

        var warnings: [String] = []
        if expired {
            warnings.append("Preview expired; applying is blocked until a fresh preview is fetched.")
        }
        if !preview.complete {
            let reason = preview.incompleteReason ?? "upstream pages incomplete"
            warnings.append("Incomplete inventory (\(reason)): pausing missing subscriptions is strictly disabled.")
        }
        if hasIndeterminate {
            warnings.append("\(preview.indeterminateCount) indeterminate item(s): pausing missing subscriptions is strictly disabled until full inventory resolves.")
        }
        for warning in preview.warnings where !warning.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            warnings.append(warning)
        }
        warningBannerView.isHidden = warnings.isEmpty
        warningBannerLabel.text = warnings.joined(separator: "\n")

        // Strict C03 safety guards driven directly by Rust's `canApplyPauseMissing`, `complete`, `indeterminateCount`, & `isExpired`:
        if !canPauseMissing {
            pauseMissingSwitch.isOn = false
            pauseMissingSwitch.isEnabled = false
            if !preview.complete {
                pauseMissingReasonLabel.text = "Disabled: incomplete preview cannot pause missing subscriptions."
            } else if hasIndeterminate {
                pauseMissingReasonLabel.text = "Disabled: preview contains \(preview.indeterminateCount) indeterminate item(s)."
            } else if expired {
                pauseMissingReasonLabel.text = "Disabled: preview expired."
            } else {
                pauseMissingReasonLabel.text = "Disabled: pausing missing subscriptions is not permitted for this preview."
            }
        } else {
            pauseMissingSwitch.isEnabled = true
            pauseMissingReasonLabel.text = "Pause subscriptions missing from this complete paid inventory (Trove tracking only; never modifies upstream billing)."
        }

        confirmApplyButton.isEnabled = !expired

        for item in preview.items {
            let row = UILabel()
            row.font = .systemFont(ofSize: 12)
            row.numberOfLines = 0
            var parts = ["[\(item.status.displayLabel)] \(item.displayName) (\(item.targetKey))"]
            if let plan = item.planLabel { parts.append("plan: \(plan)") }
            if let conflict = item.conflictReason { parts.append("conflict: \(conflict)") }
            row.text = parts.joined(separator: " · ")
            row.textColor = item.status == .conflict ? .systemRed : (item.status == .mayPause ? .systemOrange : .label)
            itemsStack.addArrangedSubview(row)
        }

        renderReceipt()
    }

    private func renderReceipt() {
        if let receipt = currentReceipt {
            receiptBoxView.isHidden = false
            let itemLines = receipt.items.map { "\($0.targetKey): \($0.outcome.rawValue)\($0.reason.map { " (\($0))" } ?? "")" }
            receiptLabel.text = "Reconciliation Receipt [\(receipt.commandId)]: created \(receipt.createdCount), reused \(receipt.reusedCount), paused \(receipt.pausedCount), conflicts \(receipt.conflictCount)" + (itemLines.isEmpty ? "" : "\n" + itemLines.joined(separator: "\n"))
        } else {
            receiptBoxView.isHidden = true
        }
    }

    private func buildHierarchy() {
        let scroll = UIScrollView()
        scroll.translatesAutoresizingMaskIntoConstraints = false
        let stack = UIStackView()
        stack.axis = .vertical
        stack.spacing = 10
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scroll)
        scroll.addSubview(stack)

        NSLayoutConstraint.activate([
            scroll.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scroll.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scroll.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scroll.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor),

            stack.topAnchor.constraint(equalTo: scroll.contentLayoutGuide.topAnchor, constant: 16),
            stack.leadingAnchor.constraint(equalTo: scroll.frameLayoutGuide.leadingAnchor, constant: 16),
            stack.trailingAnchor.constraint(equalTo: scroll.frameLayoutGuide.trailingAnchor, constant: -16),
            stack.bottomAnchor.constraint(equalTo: scroll.contentLayoutGuide.bottomAnchor, constant: -16),
        ])

        accountControl.removeAllSegments()
        for (idx, acct) in availableAccounts.enumerated() {
            accountControl.insertSegment(withTitle: acct.label, at: idx, animated: false)
        }
        if !availableAccounts.isEmpty {
            accountControl.selectedSegmentIndex = 0
        }
        accountControl.accessibilityIdentifier = "trove.paid-sync.account"
        accountControl.addTarget(self, action: #selector(handleAccountChanged), for: .valueChanged)

        var fetchCfg = UIButton.Configuration.tinted()
        fetchCfg.title = "Fetch Read-Only Preview"
        fetchPreviewButton.configuration = fetchCfg
        fetchPreviewButton.isEnabled = !availableAccounts.isEmpty
        fetchPreviewButton.accessibilityIdentifier = "trove.paid-sync.fetch-preview"
        fetchPreviewButton.addTarget(self, action: #selector(handleFetchPreview), for: .touchUpInside)

        warningBannerView.backgroundColor = UIColor.systemOrange.withAlphaComponent(0.14)
        warningBannerView.layer.cornerRadius = 8
        warningBannerView.isHidden = true
        warningBannerView.accessibilityIdentifier = "trove.paid-sync.warning-banner"
        warningBannerLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        warningBannerLabel.textColor = .systemOrange
        warningBannerLabel.numberOfLines = 0
        warningBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        warningBannerView.addSubview(warningBannerLabel)
        NSLayoutConstraint.activate([
            warningBannerLabel.topAnchor.constraint(equalTo: warningBannerView.topAnchor, constant: 8),
            warningBannerLabel.leadingAnchor.constraint(equalTo: warningBannerView.leadingAnchor, constant: 10),
            warningBannerLabel.trailingAnchor.constraint(equalTo: warningBannerView.trailingAnchor, constant: -10),
            warningBannerLabel.bottomAnchor.constraint(equalTo: warningBannerView.bottomAnchor, constant: -8),
        ])

        summaryCountsLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        summaryCountsLabel.numberOfLines = 0
        summaryCountsLabel.accessibilityIdentifier = "trove.paid-sync.summary"

        expiryCountdownLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .regular)
        expiryCountdownLabel.numberOfLines = 0
        expiryCountdownLabel.accessibilityIdentifier = "trove.paid-sync.expiry"

        itemsStack.axis = .vertical
        itemsStack.spacing = 6

        let pauseLabel = UILabel()
        pauseLabel.font = .systemFont(ofSize: 13, weight: .medium)
        pauseLabel.text = "Pause missing tracked subscriptions"
        pauseMissingSwitch.accessibilityIdentifier = "trove.paid-sync.pause-missing-switch"
        let pauseRow = UIStackView(arrangedSubviews: [pauseLabel, pauseMissingSwitch])
        pauseRow.axis = .horizontal
        pauseRow.alignment = .center

        pauseMissingReasonLabel.font = .systemFont(ofSize: 11)
        pauseMissingReasonLabel.textColor = .secondaryLabel
        pauseMissingReasonLabel.numberOfLines = 0
        pauseMissingReasonLabel.accessibilityIdentifier = "trove.paid-sync.pause-missing-reason"

        var confirmCfg = UIButton.Configuration.filled()
        confirmCfg.title = "Confirm Apply Paid Sync"
        confirmApplyButton.configuration = confirmCfg
        confirmApplyButton.isEnabled = false
        confirmApplyButton.accessibilityIdentifier = "trove.paid-sync.confirm-apply"
        confirmApplyButton.addTarget(self, action: #selector(handleConfirmApply), for: .touchUpInside)

        receiptBoxView.backgroundColor = UIColor.systemGreen.withAlphaComponent(0.12)
        receiptBoxView.layer.cornerRadius = 8
        receiptBoxView.isHidden = true
        receiptBoxView.accessibilityIdentifier = "trove.paid-sync.receipt"
        receiptLabel.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
        receiptLabel.numberOfLines = 0
        receiptLabel.translatesAutoresizingMaskIntoConstraints = false
        receiptBoxView.addSubview(receiptLabel)
        NSLayoutConstraint.activate([
            receiptLabel.topAnchor.constraint(equalTo: receiptBoxView.topAnchor, constant: 8),
            receiptLabel.leadingAnchor.constraint(equalTo: receiptBoxView.leadingAnchor, constant: 10),
            receiptLabel.trailingAnchor.constraint(equalTo: receiptBoxView.trailingAnchor, constant: -10),
            receiptLabel.bottomAnchor.constraint(equalTo: receiptBoxView.bottomAnchor, constant: -8),
        ])

        stack.addArrangedSubview(accountControl)
        stack.addArrangedSubview(fetchPreviewButton)
        stack.addArrangedSubview(warningBannerView)
        stack.addArrangedSubview(summaryCountsLabel)
        stack.addArrangedSubview(expiryCountdownLabel)
        stack.addArrangedSubview(itemsStack)
        stack.addArrangedSubview(pauseRow)
        stack.addArrangedSubview(pauseMissingReasonLabel)
        stack.addArrangedSubview(confirmApplyButton)
        stack.addArrangedSubview(receiptBoxView)
    }

    @objc private func handleAccountChanged() {
        pendingCancelPreviewTask?.cancel()
        invalidateDisplayedPreview(message: "Account changed — fetch a fresh read-only preview before applying.")
        pendingCancelPreviewTask = Task { @MainActor [weak self] in
            guard let self, !Task.isCancelled else { return }
            _ = await self.host.dispatchSubscription(.cancelPaidSyncPreview)
        }
    }

    @objc private func handleFetchPreview() {
        Task { @MainActor in await requestPreview() }
    }

    @objc private func handleConfirmApply() {
        Task { @MainActor in await confirmApply() }
    }

    @objc private func handleClose() {
        pendingCancelPreviewTask?.cancel()
        pendingCancelPreviewTask = nil
        Task { @MainActor in
            _ = await host.dispatchSubscription(.cancelPaidSyncPreview)
            if presentingViewController != nil || navigationController?.presentingViewController != nil {
                dismiss(animated: true)
            }
        }
    }
}
