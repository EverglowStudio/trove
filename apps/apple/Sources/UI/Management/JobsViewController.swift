import UIKit

/// Pure-UIKit P4 Jobs & JobTargets Activity controller (D01–D06, F04).
/// Displays workspace-authorized parent jobs + expandable `JobTarget` child rows keyed by `target_key`,
/// exact two-level Rust progress/rate/ETA/retry/stage meters, strict stale/disconnected ETA suppression,
/// shared ref-counted observation acquisition/release (never cancelling jobs on disappear),
/// capability-gated Pause/Resume/Cancel controls, and "View This Batch" sheet presentation.
@MainActor
final class JobsViewController: UIViewController {
    enum Item: Hashable, Sendable {
        case job(runCommandId: String)
        case target(runCommandId: String, targetKey: String)
        case loadMoreTargets(runCommandId: String)
        case loadMoreJobs
        case emptyState
    }

    let host: UiHostController
    /// Callback invoked when the user clicks "Open Imported Works" inside `BatchResultsViewController`.
    var onOpenImportedWorks: (([String], String) -> Void)?
    /// Callback invoked with the complete D06 `BatchViewOpenContext` (`workIds`, `batchMemberIds`, `pendingSyncFileIds`).
    var onOpenBatchContext: ((BatchViewOpenContext) -> Void)?

    private(set) var currentSnapshot: ActivitySnapshot?
    private(set) var currentConnection: ConnectionSnapshot?
    private(set) var presentedBatchController: BatchResultsViewController?
    private(set) var acquiredObservationKeys: Set<JobObservationKey> = []

    /// Auditable incremental-update counters (E07): proves progress ticks NEVER call full `reloadData()`
    /// and ONLY reconfigure the exact affected job/target row(s)!
    private(set) var fullReloadCount: Int = 0
    private(set) var lastReconfiguredItems: [Item] = []
    private(set) var totalReconfiguredItemCount: Int = 0

    let observerId = "apple-jobs-\(UUID().uuidString.prefix(8))"
    private var managementToken: UUID?
    private var managementClearedToken: UUID?
    private var connectionToken: UUID?
    private var isObservingVisible = false
    private var didInitialLoad = false
    private var selectedStatusFilter: String?
    private(set) var pendingFocusRunCommandId: String?

    private let headerBar = UIView()
    private let titleLabel = UILabel()
    let statusFilterControl = UISegmentedControl(items: ["All", "Running", "Paused", "Failed", "Succeeded"])
    let refreshButton = UIButton(type: .system)
    let errorBannerView = UIView()
    let errorBannerLabel = UILabel()

    var collectionView: UICollectionView!
    private var dataSource: UICollectionViewDiffableDataSource<Int, Item>!
    private var jobsById: [String: JobRowState] = [:]
    private var previousJobsById: [String: JobRowState] = [:]
    private var previousConnectionDisconnected: Bool = false
    private var previousHasMoreJobs: Bool = false

    init(host: UiHostController) {
        self.host = host
        super.init(nibName: nil, bundle: nil)
        title = "Jobs"
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    deinit {
        let host = self.host
        let mToken = managementToken
        let clearedToken = managementClearedToken
        let cToken = connectionToken
        Task { @MainActor in
            if let mToken { host.removeManagementObserver(mToken) }
            if let clearedToken { host.removeManagementClearedObserver(clearedToken) }
            if let cToken { host.removeConnectionObserver(cToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.management.jobs"

        configureHeader()
        configureCollectionView()
        installConstraints()

        managementToken = host.observeManagement { [weak self] mgmt in
            self?.applyActivitySnapshot(mgmt.activity)
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            self?.handleManagementCleared()
        }
        connectionToken = host.observeConnection { [weak self] conn in
            guard let self else { return }
            self.currentConnection = conn
            if self.isConnectionDisconnected != self.previousConnectionDisconnected,
               let activity = self.currentSnapshot
            {
                self.rebuildCollectionSnapshot(activity)
            }
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        // 3B-P1-8: Bootstrap management session before loading jobs.
        _ = try? host.ensureManagementSession()
        beginObservation()
        if !didInitialLoad, host.managementDriver != nil {
            didInitialLoad = true
            Task { @MainActor in
                _ = await host.dispatchActivity(.loadJobs(statusFilter: selectedStatusFilter, providerFilter: nil, reset: true))
            }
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

    // MARK: - Shared Ref-Counted Observation Lifecycle (Never Cancels Running Jobs!)

    func beginObservation() {
        isObservingVisible = true
        syncActiveObservations()
    }

    /// Releases every acquired shared observation WITHOUT sending any job cancellation!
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

    /// Opens `BatchResultsViewController` for `runCommandId` and dispatches `.openViewThisBatch`.
    @discardableResult
    func openViewThisBatch(runCommandId: String) async -> BatchResultsViewController {
        _ = await host.dispatchActivity(.openViewThisBatch(runCommandId: runCommandId))
        let batchVC = BatchResultsViewController(
            host: host,
            runCommandId: runCommandId,
            onOpenImportedWorks: onOpenImportedWorks,
            onOpenBatchContext: onOpenBatchContext
        )
        presentedBatchController = batchVC
        let nav = UINavigationController(rootViewController: batchVC)
        nav.modalPresentationStyle = .formSheet
        if presentedViewController == nil && view.window != nil {
            present(nav, animated: true)
        }
        return batchVC
    }

    /// Jumps to a job (even if off-page!), loading it via Rust `FocusOrLoadJob`, expanding it, and scrolling once loaded (3B-P1-15).
    func focusJob(runCommandId: String) {
        pendingFocusRunCommandId = runCommandId
        _ = try? host.ensureManagementSession()
        Task { @MainActor in
            _ = await host.dispatchActivity(.focusOrLoadJob(runCommandId: runCommandId))
        }
    }

    /// Immediately clears all cached activity & batch state on auth revocation or session replacement (3B-P0-4).
    private func handleManagementCleared() {
        currentSnapshot = nil
        jobsById.removeAll()
        previousJobsById.removeAll()
        previousHasMoreJobs = false
        lastReconfiguredItems.removeAll()
        acquiredObservationKeys.removeAll()
        pendingFocusRunCommandId = nil
        didInitialLoad = false
        errorBannerView.isHidden = true
        if let batchVC = presentedBatchController {
            if batchVC.presentingViewController != nil || batchVC.navigationController?.presentingViewController != nil {
                batchVC.dismiss(animated: false)
            }
            presentedBatchController = nil
        }
        if isViewLoaded {
            var emptySnap = NSDiffableDataSourceSnapshot<Int, Item>()
            emptySnap.appendSections([0])
            emptySnap.appendItems([.emptyState], toSection: 0)
            dataSource.apply(emptySnap, animatingDifferences: false)
        }
    }

    // MARK: - Snapshot Application

    private func applyActivitySnapshot(_ activity: ActivitySnapshot) {
        currentSnapshot = activity
        jobsById = Dictionary(uniqueKeysWithValues: activity.jobs.map { ($0.runCommandId, $0) })

        if let err = activity.lastError {
            errorBannerView.isHidden = false
            errorBannerLabel.text = "[\(err.code.rawValue)] \(err.message)"
        } else {
            errorBannerView.isHidden = true
        }

        rebuildCollectionSnapshot(activity)
        syncActiveObservations()

        // 3B-P1-15: Retain pending focus until the off-page job arrives, then scroll to it cleanly.
        if let targetFocus = pendingFocusRunCommandId ?? activity.focusedRunCommandId,
           jobsById[targetFocus] != nil,
           let indexPath = dataSource.indexPath(for: .job(runCommandId: targetFocus))
        {
            if pendingFocusRunCommandId == targetFocus {
                pendingFocusRunCommandId = nil
            }
            if isViewLoaded, collectionView.window != nil {
                collectionView.scrollToItem(at: indexPath, at: .centeredVertically, animated: true)
            }
        }
    }

    private func rebuildCollectionSnapshot(_ activity: ActivitySnapshot) {
        guard isViewLoaded else { return }
        var snap = NSDiffableDataSourceSnapshot<Int, Item>()
        snap.appendSections([0])

        var items: [Item] = []
        if activity.jobs.isEmpty {
            items.append(.emptyState)
        } else {
            for job in activity.jobs {
                items.append(.job(runCommandId: job.runCommandId))
                if job.expanded {
                    for target in job.orderedTargets {
                        items.append(.target(runCommandId: job.runCommandId, targetKey: target.targetKey))
                    }
                    if job.hasMoreTargets {
                        items.append(.loadMoreTargets(runCommandId: job.runCommandId))
                    }
                }
            }
            if activity.hasMore {
                items.append(.loadMoreJobs)
            }
        }
        snap.appendItems(items, toSection: 0)

        // E07: Compute minimal per-row diff so progress ticks and settlement ONLY reconfigure affected row(s),
        // NEVER calling `collectionView.reloadData()`!
        let existingItems = Set(dataSource.snapshot().itemIdentifiers)
        let disconnectedChanged = (isConnectionDisconnected != previousConnectionDisconnected)
        var changedItems: [Item] = []
        for item in items where existingItems.contains(item) {
            switch item {
            case let .job(runId):
                guard let newJob = jobsById[runId] else { continue }
                if disconnectedChanged {
                    changedItems.append(item)
                } else if let oldJob = previousJobsById[runId] {
                    if Self.jobHeaderChanged(old: oldJob, new: newJob) {
                        changedItems.append(item)
                    }
                } else {
                    changedItems.append(item)
                }
            case let .target(runId, targetKey):
                guard let newJob = jobsById[runId], let newTarget = newJob.targets[targetKey] else { continue }
                let oldJob = previousJobsById[runId]
                let oldTarget = oldJob?.targets[targetKey]
                let staleChanged = (oldJob?.progress.observationStale != newJob.progress.observationStale)
                if disconnectedChanged || staleChanged || oldTarget != newTarget {
                    changedItems.append(item)
                }
            case let .loadMoreTargets(runId):
                if previousJobsById[runId]?.hasMoreTargets != jobsById[runId]?.hasMoreTargets {
                    changedItems.append(item)
                }
            case .loadMoreJobs:
                if previousHasMoreJobs != activity.hasMore {
                    changedItems.append(item)
                }
            case .emptyState:
                break
            }
        }

        let currentSnapshotIds = dataSource.snapshot().itemIdentifiers
        if changedItems.isEmpty && currentSnapshotIds == items {
            previousJobsById = jobsById
            previousConnectionDisconnected = isConnectionDisconnected
            previousHasMoreJobs = activity.hasMore
            return
        }

        if !changedItems.isEmpty {
            snap.reconfigureItems(changedItems)
            lastReconfiguredItems = changedItems
            totalReconfiguredItemCount += changedItems.count
        }
        previousJobsById = jobsById
        previousConnectionDisconnected = isConnectionDisconnected
        previousHasMoreJobs = activity.hasMore

        dataSource.apply(snap, animatingDifferences: false)
    }

    private static func jobHeaderChanged(old: JobRowState, new: JobRowState) -> Bool {
        old.namespace != new.namespace
            || old.workspaceId != new.workspaceId
            || old.nodeId != new.nodeId
            || old.name != new.name
            || old.providerId != new.providerId
            || old.durableRevision != new.durableRevision
            || old.progress != new.progress
            || old.expanded != new.expanded
            || old.nextTargetCursor != new.nextTargetCursor
            || old.hasMoreTargets != new.hasMoreTargets
            || old.supportsPause != new.supportsPause
            || old.supportsResume != new.supportsResume
            || old.supportsCancel != new.supportsCancel
            || old.supportsRetry != new.supportsRetry
            || old.errorId != new.errorId
            || old.observationKey != new.observationKey
    }

    private func syncActiveObservations() {
        guard isObservingVisible, let activity = currentSnapshot else { return }
        let desired = Set(activity.jobs.filter { !$0.progress.state.isTerminal }.map(\.observationKey))
        let toAcquire = desired.subtracting(acquiredObservationKeys)
        let toRelease = acquiredObservationKeys.subtracting(desired)
        acquiredObservationKeys = desired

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

    private var isConnectionDisconnected: Bool {
        guard let phase = currentConnection?.phase else { return false }
        return phase == .offline || phase == .daemonUnavailable
    }

    // MARK: - View Construction

    private func configureHeader() {
        headerBar.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(headerBar)

        titleLabel.text = "Jobs & Activity"
        titleLabel.font = .systemFont(ofSize: 18, weight: .semibold)
        titleLabel.translatesAutoresizingMaskIntoConstraints = false

        statusFilterControl.selectedSegmentIndex = 0
        statusFilterControl.accessibilityIdentifier = "trove.jobs.status-filter"
        statusFilterControl.addTarget(self, action: #selector(handleFilterChanged), for: .valueChanged)
        statusFilterControl.translatesAutoresizingMaskIntoConstraints = false

        var refreshCfg = UIButton.Configuration.tinted()
        refreshCfg.title = "Refresh"
        refreshCfg.image = UIImage(systemName: "arrow.clockwise")
        refreshCfg.imagePadding = 4
        refreshButton.configuration = refreshCfg
        refreshButton.accessibilityIdentifier = "trove.jobs.refresh"
        refreshButton.addTarget(self, action: #selector(handleRefresh), for: .touchUpInside)
        refreshButton.translatesAutoresizingMaskIntoConstraints = false

        headerBar.addSubview(titleLabel)
        headerBar.addSubview(statusFilterControl)
        headerBar.addSubview(refreshButton)

        errorBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.12)
        errorBannerView.layer.cornerRadius = 8
        errorBannerView.isHidden = true
        errorBannerView.translatesAutoresizingMaskIntoConstraints = false
        errorBannerView.accessibilityIdentifier = "trove.jobs.error-banner"
        errorBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        errorBannerLabel.textColor = .systemRed
        errorBannerLabel.numberOfLines = 0
        errorBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        errorBannerView.addSubview(errorBannerLabel)
        view.addSubview(errorBannerView)

        NSLayoutConstraint.activate([
            titleLabel.leadingAnchor.constraint(equalTo: headerBar.leadingAnchor, constant: 16),
            titleLabel.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            statusFilterControl.leadingAnchor.constraint(greaterThanOrEqualTo: titleLabel.trailingAnchor, constant: 12),
            statusFilterControl.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            refreshButton.leadingAnchor.constraint(equalTo: statusFilterControl.trailingAnchor, constant: 10),
            refreshButton.trailingAnchor.constraint(equalTo: headerBar.trailingAnchor, constant: -16),
            refreshButton.centerYAnchor.constraint(equalTo: headerBar.centerYAnchor),

            errorBannerLabel.topAnchor.constraint(equalTo: errorBannerView.topAnchor, constant: 8),
            errorBannerLabel.leadingAnchor.constraint(equalTo: errorBannerView.leadingAnchor, constant: 10),
            errorBannerLabel.trailingAnchor.constraint(equalTo: errorBannerView.trailingAnchor, constant: -10),
            errorBannerLabel.bottomAnchor.constraint(equalTo: errorBannerView.bottomAnchor, constant: -8),
        ])
    }

    private func configureCollectionView() {
        let layout = UICollectionViewCompositionalLayout { _, _ in
            let itemSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .estimated(120))
            let item = NSCollectionLayoutItem(layoutSize: itemSize)
            let groupSize = NSCollectionLayoutSize(widthDimension: .fractionalWidth(1.0), heightDimension: .estimated(120))
            let group = NSCollectionLayoutGroup.vertical(layoutSize: groupSize, subitems: [item])
            let section = NSCollectionLayoutSection(group: group)
            section.interGroupSpacing = 8
            section.contentInsets = NSDirectionalEdgeInsets(top: 8, leading: 16, bottom: 16, trailing: 16)
            return section
        }

        collectionView = UICollectionView(frame: .zero, collectionViewLayout: layout)
        collectionView.translatesAutoresizingMaskIntoConstraints = false
        collectionView.backgroundColor = .systemBackground
        collectionView.accessibilityIdentifier = "trove.jobs.collection"
        view.addSubview(collectionView)

        let jobReg = UICollectionView.CellRegistration<JobRowCell, Item> { [weak self] cell, _, item in
            guard let self,
                  case let .job(runId) = item,
                  let job = self.jobsById[runId]
            else { return }
            cell.configure(
                job: job,
                connectionDisconnected: self.isConnectionDisconnected,
                onToggleExpand: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.dispatchActivity(.setJobExpanded(runCommandId: runId, expanded: !job.expanded))
                    }
                },
                onPause: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.pauseJob(runCommandId: runId)
                    }
                },
                onResume: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.resumeJob(runCommandId: runId)
                    }
                },
                onCancel: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.cancelJob(runCommandId: runId)
                    }
                },
                onViewBatch: { [weak self] in
                    Task { @MainActor in
                        _ = await self?.openViewThisBatch(runCommandId: runId)
                    }
                }
            )
        }

        let targetReg = UICollectionView.CellRegistration<JobTargetRowCell, Item> { [weak self] cell, _, item in
            guard let self,
                  case let .target(runId, targetKey) = item,
                  let job = self.jobsById[runId],
                  let target = job.targets[targetKey]
            else { return }
            cell.configure(
                runCommandId: runId,
                target: target,
                parentStale: job.progress.observationStale || self.isConnectionDisconnected
            )
        }

        let footerReg = UICollectionView.CellRegistration<JobsUtilityCell, Item> { [weak self] cell, _, item in
            guard let self else { return }
            switch item {
            case let .loadMoreTargets(runId):
                cell.configure(
                    text: "More targets in \(runId)",
                    buttonTitle: "Load More Targets",
                    id: "trove.jobs.load-more-targets.\(runId)"
                ) { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.dispatchActivity(.loadMoreTargets(runCommandId: runId))
                    }
                }
            case .loadMoreJobs:
                cell.configure(
                    text: "Additional workspace jobs available",
                    buttonTitle: "Load More Jobs",
                    id: "trove.jobs.load-more"
                ) { [weak self] in
                    Task { @MainActor in
                        _ = await self?.host.dispatchActivity(.loadJobs(
                            statusFilter: self?.selectedStatusFilter,
                            providerFilter: nil,
                            reset: false
                        ))
                    }
                }
            case .emptyState:
                cell.configure(text: "No jobs found in this workspace.", buttonTitle: nil, id: "trove.jobs.empty", onTap: nil)
            default:
                break
            }
        }

        dataSource = UICollectionViewDiffableDataSource<Int, Item>(collectionView: collectionView) { cv, indexPath, item in
            switch item {
            case .job:
                return cv.dequeueConfiguredReusableCell(using: jobReg, for: indexPath, item: item)
            case .target:
                return cv.dequeueConfiguredReusableCell(using: targetReg, for: indexPath, item: item)
            case .loadMoreTargets, .loadMoreJobs, .emptyState:
                return cv.dequeueConfiguredReusableCell(using: footerReg, for: indexPath, item: item)
            }
        }
    }

    private func installConstraints() {
        NSLayoutConstraint.activate([
            headerBar.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            headerBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            headerBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            headerBar.heightAnchor.constraint(equalToConstant: 48),

            errorBannerView.topAnchor.constraint(equalTo: headerBar.bottomAnchor, constant: 4),
            errorBannerView.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 16),
            errorBannerView.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -16),

            collectionView.topAnchor.constraint(equalTo: errorBannerView.bottomAnchor, constant: 4),
            collectionView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            collectionView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            collectionView.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
    }

    @objc private func handleFilterChanged() {
        // 3B-P1-16: Map Succeeded chip to `"completed"` matching `trove-management` status wire contract!
        let filters: [String?] = [nil, "running", "paused", "failed", "completed"]
        let idx = statusFilterControl.selectedSegmentIndex
        selectedStatusFilter = filters.indices.contains(idx) ? filters[idx] : nil
        Task { @MainActor in
            _ = await host.dispatchActivity(.loadJobs(statusFilter: selectedStatusFilter, providerFilter: nil, reset: true))
        }
    }

    @objc private func handleRefresh() {
        _ = try? host.ensureManagementSession()
        Task { @MainActor in
            _ = await host.dispatchActivity(.loadJobs(statusFilter: selectedStatusFilter, providerFilter: nil, reset: true))
        }
    }
}

// MARK: - Formatting Helpers (Strict Rust Value Rendering — Zero Swift Rate/ETA Math!)

enum ProgressMeterFormatter {
    static func formatQuantity(_ value: UInt64, unit: String) -> String {
        switch unit.lowercased() {
        case "bytes", "byte", "b":
            return formatBytes(Double(value))
        case "mib":
            return "\(value) MiB"
        case "items", "item", "files":
            return "\(value) items"
        case "ms":
            return "\(value) ms"
        default:
            return unit.isEmpty ? "\(value)" : "\(value) \(unit)"
        }
    }

    static func formatRate(_ rate: Double?, unit: String) -> String {
        guard let rate else { return "—" }
        switch unit.lowercased() {
        case "bytes", "byte", "b":
            return "\(formatBytes(rate))/s"
        case "mib":
            return String(format: "%.1f MiB/s", rate)
        case "items", "item", "files":
            return String(format: "%.1f items/s", rate)
        default:
            return unit.isEmpty ? String(format: "%.1f/s", rate) : String(format: "%.1f %@/s", rate, unit)
        }
    }

    static func formatBytes(_ bytes: Double) -> String {
        let gib = 1024.0 * 1024.0 * 1024.0
        let mib = 1024.0 * 1024.0
        let kib = 1024.0
        if bytes >= gib { return String(format: "%.2f GiB", bytes / gib) }
        if bytes >= mib { return String(format: "%.1f MiB", bytes / mib) }
        if bytes >= kib { return String(format: "%.1f KiB", bytes / kib) }
        return String(format: "%.0f B", bytes)
    }

    static func formatEta(
        etaSeconds: UInt64?,
        etaBasis: String,
        waitingReason: WaitingReason,
        stale: Bool,
        paused: Bool
    ) -> String {
        if stale || waitingReason == .disconnected {
            return "Stale — Disconnected"
        }
        if paused || waitingReason == .paused {
            return "Paused"
        }
        if let wait = waitingReason.displayLabel, etaSeconds == nil {
            return wait
        }
        guard let secs = etaSeconds else {
            return "—"
        }
        let duration: String
        if secs >= 3600 {
            duration = "\(secs / 3600)h \((secs % 3600) / 60)m"
        } else if secs >= 60 {
            duration = "\(secs / 60)m \(secs % 60)s"
        } else {
            duration = "\(secs)s"
        }
        return etaBasis.isEmpty ? "ETA \(duration)" : "ETA \(duration) (\(etaBasis))"
    }
}

// MARK: - Parent Job Row Cell

final class JobRowCell: UICollectionViewCell {
    let titleLabel = UILabel()
    let stateBadgeLabel = UILabel()
    let staleBadgeLabel = UILabel()
    let progressView = UIProgressView(progressViewStyle: .default)
    let metricsLabel = UILabel()
    let etaLabel = UILabel()
    let retriesLabel = UILabel()
    let stagesStack = UIStackView()

    let expandButton = UIButton(type: .system)
    let pauseButton = UIButton(type: .system)
    let resumeButton = UIButton(type: .system)
    let cancelButton = UIButton(type: .system)
    let viewBatchButton = UIButton(type: .system)

    private var onToggleExpand: (() -> Void)?
    private var onPause: (() -> Void)?
    private var onResume: (() -> Void)?
    private var onCancel: (() -> Void)?
    private var onViewBatch: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.backgroundColor = .secondarySystemBackground
        contentView.layer.cornerRadius = 10

        titleLabel.font = .systemFont(ofSize: 14, weight: .semibold)
        stateBadgeLabel.font = .systemFont(ofSize: 11, weight: .semibold)
        stateBadgeLabel.layer.cornerRadius = 6
        stateBadgeLabel.clipsToBounds = true

        staleBadgeLabel.font = .systemFont(ofSize: 11, weight: .semibold)
        staleBadgeLabel.textColor = .systemOrange
        staleBadgeLabel.isHidden = true

        metricsLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .medium)
        metricsLabel.numberOfLines = 0

        etaLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .regular)
        etaLabel.textColor = .secondaryLabel
        etaLabel.numberOfLines = 0

        retriesLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        retriesLabel.textColor = .systemOrange
        retriesLabel.isHidden = true

        stagesStack.axis = .vertical
        stagesStack.spacing = 2

        expandButton.addTarget(self, action: #selector(handleExpand), for: .touchUpInside)
        pauseButton.setTitle("Pause", for: .normal)
        pauseButton.addTarget(self, action: #selector(handlePause), for: .touchUpInside)
        resumeButton.setTitle("Resume", for: .normal)
        resumeButton.addTarget(self, action: #selector(handleResume), for: .touchUpInside)
        cancelButton.setTitle("Cancel", for: .normal)
        cancelButton.tintColor = .systemRed
        cancelButton.addTarget(self, action: #selector(handleCancel), for: .touchUpInside)

        var batchCfg = UIButton.Configuration.tinted()
        batchCfg.title = "View This Batch"
        viewBatchButton.configuration = batchCfg
        viewBatchButton.addTarget(self, action: #selector(handleViewBatch), for: .touchUpInside)

        let topRow = UIStackView(arrangedSubviews: [titleLabel, stateBadgeLabel, staleBadgeLabel])
        topRow.axis = .horizontal
        topRow.spacing = 8
        topRow.alignment = .center

        let controlsRow = UIStackView(arrangedSubviews: [expandButton, pauseButton, resumeButton, cancelButton, viewBatchButton])
        controlsRow.axis = .horizontal
        controlsRow.spacing = 8

        let stack = UIStackView(arrangedSubviews: [
            topRow,
            progressView,
            metricsLabel,
            etaLabel,
            retriesLabel,
            stagesStack,
            controlsRow,
        ])
        stack.axis = .vertical
        stack.spacing = 6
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
        job: JobRowState,
        connectionDisconnected: Bool,
        onToggleExpand: @escaping () -> Void,
        onPause: @escaping () -> Void,
        onResume: @escaping () -> Void,
        onCancel: @escaping () -> Void,
        onViewBatch: @escaping () -> Void
    ) {
        self.onToggleExpand = onToggleExpand
        self.onPause = onPause
        self.onResume = onResume
        self.onCancel = onCancel
        self.onViewBatch = onViewBatch

        let prog = job.progress
        let isStale = prog.observationStale || prog.waitingReason == .disconnected || connectionDisconnected
        let primaryUnit = prog.stageMeters.first?.unit ?? "bytes"

        accessibilityIdentifier = "trove.jobs.row.\(job.runCommandId)"
        titleLabel.text = "\(job.name) (\(job.providerId))"
        stateBadgeLabel.text = "  \(prog.state.displayLabel) · \(prog.phase)  "
        stateBadgeLabel.backgroundColor = prog.state == .failed
            ? UIColor.systemRed.withAlphaComponent(0.18)
            : (prog.state == .succeeded ? UIColor.systemGreen.withAlphaComponent(0.18) : UIColor.systemBlue.withAlphaComponent(0.16))
        stateBadgeLabel.textColor = prog.state == .failed ? .systemRed : (prog.state == .succeeded ? .systemGreen : .systemBlue)

        staleBadgeLabel.isHidden = !isStale
        staleBadgeLabel.text = "Observation Stale — Disconnected"
        staleBadgeLabel.accessibilityIdentifier = "trove.jobs.stale.\(job.runCommandId)"

        // Progress bar & exact Rust percentage (never fabricated!)
        let percentText: String
        if prog.totalKind == .unknown {
            percentText = "Unknown total"
            progressView.progress = 0
        } else if let pct = prog.displayPercent {
            percentText = prog.totalKind == .estimated ? "~\(pct)%" : "\(pct)%"
            progressView.progress = Float(min(100, pct)) / 100.0
        } else {
            percentText = "—"
            progressView.progress = 0
        }

        let completedStr = ProgressMeterFormatter.formatQuantity(prog.completed, unit: primaryUnit)
        let totalStr = prog.total.map { ProgressMeterFormatter.formatQuantity($0, unit: primaryUnit) } ?? "?"
        let rateStr = isStale ? "—" : ProgressMeterFormatter.formatRate(prog.ratePerSec, unit: primaryUnit)
        let targetsStr = "\(prog.targetsDone)/\(prog.targetsKnown)\(prog.targetsFinal ? "" : "+") targets"
        metricsLabel.text = "\(percentText) · \(completedStr) / \(totalStr) · \(rateStr) · \(targetsStr)"
        metricsLabel.accessibilityIdentifier = "trove.jobs.metrics.\(job.runCommandId)"

        // Strict stale/paused ETA suppression (D04 / E07)
        etaLabel.text = ProgressMeterFormatter.formatEta(
            etaSeconds: isStale ? nil : prog.etaSeconds,
            etaBasis: prog.etaBasis,
            waitingReason: isStale ? .disconnected : prog.waitingReason,
            stale: isStale,
            paused: prog.state == .paused
        )
        etaLabel.textColor = isStale ? .systemOrange : .secondaryLabel
        etaLabel.accessibilityIdentifier = "trove.jobs.eta.\(job.runCommandId)"

        if prog.bytesRetried > 0 {
            retriesLabel.isHidden = false
            retriesLabel.text = "Retried: \(ProgressMeterFormatter.formatQuantity(prog.bytesRetried, unit: primaryUnit))"
        } else {
            retriesLabel.isHidden = true
        }
        retriesLabel.accessibilityIdentifier = "trove.jobs.retries.\(job.runCommandId)"

        // Parallel stage meters displayed SEPARATELY (never summed!)
        stagesStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        for stage in prog.stageMeters {
            let lbl = UILabel()
            lbl.font = .monospacedDigitSystemFont(ofSize: 11, weight: .regular)
            lbl.textColor = .secondaryLabel
            let stageDone = ProgressMeterFormatter.formatQuantity(stage.completed, unit: stage.unit)
            let stageTot = stage.total.map { ProgressMeterFormatter.formatQuantity($0, unit: stage.unit) } ?? "?"
            let stageRate = isStale ? "—" : ProgressMeterFormatter.formatRate(stage.ratePerSec, unit: stage.unit)
            let stageEta = ProgressMeterFormatter.formatEta(
                etaSeconds: isStale ? nil : stage.etaSeconds,
                etaBasis: stage.etaBasis,
                waitingReason: isStale ? .disconnected : stage.waitingReason,
                stale: isStale,
                paused: prog.state == .paused
            )
            lbl.text = "Stage [\(stage.phase)]: \(stageDone) / \(stageTot) · \(stageRate) · \(stageEta)"
            stagesStack.addArrangedSubview(lbl)
        }

        expandButton.setTitle(job.expanded ? "Hide Targets ▴" : "Show Targets ▾", for: .normal)
        expandButton.accessibilityIdentifier = "trove.jobs.expand.\(job.runCommandId)"

        // Capability-gated controls
        pauseButton.isHidden = !job.supportsPause
        pauseButton.isEnabled = job.supportsPause && prog.state.isActive
        pauseButton.accessibilityIdentifier = "trove.jobs.pause.\(job.runCommandId)"

        resumeButton.isHidden = !job.supportsResume
        resumeButton.isEnabled = job.supportsResume && prog.state == .paused
        resumeButton.accessibilityIdentifier = "trove.jobs.resume.\(job.runCommandId)"

        cancelButton.isHidden = !job.supportsCancel
        cancelButton.isEnabled = job.supportsCancel && !prog.state.isTerminal
        cancelButton.accessibilityIdentifier = "trove.jobs.cancel.\(job.runCommandId)"

        viewBatchButton.accessibilityIdentifier = "trove.jobs.view-batch.\(job.runCommandId)"
    }

    @objc private func handleExpand() { onToggleExpand?() }
    @objc private func handlePause() { onPause?() }
    @objc private func handleResume() { onResume?() }
    @objc private func handleCancel() { onCancel?() }
    @objc private func handleViewBatch() { onViewBatch?() }
}

// MARK: - Expanded Child JobTarget Cell (Keyed by `target_key`)

final class JobTargetRowCell: UICollectionViewCell {
    let titleLabel = UILabel()
    let metricsLabel = UILabel()
    let etaLabel = UILabel()
    let stagesStack = UIStackView()
    let extraLabel = UILabel()

    override init(frame: CGRect) {
        super.init(frame: frame)
        contentView.backgroundColor = .tertiarySystemBackground
        contentView.layer.cornerRadius = 8

        titleLabel.font = .systemFont(ofSize: 13, weight: .medium)
        metricsLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        metricsLabel.numberOfLines = 0
        etaLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .regular)
        etaLabel.textColor = .secondaryLabel
        stagesStack.axis = .vertical
        stagesStack.spacing = 2
        extraLabel.font = .systemFont(ofSize: 11)
        extraLabel.textColor = .systemOrange
        extraLabel.numberOfLines = 0

        let stack = UIStackView(arrangedSubviews: [titleLabel, metricsLabel, etaLabel, stagesStack, extraLabel])
        stack.axis = .vertical
        stack.spacing = 3
        stack.translatesAutoresizingMaskIntoConstraints = false
        contentView.addSubview(stack)

        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 8),
            stack.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 28),
            stack.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -8),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configure(runCommandId: String, target: JobTargetRowState, parentStale: Bool) {
        let isStale = target.observationStale || parentStale || target.waitingReason == .disconnected
        accessibilityIdentifier = "trove.jobs.target.\(runCommandId).\(target.targetKey)"
        titleLabel.text = "\(target.name) [\(target.mediaKind)] · \(target.phase)"

        let pctStr: String
        if target.totalKind == .unknown {
            pctStr = "Unknown total"
        } else if let p = target.percent {
            let rounded = Int(p.rounded())
            pctStr = target.totalKind == .estimated ? "~\(rounded)%" : "\(rounded)%"
        } else {
            pctStr = "—"
        }

        let doneStr = ProgressMeterFormatter.formatQuantity(target.completed, unit: target.unit)
        let totStr = target.total.map { ProgressMeterFormatter.formatQuantity($0, unit: target.unit) } ?? "?"
        let rateStr = isStale ? "—" : ProgressMeterFormatter.formatRate(target.ratePerSec, unit: target.unit)
        metricsLabel.text = "\(pctStr) · \(doneStr) / \(totStr) · \(rateStr)"
        metricsLabel.accessibilityIdentifier = "trove.jobs.target.metrics.\(target.targetKey)"

        etaLabel.text = ProgressMeterFormatter.formatEta(
            etaSeconds: isStale ? nil : target.etaSeconds,
            etaBasis: target.etaBasis,
            waitingReason: isStale ? .disconnected : target.waitingReason,
            stale: isStale,
            paused: target.waitingReason == .paused
        )
        etaLabel.textColor = isStale ? .systemOrange : .secondaryLabel
        etaLabel.accessibilityIdentifier = "trove.jobs.target.eta.\(target.targetKey)"

        // D03: Render per-stage rates & ETAs independently on each JobTarget row (never merged or summed)!
        stagesStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        stagesStack.isHidden = target.stageMeters.isEmpty
        for stage in target.stageMeters {
            let lbl = UILabel()
            lbl.font = .monospacedDigitSystemFont(ofSize: 11, weight: .regular)
            lbl.textColor = isStale ? .systemOrange : .secondaryLabel
            lbl.numberOfLines = 0
            let stageDone = ProgressMeterFormatter.formatQuantity(stage.completed, unit: stage.unit)
            let stageTot = stage.total.map { ProgressMeterFormatter.formatQuantity($0, unit: stage.unit) } ?? "?"
            let stageRate = isStale ? "—" : ProgressMeterFormatter.formatRate(stage.ratePerSec, unit: stage.unit)
            let stageEta = ProgressMeterFormatter.formatEta(
                etaSeconds: isStale ? nil : stage.etaSeconds,
                etaBasis: stage.etaBasis,
                waitingReason: isStale ? .disconnected : stage.waitingReason,
                stale: isStale,
                paused: target.waitingReason == .paused
            )
            lbl.text = "Stage [\(stage.phase)]: \(stageDone) / \(stageTot) · \(stageRate) · \(stageEta)"
            lbl.accessibilityIdentifier = "trove.jobs.target.stage.\(target.targetKey).\(stage.phase)"
            stagesStack.addArrangedSubview(lbl)
        }

        var extras: [String] = []
        if target.bytesRetried > 0 {
            extras.append("Retried: \(ProgressMeterFormatter.formatQuantity(target.bytesRetried, unit: target.unit))")
        }
        if let fail = target.failureLabel {
            extras.append("Failed: \(fail)")
        }
        if target.projected { extras.append("Projected") }
        if target.sealed { extras.append("Sealed") }
        if target.excluded { extras.append("Excluded") }
        if target.awaitingDurableReconcile { extras.append("Awaiting Durable Reconcile") }
        extraLabel.isHidden = extras.isEmpty
        extraLabel.text = extras.joined(separator: " · ")
    }
}

private final class JobsUtilityCell: UICollectionViewCell {
    private let label = UILabel()
    private let button = UIButton(type: .system)
    private var onTap: (() -> Void)?

    override init(frame: CGRect) {
        super.init(frame: frame)
        label.font = .systemFont(ofSize: 12)
        label.textColor = .secondaryLabel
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

    func configure(text: String, buttonTitle: String?, id: String, onTap: (() -> Void)?) {
        self.onTap = onTap
        accessibilityIdentifier = id
        label.text = text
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
