import UIKit

/// Pure-UIKit P4 "View This Batch" modal sheet (D06).
/// Displays authoritative whole-command `ViewThisBatchState` with SEPARATE distinct File count
/// and distinct Work count, full outcome breakdown (confirmed skips, failed, quarantined, etc.),
/// explicit handling of `Ready`, `Empty`, `SyncLag`, `ResultsExpired`, `MissingMapping`, and `Unowned`,
/// and NEVER guesses batch membership by import date.
@MainActor
final class BatchResultsViewController: UIViewController {
    let host: UiHostController
    let runCommandId: String
    /// Callback invoked when the user clicks "Open Imported Works" with the exact resolved `imported_work_ids`.
    var onOpenImportedWorks: (([String], String) -> Void)?
    /// Callback invoked with the complete D06 `BatchViewOpenContext` (`workIds`, `batchMemberIds`, `pendingSyncFileIds`).
    var onOpenBatchContext: ((BatchViewOpenContext) -> Void)?

    private(set) var currentBatch: ViewThisBatchState?
    private var managementToken: UUID?
    private var managementClearedToken: UUID?

    private let scrollView = UIScrollView()
    private let contentStack = UIStackView()

    let runHeaderLabel = UILabel()
    let statusBannerView = UIView()
    let statusBannerLabel = UILabel()
    let importedFilesCountLabel = UILabel()
    let importedWorksCountLabel = UILabel()
    let breakdownLabel = UILabel()

    let openImportedWorksButton = UIButton(type: .system)
    let recheckVisibilityButton = UIButton(type: .system)
    let loadNextPageButton = UIButton(type: .system)

    let worksListStack = UIStackView()
    let filesListStack = UIStackView()
    let diagnosticsStack = UIStackView()

    init(
        host: UiHostController,
        runCommandId: String,
        onOpenImportedWorks: (([String], String) -> Void)? = nil,
        onOpenBatchContext: ((BatchViewOpenContext) -> Void)? = nil
    ) {
        self.host = host
        self.runCommandId = runCommandId
        self.onOpenImportedWorks = onOpenImportedWorks
        self.onOpenBatchContext = onOpenBatchContext
        super.init(nibName: nil, bundle: nil)
        title = "View This Batch"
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
        view.accessibilityIdentifier = "trove.batch-results"

        navigationItem.leftBarButtonItem = UIBarButtonItem(
            title: "Close",
            style: .plain,
            target: self,
            action: #selector(handleClose)
        )

        buildHierarchy()

        managementToken = host.observeManagement { [weak self] mgmt in
            self?.applyBatch(mgmt.activity.viewThisBatch)
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            self?.applyBatch(nil)
            if self?.presentingViewController != nil || self?.navigationController?.presentingViewController != nil {
                self?.dismiss(animated: false)
            }
        }
    }

    // MARK: - Public Testable Triggers

    func triggerRecheckVisibility() async {
        _ = await host.dispatchActivity(.recheckBatchLocalVisibility)
    }

    func triggerLoadNextPage() async {
        _ = await host.dispatchActivity(.loadNextBatchResultsPage)
    }

    /// Unified eligibility predicate shared by BOTH `openImportedWorksButton.isEnabled` and `triggerOpenImportedWorks()` (3B-P1-18).
    func canOpenImportedWorks(for batch: ViewThisBatchState? = nil) -> Bool {
        let target = batch ?? currentBatch
        guard let target else { return false }
        return target.status == .ready && target.distinctWorkCount > 0 && !target.importedWorkIds.isEmpty
    }

    func triggerOpenImportedWorks() {
        guard let batch = currentBatch, canOpenImportedWorks(for: batch) else { return }
        let resolvedFromHost = host.currentViewThisBatchContext()
        let context: BatchViewOpenContext
        if let resolved = resolvedFromHost,
           resolved.runCommandId == batch.runCommandId,
           !resolved.workIds.isEmpty
        {
            context = resolved
        } else {
            context = batch.openContext
        }
        onOpenBatchContext?(context)
        onOpenImportedWorks?(context.workIds, context.runCommandId)
        if presentingViewController != nil || navigationController?.presentingViewController != nil {
            dismiss(animated: true)
        }
    }

    // MARK: - Snapshot Rendering

    private func applyBatch(_ batch: ViewThisBatchState?) {
        currentBatch = batch
        guard let batch else {
            runHeaderLabel.text = "Run \(runCommandId) — Loading batch results…"
            statusBannerView.isHidden = false
            statusBannerLabel.text = "Waiting for authoritative JobResults receipt…"
            importedFilesCountLabel.text = "0"
            importedWorksCountLabel.text = "0"
            breakdownLabel.text = ""
            openImportedWorksButton.isEnabled = false
            recheckVisibilityButton.isHidden = true
            loadNextPageButton.isHidden = true
            return
        }

        runHeaderLabel.text = "Run \(batch.runCommandId) · Coverage: \(batch.coverage.rawValue)\(batch.hasAuthoritativeSummary ? " · Authoritative Summary" : "")"

        // Strictly separate distinct File count and distinct Work count (D06)!
        importedFilesCountLabel.text = "\(batch.distinctFileCount)"
        importedWorksCountLabel.text = "\(batch.distinctWorkCount)"

        breakdownLabel.text = """
        Processed: \(batch.processedCount) · Total targets: \(batch.totalTargets)
        Added: \(batch.addedProjectedFiles) · Updated: \(batch.updatedProjectedFiles) · Unchanged: \(batch.unchangedCount)
        Confirmed skips: \(batch.confirmedSkipCount) · Skipped: \(batch.skippedCount) · Failed: \(batch.failedCount) · Quarantined: \(batch.quarantinedCount) · Directories: \(batch.directoryCount)
        """

        // Status banner & action gating (3B-P0-5 & 3B-P1-18: identical eligibility predicate for button state and activation!)
        let openEligible = canOpenImportedWorks(for: batch)
        openImportedWorksButton.isEnabled = openEligible

        statusBannerView.isHidden = false
        switch batch.status {
        case .loading:
            applyBanner(color: .systemBlue, text: "Loading batch results…")
            recheckVisibilityButton.isHidden = true
        case .ready:
            applyBanner(
                color: .systemGreen,
                text: "Ready: \(batch.distinctFileCount) imported file(s) across \(batch.distinctWorkCount) distinct work(s)."
            )
            recheckVisibilityButton.isHidden = true
        case .empty:
            applyBanner(
                color: .secondaryLabel,
                text: "No projected files were imported in this batch (processed \(batch.processedCount), confirmed skips \(batch.confirmedSkipCount), failed \(batch.failedCount))."
            )
            recheckVisibilityButton.isHidden = true
        case .syncLag:
            applyBanner(
                color: .systemOrange,
                text: "Sync lag: \(batch.syncLagFileIds.count) imported file(s) have not yet synced to this local library replica. Click Recheck Visibility after sync catches up."
            )
            recheckVisibilityButton.isHidden = false
        case .resultsExpired:
            applyBanner(
                color: .systemRed,
                text: "Batch results expired (\(batch.coverage.rawValue)). Exact batch membership is unavailable — Trove never guesses batch membership by import date."
            )
            recheckVisibilityButton.isHidden = true
        case .missingMapping:
            applyBanner(
                color: .systemOrange,
                text: "Missing durable mapping for \(batch.missingMappingTargets.count) projected target(s)."
            )
            recheckVisibilityButton.isHidden = false
        case .unowned:
            applyBanner(
                color: .systemOrange,
                text: "Unowned files: \(batch.unownedFileIds.count) projected file(s) are visible locally but not yet linked to a Work."
            )
            recheckVisibilityButton.isHidden = false
        }

        loadNextPageButton.isHidden = !batch.hasMore

        renderIdList(batch.importedWorkIds, into: worksListStack, emptyText: "No imported Works resolved.", prefix: "Work")
        renderIdList(batch.importedFileIds, into: filesListStack, emptyText: "No imported Files resolved.", prefix: "File")

        diagnosticsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        var diagLines: [String] = []
        if !batch.syncLagFileIds.isEmpty {
            diagLines.append("Sync lag file IDs (\(batch.syncLagFileIds.count)): \(batch.syncLagFileIds.joined(separator: ", "))")
        }
        if !batch.unownedFileIds.isEmpty {
            diagLines.append("Unowned file IDs (\(batch.unownedFileIds.count)): \(batch.unownedFileIds.joined(separator: ", "))")
        }
        if !batch.missingMappingTargets.isEmpty {
            diagLines.append("Missing mapping targets (\(batch.missingMappingTargets.count)): \(batch.missingMappingTargets.joined(separator: ", "))")
        }
        if diagLines.isEmpty {
            let clean = UILabel()
            clean.font = .systemFont(ofSize: 12)
            clean.textColor = .secondaryLabel
            clean.text = "No sync lag, unowned files, or missing mappings."
            diagnosticsStack.addArrangedSubview(clean)
        } else {
            for line in diagLines {
                let label = UILabel()
                label.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
                label.textColor = .systemOrange
                label.numberOfLines = 0
                label.text = line
                diagnosticsStack.addArrangedSubview(label)
            }
        }
    }

    private func applyBanner(color: UIColor, text: String) {
        statusBannerView.backgroundColor = color.withAlphaComponent(0.14)
        statusBannerLabel.textColor = color
        statusBannerLabel.text = text
    }

    private func renderIdList(_ ids: [String], into stack: UIStackView, emptyText: String, prefix: String) {
        stack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        if ids.isEmpty {
            let empty = UILabel()
            empty.font = .systemFont(ofSize: 12)
            empty.textColor = .secondaryLabel
            empty.text = emptyText
            stack.addArrangedSubview(empty)
            return
        }
        for id in ids {
            let label = UILabel()
            label.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
            label.text = "• \(prefix): \(id)"
            label.numberOfLines = 0
            stack.addArrangedSubview(label)
        }
    }

    // MARK: - View Construction

    private func buildHierarchy() {
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        contentStack.axis = .vertical
        contentStack.spacing = 12
        contentStack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scrollView)
        scrollView.addSubview(contentStack)

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor),

            contentStack.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor, constant: 16),
            contentStack.leadingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.leadingAnchor, constant: 16),
            contentStack.trailingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.trailingAnchor, constant: -16),
            contentStack.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor, constant: -20),
        ])

        runHeaderLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        runHeaderLabel.numberOfLines = 0
        runHeaderLabel.accessibilityIdentifier = "trove.batch.header"
        contentStack.addArrangedSubview(runHeaderLabel)

        statusBannerView.layer.cornerRadius = 8
        statusBannerView.accessibilityIdentifier = "trove.batch.status-banner"
        statusBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
        statusBannerLabel.numberOfLines = 0
        statusBannerLabel.translatesAutoresizingMaskIntoConstraints = false
        statusBannerView.addSubview(statusBannerLabel)
        NSLayoutConstraint.activate([
            statusBannerLabel.topAnchor.constraint(equalTo: statusBannerView.topAnchor, constant: 10),
            statusBannerLabel.leadingAnchor.constraint(equalTo: statusBannerView.leadingAnchor, constant: 10),
            statusBannerLabel.trailingAnchor.constraint(equalTo: statusBannerView.trailingAnchor, constant: -10),
            statusBannerLabel.bottomAnchor.constraint(equalTo: statusBannerView.bottomAnchor, constant: -10),
        ])
        contentStack.addArrangedSubview(statusBannerView)

        // Distinct Files vs Distinct Works side-by-side cards
        let filesCard = makeCounterCard(
            title: "Distinct Imported Files",
            valueLabel: importedFilesCountLabel,
            id: "trove.batch.imported-files-count"
        )
        let worksCard = makeCounterCard(
            title: "Distinct Imported Works",
            valueLabel: importedWorksCountLabel,
            id: "trove.batch.imported-works-count"
        )
        let countersRow = UIStackView(arrangedSubviews: [filesCard, worksCard])
        countersRow.axis = .horizontal
        countersRow.spacing = 10
        countersRow.distribution = .fillEqually
        contentStack.addArrangedSubview(countersRow)

        breakdownLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .regular)
        breakdownLabel.textColor = .secondaryLabel
        breakdownLabel.numberOfLines = 0
        breakdownLabel.accessibilityIdentifier = "trove.batch.breakdown"
        contentStack.addArrangedSubview(breakdownLabel)

        var openCfg = UIButton.Configuration.filled()
        openCfg.title = "Open Imported Works"
        openImportedWorksButton.configuration = openCfg
        openImportedWorksButton.accessibilityIdentifier = "trove.batch.open-works"
        openImportedWorksButton.addTarget(self, action: #selector(handleOpenWorks), for: .touchUpInside)

        var recheckCfg = UIButton.Configuration.tinted()
        recheckCfg.title = "Recheck Visibility"
        recheckVisibilityButton.configuration = recheckCfg
        recheckVisibilityButton.accessibilityIdentifier = "trove.batch.recheck-visibility"
        recheckVisibilityButton.addTarget(self, action: #selector(handleRecheck), for: .touchUpInside)

        var nextCfg = UIButton.Configuration.bordered()
        nextCfg.title = "Load Next Page"
        loadNextPageButton.configuration = nextCfg
        loadNextPageButton.accessibilityIdentifier = "trove.batch.load-next-page"
        loadNextPageButton.addTarget(self, action: #selector(handleLoadNext), for: .touchUpInside)

        let actionsRow = UIStackView(arrangedSubviews: [openImportedWorksButton, recheckVisibilityButton, loadNextPageButton])
        actionsRow.axis = .horizontal
        actionsRow.spacing = 8
        contentStack.addArrangedSubview(actionsRow)

        worksListStack.axis = .vertical
        worksListStack.spacing = 4
        filesListStack.axis = .vertical
        filesListStack.spacing = 4
        diagnosticsStack.axis = .vertical
        diagnosticsStack.spacing = 4

        contentStack.addArrangedSubview(makeSectionCard(title: "Imported Work IDs", content: worksListStack))
        contentStack.addArrangedSubview(makeSectionCard(title: "Imported File IDs", content: filesListStack))
        contentStack.addArrangedSubview(makeSectionCard(title: "Visibility & Mapping Diagnostics", content: diagnosticsStack))
    }

    private func makeCounterCard(title: String, valueLabel: UILabel, id: String) -> UIView {
        let card = UIView()
        card.backgroundColor = .secondarySystemBackground
        card.layer.cornerRadius = 10
        let titleLbl = UILabel()
        titleLbl.font = .systemFont(ofSize: 11, weight: .semibold)
        titleLbl.textColor = .secondaryLabel
        titleLbl.text = title
        valueLabel.font = .monospacedDigitSystemFont(ofSize: 26, weight: .bold)
        valueLabel.text = "0"
        valueLabel.accessibilityIdentifier = id
        let stack = UIStackView(arrangedSubviews: [titleLbl, valueLabel])
        stack.axis = .vertical
        stack.spacing = 4
        stack.translatesAutoresizingMaskIntoConstraints = false
        card.addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: card.topAnchor, constant: 12),
            stack.leadingAnchor.constraint(equalTo: card.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: card.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: card.bottomAnchor, constant: -12),
        ])
        return card
    }

    private func makeSectionCard(title: String, content: UIView) -> UIView {
        let card = UIView()
        card.backgroundColor = .secondarySystemBackground
        card.layer.cornerRadius = 10
        let lbl = UILabel()
        lbl.font = .systemFont(ofSize: 12, weight: .semibold)
        lbl.text = title
        let stack = UIStackView(arrangedSubviews: [lbl, content])
        stack.axis = .vertical
        stack.spacing = 6
        stack.translatesAutoresizingMaskIntoConstraints = false
        card.addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: card.topAnchor, constant: 10),
            stack.leadingAnchor.constraint(equalTo: card.leadingAnchor, constant: 12),
            stack.trailingAnchor.constraint(equalTo: card.trailingAnchor, constant: -12),
            stack.bottomAnchor.constraint(equalTo: card.bottomAnchor, constant: -10),
        ])
        return card
    }

    @objc private func handleOpenWorks() { triggerOpenImportedWorks() }
    @objc private func handleRecheck() { Task { @MainActor in await triggerRecheckVisibility() } }
    @objc private func handleLoadNext() { Task { @MainActor in await triggerLoadNextPage() } }

    @objc private func handleClose() {
        Task { @MainActor in
            _ = await host.dispatchActivity(.closeViewThisBatch)
            if presentingViewController != nil || navigationController?.presentingViewController != nil {
                dismiss(animated: true)
            }
        }
    }
}
