import UIKit

/// Pure-UIKit P4 Routes Management controller (C04).
/// Enforces write-only route subscription URL inputs (cleared immediately on submit, never retained or echoed),
/// displays masked labels, pending-refresh vs last active route state, node enable/disable toggles, pools,
/// provider route overrides with authoritative precedence (`ProviderOverride -> SubscriptionConfig -> Unconfigured`),
/// and frozen active routes for in-flight runs.
@MainActor
final class RoutesViewController: UIViewController {
    let host: UiHostController

    private(set) var currentSnapshot: RouteOpsSnapshot?
    private(set) var currentSubscriptions: SubscriptionOpsSnapshot?
    private(set) var feedFetchRouteChoices: [(label: String, value: RouteChoiceValue)] = []
    private(set) var selectedFeedFetchRoute: RouteChoiceValue?
    private(set) var perFeedFetchRoute: [String: RouteChoiceValue] = [:]

    private var managementToken: UUID?
    private var managementClearedToken: UUID?
    private var didInitialLoad = false

    private let scrollView = UIScrollView()
    private let contentStack = UIStackView()

    private let titleLabel = UILabel()
    let nodeStatusLabel = UILabel()
    let refreshCatalogButton = UIButton(type: .system)
    let errorBannerView = UIView()
    let errorBannerLabel = UILabel()

    // Write-only feed subscription inputs (URL is NEVER stored in properties or displayed in UI!)
    let feedIdField = UITextField()
    let feedUrlField = UITextField()
    let feedFirstPortField = UITextField()
    let feedFetchRouteHintLabel = UILabel()
    let feedFetchRouteControl = UISegmentedControl()
    let subscribeFeedButton = UIButton(type: .system)

    let feedsListStack = UIStackView()
    let nodesListStack = UIStackView()
    let poolsListStack = UIStackView()
    let precedenceNoteLabel = UILabel()
    let overridesListStack = UIStackView()
    let frozenRunsListStack = UIStackView()

    init(host: UiHostController) {
        self.host = host
        super.init(nibName: nil, bundle: nil)
        title = "Routes"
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
        view.accessibilityIdentifier = "trove.management.routes"

        buildHierarchy()

        managementToken = host.observeManagement { [weak self] mgmt in
            self?.applyManagementSnapshot(mgmt)
        }
        managementClearedToken = host.observeManagementCleared { [weak self] in
            self?.handleManagementCleared()
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        // 3B-P1-8 & C04: Bootstrap management session and independently hydrate BOTH routes AND provider groups
        // regardless of whether Routes or Subscriptions opened first on cold start!
        _ = try? host.ensureManagementSession()
        if !didInitialLoad, host.managementDriver != nil {
            didInitialLoad = true
            Task { @MainActor in
                await hydrateRoutesAndProviders()
            }
        }
    }

    /// Independently hydrates BOTH route catalog (feeds/nodes/pools/overrides) and subscription provider groups (C04).
    func hydrateRoutesAndProviders() async {
        _ = try? host.ensureManagementSession()
        _ = await host.dispatchRoute(.loadRoutes)
        _ = await host.dispatchSubscription(.loadProviderGroups)
    }

    // MARK: - Public Testable Actions

    /// Explicitly selects a valid fetch route (`Direct` when enabled or an enabled route node) for subscribe/refresh (3B-P0-2).
    func selectFeedFetchRoute(_ route: RouteChoiceValue) {
        guard let idx = feedFetchRouteChoices.firstIndex(where: { $0.value == route }) else {
            return
        }
        feedFetchRouteControl.selectedSegmentIndex = idx
        selectedFeedFetchRoute = route
        updateSubscribeButtonState()
    }

    /// Submits a write-only route subscription URL, IMMEDIATELY clearing the input field
    /// and never retaining the raw URL anywhere in controller state or rendered labels.
    /// Requires an explicit valid fetch route (`Direct` when enabled or an enabled route node) — NEVER `.local` or implicit `.direct` (3B-P0-2).
    func submitSubscribeRouteFeed() async {
        let subId = (feedIdField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let rawUrl = (feedUrlField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        let firstPort = UInt32(feedFirstPortField.text ?? "") ?? 10800

        // Clear write-only URL field IMMEDIATELY before any validation or await!
        feedUrlField.text = ""
        guard !subId.isEmpty, !rawUrl.isEmpty else { return }

        guard let fetchRoute = resolvedExplicitFeedFetchRoute() else {
            errorBannerView.isHidden = false
            errorBannerLabel.text = "Select an explicit fetch route (Direct when enabled, or an enabled Route Node) before subscribing."
            return
        }

        perFeedFetchRoute[subId] = fetchRoute
        _ = await host.dispatchRoute(.subscribeRouteFeed(
            subscriptionId: subId,
            url: rawUrl,
            firstPort: firstPort,
            fetchRoute: fetchRoute
        ))
    }

    /// Refreshes a route feed strictly using an explicitly selected or remembered valid fetch route (NEVER hardcoded `.direct`!) (3B-P0-2).
    func refreshRouteFeed(subscriptionId: String, fetchRoute: RouteChoiceValue? = nil) async {
        let candidate = fetchRoute ?? perFeedFetchRoute[subscriptionId] ?? resolvedExplicitFeedFetchRoute()
        guard let chosen = candidate,
              feedFetchRouteChoices.contains(where: { $0.value == chosen })
        else {
            errorBannerView.isHidden = false
            errorBannerLabel.text = "Select an explicit enabled fetch route before refreshing feed `\(subscriptionId)`."
            return
        }
        perFeedFetchRoute[subscriptionId] = chosen
        _ = await host.dispatchRoute(.refreshRouteFeed(
            subscriptionId: subscriptionId,
            fetchRoute: chosen
        ))
    }

    func setProviderOverride(providerId: String, route: RouteChoiceValue) async {
        // 3B-P1-13: Dispatch explicit `clearProviderOverride` when resetting to `.inherit`.
        if route == .inherit {
            _ = await host.dispatchRoute(.clearProviderOverride(providerId: providerId))
        } else {
            _ = await host.dispatchRoute(.setProviderOverride(providerId: providerId, route: route))
        }
    }

    /// Immediately clears all cached route state on auth revocation or session replacement (3B-P0-4).
    private func handleManagementCleared() {
        currentSnapshot = nil
        currentSubscriptions = nil
        feedFetchRouteChoices.removeAll()
        selectedFeedFetchRoute = nil
        perFeedFetchRoute.removeAll()
        didInitialLoad = false
        feedUrlField.text = ""
        feedFetchRouteControl.removeAllSegments()
        updateSubscribeButtonState()
        errorBannerView.isHidden = true
        nodeStatusLabel.text = "Management session disconnected."
        feedsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        nodesListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        poolsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        overridesListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        frozenRunsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
    }

    // MARK: - Snapshot Rendering

    private func applyManagementSnapshot(_ mgmt: ManagementSnapshot) {
        currentSubscriptions = mgmt.subscriptions
        let routes = mgmt.routes
        currentSnapshot = routes

        let cat = routes.catalog
        var meta = [
            "Node: \(routes.nodeId)",
            "Gen: \(cat.generation)",
            "Direct: \(cat.directEnabled ? "Allowed" : "Disabled")",
            "Active leases: \(cat.activeLeases)",
        ]
        if cat.candidatePending {
            meta.append("Candidate refresh pending")
        }
        if cat.closed {
            meta.append("Route runtime closed")
        }
        if let fail = cat.failure {
            meta.append("Failure: \(fail)")
        }
        nodeStatusLabel.text = meta.joined(separator: " · ")

        if let err = routes.lastError {
            errorBannerView.isHidden = false
            errorBannerLabel.text = "[\(err.code.rawValue)] \(err.message)"
        } else {
            errorBannerView.isHidden = true
        }

        rebuildFeedFetchRouteChoices(catalog: routes.catalog)
        renderFeeds(routes)
        renderNodes(routes)
        renderPools(routes)
        renderProviderOverrides(routes: routes, subscriptions: mgmt.subscriptions)
        renderFrozenRunRoutes(routes)
    }

    /// Rebuilds explicit feed fetch route choices: ONLY `Direct` (when `directEnabled`) + enabled route nodes (NEVER `.local`!) (3B-P0-2).
    private func rebuildFeedFetchRouteChoices(catalog: RouteCatalogSnapshot) {
        var choices: [(label: String, value: RouteChoiceValue)] = []
        if catalog.directEnabled {
            choices.append(("Direct", .direct))
        }
        for node in catalog.nodes where node.enabled {
            choices.append(("Node: \(node.name)", .node(nodeId: node.id)))
        }
        feedFetchRouteChoices = choices

        // Purge any remembered per-feed route that is no longer enabled.
        let validSet = Set(choices.map(\.value))
        perFeedFetchRoute = perFeedFetchRoute.filter { validSet.contains($0.value) }
        if let selected = selectedFeedFetchRoute, !validSet.contains(selected) {
            selectedFeedFetchRoute = nil
        }

        feedFetchRouteControl.removeAllSegments()
        for (idx, item) in choices.enumerated() {
            feedFetchRouteControl.insertSegment(withTitle: item.label, at: idx, animated: false)
        }
        if let selected = selectedFeedFetchRoute,
           let idx = choices.firstIndex(where: { $0.value == selected })
        {
            feedFetchRouteControl.selectedSegmentIndex = idx
        } else {
            feedFetchRouteControl.selectedSegmentIndex = UISegmentedControl.noSegment
        }
        if choices.isEmpty {
            feedFetchRouteHintLabel.text = "Fetch Route: No enabled fetch route available (enable Direct or a Route Node)."
            feedFetchRouteHintLabel.textColor = .systemOrange
        } else if let selected = selectedFeedFetchRoute {
            feedFetchRouteHintLabel.text = "Selected Fetch Route: \(selected.displayLabel)"
            feedFetchRouteHintLabel.textColor = .secondaryLabel
        } else {
            feedFetchRouteHintLabel.text = "Fetch Route (required): Choose Direct or an enabled Route Node."
            feedFetchRouteHintLabel.textColor = .systemOrange
        }
        updateSubscribeButtonState()
    }

    private func resolvedExplicitFeedFetchRoute() -> RouteChoiceValue? {
        if let selected = selectedFeedFetchRoute,
           feedFetchRouteChoices.contains(where: { $0.value == selected })
        {
            return selected
        }
        let idx = feedFetchRouteControl.selectedSegmentIndex
        if feedFetchRouteChoices.indices.contains(idx) {
            let value = feedFetchRouteChoices[idx].value
            selectedFeedFetchRoute = value
            return value
        }
        return nil
    }

    private func updateSubscribeButtonState() {
        subscribeFeedButton.isEnabled = (resolvedExplicitFeedFetchRoute() != nil)
    }

    private func renderFeeds(_ routes: RouteOpsSnapshot) {
        feedsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        if routes.catalog.subscriptions.isEmpty {
            feedsListStack.addArrangedSubview(makeEmptyLabel("No route subscription feeds configured on this node."))
            return
        }
        let availableChoices = feedFetchRouteChoices
        for sub in routes.catalog.subscriptions {
            let isPending = sub.refreshPending || routes.refreshingSubscriptions.contains(sub.subscriptionId)

            let title = UILabel()
            title.font = .monospacedSystemFont(ofSize: 12, weight: .semibold)
            // Render ONLY Rust's masked label — NEVER raw URLs!
            title.text = sub.maskedLabel
            title.numberOfLines = 0
            title.accessibilityIdentifier = "trove.routes.feed.label.\(sub.subscriptionId)"

            let detail = UILabel()
            detail.font = .systemFont(ofSize: 11)
            detail.numberOfLines = 0
            var parts = ["\(sub.nodeCount) node(s)"]
            if let remembered = perFeedFetchRoute[sub.subscriptionId] {
                parts.append("Fetch route: \(remembered.displayLabel)")
            }
            if isPending {
                parts.append("Refresh pending (keeping last active route config)")
            }
            if let err = sub.lastError {
                parts.append("Error: \(err)")
            }
            detail.text = parts.joined(separator: " · ")
            detail.textColor = sub.lastError != nil ? .systemRed : (isPending ? .systemOrange : .secondaryLabel)
            detail.accessibilityIdentifier = "trove.routes.feed.status.\(sub.subscriptionId)"

            let refreshBtn = UIButton(type: .system)
            var cfg = UIButton.Configuration.tinted()
            let rememberedRoute = perFeedFetchRoute[sub.subscriptionId] ?? resolvedExplicitFeedFetchRoute()
            if isPending {
                cfg.title = "Refreshing…"
            } else if let rememberedRoute {
                cfg.title = "Refresh (\(rememberedRoute.displayLabel))"
            } else {
                cfg.title = "Refresh via…"
            }
            refreshBtn.configuration = cfg
            refreshBtn.isEnabled = !isPending && !availableChoices.isEmpty
            refreshBtn.accessibilityIdentifier = "trove.routes.feed.refresh.\(sub.subscriptionId)"
            if !availableChoices.isEmpty {
                let menuActions = availableChoices.map { option in
                    UIAction(
                        title: option.label,
                        state: option.value == rememberedRoute ? .on : .off
                    ) { [weak self] _ in
                        Task { @MainActor in
                            await self?.refreshRouteFeed(subscriptionId: sub.subscriptionId, fetchRoute: option.value)
                        }
                    }
                }
                if let rememberedRoute {
                    // Preserves the user's explicit selected route on primary tap; menu available on long press!
                    refreshBtn.showsMenuAsPrimaryAction = false
                    refreshBtn.menu = UIMenu(title: "Choose Refresh Route", children: menuActions)
                    refreshBtn.addAction(UIAction { [weak self] _ in
                        Task { @MainActor in
                            await self?.refreshRouteFeed(subscriptionId: sub.subscriptionId, fetchRoute: rememberedRoute)
                        }
                    }, for: .touchUpInside)
                } else {
                    // No route chosen yet -> force explicit choice from Direct (if enabled) / enabled nodes!
                    refreshBtn.showsMenuAsPrimaryAction = true
                    refreshBtn.menu = UIMenu(title: "Select Explicit Fetch Route", children: menuActions)
                }
            }

            let textStack = UIStackView(arrangedSubviews: [title, detail])
            textStack.axis = .vertical
            textStack.spacing = 2

            let row = UIStackView(arrangedSubviews: [textStack, refreshBtn])
            row.axis = .horizontal
            row.spacing = 8
            row.alignment = .center
            feedsListStack.addArrangedSubview(row)
        }
    }

    private func renderNodes(_ routes: RouteOpsSnapshot) {
        nodesListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        if routes.catalog.nodes.isEmpty {
            nodesListStack.addArrangedSubview(makeEmptyLabel("No route nodes loaded."))
            return
        }
        for node in routes.catalog.nodes {
            let label = UILabel()
            label.font = .systemFont(ofSize: 13, weight: .medium)
            label.text = "\(node.name) (\(node.id)) · feed: \(node.subscriptionId)"
            label.accessibilityIdentifier = "trove.routes.node.label.\(node.id)"

            let toggle = UISwitch()
            toggle.isOn = node.enabled
            toggle.accessibilityIdentifier = "trove.routes.node.toggle.\(node.id)"
            toggle.addAction(UIAction { [weak self, weak toggle] _ in
                guard let isOn = toggle?.isOn else { return }
                Task { @MainActor in
                    _ = await self?.host.dispatchRoute(.enableRouteNode(nodeId: node.id, enabled: isOn))
                }
            }, for: .valueChanged)

            let row = UIStackView(arrangedSubviews: [label, toggle])
            row.axis = .horizontal
            row.spacing = 8
            row.alignment = .center
            nodesListStack.addArrangedSubview(row)
        }
    }

    private func renderPools(_ routes: RouteOpsSnapshot) {
        poolsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        if routes.catalog.pools.isEmpty {
            poolsListStack.addArrangedSubview(makeEmptyLabel("No route pools configured."))
            return
        }
        for pool in routes.catalog.pools {
            let label = UILabel()
            label.font = .systemFont(ofSize: 12)
            label.numberOfLines = 0
            label.text = "Pool \(pool.id) — selected: \(pool.selectedNode.isEmpty ? "auto" : pool.selectedNode) · members: [\(pool.nodeIds.joined(separator: ", "))]"
            label.accessibilityIdentifier = "trove.routes.pool.\(pool.id)"
            poolsListStack.addArrangedSubview(label)
        }
    }

    private func renderProviderOverrides(routes: RouteOpsSnapshot, subscriptions: SubscriptionOpsSnapshot) {
        overridesListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        var providerIds = Set(routes.providerOverrides.keys)
        for group in subscriptions.groups {
            providerIds.insert(group.providerId)
        }
        let sortedProviders = providerIds.sorted()
        if sortedProviders.isEmpty {
            overridesListStack.addArrangedSubview(makeEmptyLabel("No providers available for route override."))
            return
        }

        let choices = availableRouteChoiceOptions(catalog: routes.catalog)

        for providerId in sortedProviders {
            let currentOverride = routes.providerOverrides[providerId] ?? .inherit
            let group = subscriptions.groups.first(where: { $0.providerId == providerId })
            let labelText = group?.label ?? providerId

            let title = UILabel()
            title.font = .systemFont(ofSize: 13, weight: .semibold)
            title.text = "\(labelText) (\(providerId))"

            let detail = UILabel()
            detail.font = .systemFont(ofSize: 11)
            detail.numberOfLines = 0
            let effectiveSummary: String
            if currentOverride != .inherit {
                effectiveSummary = "Effective precedence: Provider Override → \(currentOverride.displayLabel)"
            } else if let firstRow = group?.entries.first {
                effectiveSummary = "Effective precedence: \(firstRow.effectiveRoute.summaryText)"
            } else {
                effectiveSummary = "Effective precedence: Subscription Config → Unconfigured (never silent Direct)"
            }
            detail.text = effectiveSummary
            detail.textColor = (currentOverride == .inherit && group?.routeReady == false) ? .systemOrange : .secondaryLabel
            detail.accessibilityIdentifier = "trove.routes.override.status.\(providerId)"

            let pickerBtn = UIButton(type: .system)
            var cfg = UIButton.Configuration.tinted()
            cfg.title = currentOverride == .inherit ? "Inherit (No Override)" : currentOverride.displayLabel
            pickerBtn.configuration = cfg
            pickerBtn.showsMenuAsPrimaryAction = true
            pickerBtn.accessibilityIdentifier = "trove.routes.override.picker.\(providerId)"
            pickerBtn.menu = UIMenu(
                title: "Provider Route Override (\(labelText))",
                children: choices.map { option in
                    UIAction(title: option.label, state: option.value == currentOverride ? .on : .off) { [weak self] _ in
                        Task { @MainActor in
                            await self?.setProviderOverride(providerId: providerId, route: option.value)
                        }
                    }
                }
            )

            let textStack = UIStackView(arrangedSubviews: [title, detail])
            textStack.axis = .vertical
            textStack.spacing = 2

            let row = UIStackView(arrangedSubviews: [textStack, pickerBtn])
            row.axis = .horizontal
            row.spacing = 8
            row.alignment = .center
            overridesListStack.addArrangedSubview(row)
        }
    }

    private func renderFrozenRunRoutes(_ routes: RouteOpsSnapshot) {
        frozenRunsListStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        // 3B-P1-13: Render Rust-populated `frozenActiveRoutes` authoritatively.
        let frozen = !routes.frozenActiveRoutes.isEmpty ? routes.frozenActiveRoutes : routes.frozenRunRoutes
        if frozen.isEmpty {
            frozenRunsListStack.addArrangedSubview(makeEmptyLabel("No active runs with frozen route snapshots."))
            return
        }
        for runId in frozen.keys.sorted() {
            guard let choice = frozen[runId] else { continue }
            let label = UILabel()
            label.font = .monospacedSystemFont(ofSize: 12, weight: .medium)
            label.numberOfLines = 0
            label.text = "Run \(runId): frozen active route = \(choice.displayLabel) (unaffected by later route edits)"
            label.accessibilityIdentifier = "trove.routes.frozen.\(runId)"
            frozenRunsListStack.addArrangedSubview(label)
        }
    }

    private func availableRouteChoiceOptions(catalog: RouteCatalogSnapshot) -> [(label: String, value: RouteChoiceValue)] {
        var list: [(String, RouteChoiceValue)] = [
            ("Inherit (Clear Override)", .inherit),
        ]
        if catalog.directEnabled {
            list.append(("Direct", .direct))
        }
        for node in catalog.nodes where node.enabled {
            list.append(("Node: \(node.name) (\(node.id))", .node(nodeId: node.id)))
        }
        for pool in catalog.pools {
            list.append(("Pool: \(pool.id)", .pool(poolId: pool.id)))
        }
        return list
    }

    // MARK: - View Hierarchy

    private func buildHierarchy() {
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        contentStack.axis = .vertical
        contentStack.spacing = 14
        contentStack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scrollView)
        scrollView.addSubview(contentStack)

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            contentStack.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor, constant: 16),
            contentStack.leadingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.leadingAnchor, constant: 16),
            contentStack.trailingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.trailingAnchor, constant: -16),
            contentStack.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor, constant: -24),
        ])

        titleLabel.text = "Routes"
        titleLabel.font = .systemFont(ofSize: 18, weight: .semibold)
        nodeStatusLabel.font = .systemFont(ofSize: 12)
        nodeStatusLabel.textColor = .secondaryLabel
        nodeStatusLabel.numberOfLines = 0
        nodeStatusLabel.accessibilityIdentifier = "trove.routes.node-status"

        var refreshCfg = UIButton.Configuration.tinted()
        refreshCfg.title = "Reload Catalog"
        refreshCatalogButton.configuration = refreshCfg
        refreshCatalogButton.accessibilityIdentifier = "trove.routes.reload"
        refreshCatalogButton.addTarget(self, action: #selector(handleReloadCatalog), for: .touchUpInside)

        let headerLeft = UIStackView(arrangedSubviews: [titleLabel, nodeStatusLabel])
        headerLeft.axis = .vertical
        headerLeft.spacing = 2
        let headerRow = UIStackView(arrangedSubviews: [headerLeft, refreshCatalogButton])
        headerRow.axis = .horizontal
        headerRow.alignment = .center
        contentStack.addArrangedSubview(headerRow)

        errorBannerView.backgroundColor = UIColor.systemRed.withAlphaComponent(0.12)
        errorBannerView.layer.cornerRadius = 8
        errorBannerView.isHidden = true
        errorBannerView.accessibilityIdentifier = "trove.routes.error-banner"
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
        contentStack.addArrangedSubview(errorBannerView)

        // Write-Only Subscribe Feed Card
        feedIdField.borderStyle = .roundedRect
        feedIdField.placeholder = "Feed Subscription ID (e.g. feed-main)"
        feedIdField.accessibilityIdentifier = "trove.routes.subscribe.id-field"

        feedUrlField.borderStyle = .roundedRect
        feedUrlField.placeholder = "Write-only subscription URL (cleared on submit, never echoed)"
        feedUrlField.isSecureTextEntry = true
        feedUrlField.accessibilityIdentifier = "trove.routes.subscribe.url-field"

        feedFirstPortField.borderStyle = .roundedRect
        feedFirstPortField.placeholder = "First Port (e.g. 10800)"
        feedFirstPortField.text = "10800"

        feedFetchRouteHintLabel.font = .systemFont(ofSize: 11, weight: .medium)
        feedFetchRouteHintLabel.textColor = .systemOrange
        feedFetchRouteHintLabel.numberOfLines = 0
        feedFetchRouteHintLabel.text = "Fetch Route (required): Choose Direct or an enabled Route Node."
        feedFetchRouteHintLabel.accessibilityIdentifier = "trove.routes.subscribe.route-hint"

        feedFetchRouteControl.accessibilityIdentifier = "trove.routes.subscribe.fetch-route"
        feedFetchRouteControl.addTarget(self, action: #selector(handleFetchRouteSelected), for: .valueChanged)

        var subCfg = UIButton.Configuration.filled()
        subCfg.title = "Subscribe Feed (Write-Only URL)"
        subscribeFeedButton.configuration = subCfg
        subscribeFeedButton.isEnabled = false
        subscribeFeedButton.accessibilityIdentifier = "trove.routes.subscribe.submit"
        subscribeFeedButton.addTarget(self, action: #selector(handleSubscribeFeed), for: .touchUpInside)

        contentStack.addArrangedSubview(makeCard(title: "Subscribe Route Feed (Write-Only)", views: [
            feedIdField,
            feedUrlField,
            feedFirstPortField,
            feedFetchRouteHintLabel,
            feedFetchRouteControl,
            subscribeFeedButton,
        ]))

        feedsListStack.axis = .vertical
        feedsListStack.spacing = 8
        contentStack.addArrangedSubview(makeCard(title: "Route Subscription Feeds (Masked)", views: [feedsListStack]))

        nodesListStack.axis = .vertical
        nodesListStack.spacing = 8
        contentStack.addArrangedSubview(makeCard(title: "Route Nodes", views: [nodesListStack]))

        poolsListStack.axis = .vertical
        poolsListStack.spacing = 6
        contentStack.addArrangedSubview(makeCard(title: "Route Pools", views: [poolsListStack]))

        precedenceNoteLabel.font = .systemFont(ofSize: 11, weight: .medium)
        precedenceNoteLabel.textColor = .secondaryLabel
        precedenceNoteLabel.numberOfLines = 0
        precedenceNoteLabel.text = "Effective route precedence: Provider Override → Subscription Config → Unconfigured (never silent Direct)."
        precedenceNoteLabel.accessibilityIdentifier = "trove.routes.precedence-note"

        overridesListStack.axis = .vertical
        overridesListStack.spacing = 8
        contentStack.addArrangedSubview(makeCard(title: "Provider Route Overrides", views: [
            precedenceNoteLabel,
            overridesListStack,
        ]))

        frozenRunsListStack.axis = .vertical
        frozenRunsListStack.spacing = 6
        contentStack.addArrangedSubview(makeCard(title: "Frozen Active Run Routes", views: [frozenRunsListStack]))
    }

    private func makeCard(title: String, views: [UIView]) -> UIView {
        let card = UIView()
        card.backgroundColor = .secondarySystemBackground
        card.layer.cornerRadius = 10
        let label = UILabel()
        label.font = .systemFont(ofSize: 13, weight: .semibold)
        label.text = title
        let stack = UIStackView(arrangedSubviews: [label] + views)
        stack.axis = .vertical
        stack.spacing = 8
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

    private func makeEmptyLabel(_ text: String) -> UILabel {
        let label = UILabel()
        label.font = .systemFont(ofSize: 12)
        label.textColor = .secondaryLabel
        label.numberOfLines = 0
        label.text = text
        return label
    }

    @objc private func handleFetchRouteSelected() {
        let idx = feedFetchRouteControl.selectedSegmentIndex
        if feedFetchRouteChoices.indices.contains(idx) {
            selectedFeedFetchRoute = feedFetchRouteChoices[idx].value
            feedFetchRouteHintLabel.text = "Selected Fetch Route: \(feedFetchRouteChoices[idx].label)"
            feedFetchRouteHintLabel.textColor = .secondaryLabel
        } else {
            selectedFeedFetchRoute = nil
        }
        updateSubscribeButtonState()
    }

    @objc private func handleReloadCatalog() {
        Task { @MainActor in
            await hydrateRoutesAndProviders()
        }
    }

    @objc private func handleSubscribeFeed() {
        Task { @MainActor in
            await submitSubscribeRouteFeed()
        }
    }
}
