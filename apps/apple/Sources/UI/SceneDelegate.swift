import TroveFfiApple
import UIKit

/// Pure UIKit Window Scene Delegate managing launch configuration, workspace mounting,
/// background finite-task media pause/drain, foreground paused restore, and cooperative quit drain.
@MainActor
final class TroveSceneDelegate: UIResponder, UIWindowSceneDelegate {
    var window: UIWindow?

    private(set) var hostController: UiHostController?
    private(set) var workspaceRootController: WorkspaceRootViewController?
    private(set) var standaloneMediaModel: MediaModel?

    private var backgroundTaskId: UIBackgroundTaskIdentifier = .invalid
    private var launchTask: Task<Void, Never>?
    private var closeAllTask: Task<UiCloseReport, Never>?

    /// Injectable factory for deterministic XCTest verification of default launch without process arguments.
    var hostFactory: (@MainActor (TroveLaunchConfiguration) async throws -> UiHostController)?

    func scene(
        _ scene: UIScene,
        willConnectTo session: UISceneSession,
        options connectionOptions: UIScene.ConnectionOptions
    ) {
        guard let windowScene = scene as? UIWindowScene else { return }
        let window = UIWindow(windowScene: windowScene)
        self.window = window

        let config = TroveLaunchConfiguration.fromProcessArguments()
        startLaunch(configuration: config)
    }

    /// Launches the unified Trove workspace directly for BOTH regular no-argument launches
    /// (restoring or creating the local synced library workspace) AND explicit CLI socket/root launches.
    func startLaunch(configuration config: TroveLaunchConfiguration) {
        launchTask?.cancel()
        let initialStatus = config.platformSock != nil
            ? "Connecting to Trove Daemon…"
            : "Restoring Local Synced Library…"
        let loading = TroveLaunchStatusViewController(
            statusText: initialStatus,
            detailText: config.platformSock
                ?? config.libraryRoot
                ?? TroveLaunchConfiguration.defaultLocalLibraryRoot(storeDir: config.storeDir),
            onRetry: { [weak self] in self?.startLaunch(configuration: config) },
            onConfigureTargets: { [weak self] in self?.presentInitialTargetConfiguration(current: config) },
            onOpenStandalone: { [weak self] in self?.mountStandaloneMediaHost() }
        )
        window?.rootViewController = loading
        window?.makeKeyAndVisible()

        let factory = hostFactory
        launchTask = Task { @MainActor [weak self] in
            guard let self else { return }
            do {
                let host: UiHostController
                if let factory {
                    host = try await factory(config)
                } else {
                    host = try await UiHostController.openDefaultOrConfigured(configuration: config)
                }
                guard !Task.isCancelled else {
                    _ = await host.closeAll()
                    return
                }
                self.attachHostController(host)
            } catch {
                guard !Task.isCancelled else { return }
                loading.showError("Failed to open workspace: \(error.localizedDescription)")
            }
        }
    }

    /// Mounts a live `UiHostController` and its `WorkspaceRootViewController` into this scene's window.
    func attachHostController(_ host: UiHostController) {
        self.hostController = host
        host.onErrorPresented = { [weak self] message in
            self?.presentErrorAlert(title: "Trove Error", message: message)
        }
        let root = WorkspaceRootViewController(host: host)
        self.workspaceRootController = root
        window?.rootViewController = root
        window?.makeKeyAndVisible()
    }

    private func presentInitialTargetConfiguration(current config: TroveLaunchConfiguration) {
        guard let presenter = window?.rootViewController else { return }
        let sheet = TargetConfigurationViewController(
            host: hostController,
            initialConfiguration: config,
            onProfileApplied: { [weak self] updatedProfile in
                guard let self else { return }
                let updatedConfig = TroveLaunchConfiguration.fromProcessArguments([], savedProfile: updatedProfile)
                self.startLaunch(configuration: updatedConfig)
            }
        )
        let nav = UINavigationController(rootViewController: sheet)
        nav.modalPresentationStyle = .formSheet
        presenter.present(nav, animated: true)
    }

    /// Mounts standalone `MediaHostViewController` (pure UIKit local file & library inspector).
    func mountStandaloneMediaHost(model: MediaModel = MediaModel()) {
        self.standaloneMediaModel = model
        let controller = MediaHostViewController(model: model)
        window?.rootViewController = controller
        window?.makeKeyAndVisible()
    }

    // MARK: - Scene Background & Foreground Lifecycle

    func sceneDidEnterBackground(_ scene: UIScene) {
        endBackgroundTaskIfNeeded()
        backgroundTaskId = UIApplication.shared.beginBackgroundTask(withName: "trove-scene-background-drain") { [weak self] in
            Task { @MainActor [weak self] in
                self?.endBackgroundTaskIfNeeded()
            }
        }

        let host = hostController
        let standalone = standaloneMediaModel
        Task { @MainActor [weak self] in
            if let host {
                await host.pauseAllMediaForBackground()
            }
            if let standalone {
                standalone.setActive(false)
            }
            self?.endBackgroundTaskIfNeeded()
        }
    }

    func sceneWillEnterForeground(_ scene: UIScene) {
        restorePaused()
    }

    func sceneDidBecomeActive(_ scene: UIScene) {
        restorePaused()
    }

    func sceneDidDisconnect(_ scene: UIScene) {
        // 3A-P0-6: Join the exact same cooperative shutdown task on scene disconnect AND Catalyst ⌘Q Quit!
        Task { @MainActor in
            _ = await self.cooperativeCloseAll()
        }
    }

    /// Cooperative shutdown drain invoked by Catalyst `⌘Q` Quit Trove or scene disconnect (3A-P0-6).
    /// Retains ONE shared task so concurrent/repeated calls join the real drain and receive the real `UiCloseReport`.
    func cooperativeCloseAll() async -> UiCloseReport {
        if let existing = closeAllTask {
            return await existing.value
        }
        let task = Task<UiCloseReport, Never> { @MainActor in
            self.launchTask?.cancel()
            self.launchTask = nil

            var errors: [String] = []
            if let host = self.hostController {
                let report = await host.closeAll()
                if !report.clean {
                    errors.append(contentsOf: report.errors)
                }
            }
            if let standalone = self.standaloneMediaModel {
                let standaloneErrors = await standalone.shutdownForQuit()
                errors.append(contentsOf: standaloneErrors)
            }
            if errors.isEmpty {
                self.hostController = nil
            }
            return UiCloseReport(clean: errors.isEmpty, errors: errors)
        }
        closeAllTask = task
        let report = await task.value
        if !report.clean {
            closeAllTask = nil
        }
        return report
    }

    func presentErrorAlert(title: String, message: String) {
        guard let presenter = window?.rootViewController else { return }
        let alert = UIAlertController(title: title, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "OK", style: .default))
        if presenter.presentedViewController == nil {
            presenter.present(alert, animated: true)
        }
    }

    private func restorePaused() {
        // Restore strictly PAUSED — never auto-play media on foreground!
        if let host = hostController {
            Task { @MainActor in
                await host.restoreFromBackgroundPaused()
            }
        }
    }

    private func endBackgroundTaskIfNeeded() {
        guard backgroundTaskId != .invalid else { return }
        let taskId = backgroundTaskId
        backgroundTaskId = .invalid
        UIApplication.shared.endBackgroundTask(taskId)
    }
}

/// Lightweight pure UIKit startup / error status screen.
/// Regular launch without arguments restores the local synced library workspace automatically;
/// standalone media mode is only surfaced as an explicit secondary fallback when startup fails.
@MainActor
final class TroveLaunchStatusViewController: UIViewController {
    private let statusLabel = UILabel()
    private let detailLabel = UILabel()
    private let spinner = UIActivityIndicatorView(style: .medium)
    private let retryButton = UIButton(type: .system)
    private let configureButton = UIButton(type: .system)
    private let standaloneButton = UIButton(type: .system)
    private let onRetry: (() -> Void)?
    private let onConfigureTargets: (() -> Void)?
    private let onOpenStandalone: () -> Void

    init(
        statusText: String,
        detailText: String? = nil,
        onRetry: (() -> Void)? = nil,
        onConfigureTargets: (() -> Void)? = nil,
        onOpenStandalone: @escaping () -> Void
    ) {
        self.onRetry = onRetry
        self.onConfigureTargets = onConfigureTargets
        self.onOpenStandalone = onOpenStandalone
        super.init(nibName: nil, bundle: nil)
        statusLabel.text = statusText
        detailLabel.text = detailText
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.launch-status"

        statusLabel.font = .systemFont(ofSize: 16, weight: .semibold)
        statusLabel.textColor = .label
        statusLabel.textAlignment = .center
        statusLabel.numberOfLines = 0

        detailLabel.font = .systemFont(ofSize: 13)
        detailLabel.textColor = .secondaryLabel
        detailLabel.textAlignment = .center
        detailLabel.numberOfLines = 0
        if detailLabel.text == nil {
            detailLabel.text = "Restoring your local synced library workspace…"
        }

        spinner.startAnimating()

        var retryConfig = UIButton.Configuration.filled()
        retryConfig.title = "Retry Local Library"
        retryButton.configuration = retryConfig
        retryButton.accessibilityIdentifier = "trove.launch.retry"
        retryButton.isHidden = true
        retryButton.addTarget(self, action: #selector(handleRetry), for: .touchUpInside)

        var configureConfig = UIButton.Configuration.tinted()
        configureConfig.title = "Configure Targets & Execution Node…"
        configureButton.configuration = configureConfig
        configureButton.accessibilityIdentifier = "trove.launch.configure-targets"
        configureButton.isHidden = true
        configureButton.addTarget(self, action: #selector(handleConfigure), for: .touchUpInside)

        var standaloneConfig = UIButton.Configuration.plain()
        standaloneConfig.title = "Open Standalone Media"
        standaloneButton.configuration = standaloneConfig
        standaloneButton.accessibilityIdentifier = "trove.launch.open-standalone"
        standaloneButton.isHidden = true
        standaloneButton.addTarget(self, action: #selector(handleStandalone), for: .touchUpInside)

        let stack = UIStackView(arrangedSubviews: [
            spinner,
            statusLabel,
            detailLabel,
            retryButton,
            configureButton,
            standaloneButton,
        ])
        stack.axis = .vertical
        stack.alignment = .center
        stack.spacing = 12
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(stack)

        NSLayoutConstraint.activate([
            stack.centerXAnchor.constraint(equalTo: view.centerXAnchor),
            stack.centerYAnchor.constraint(equalTo: view.centerYAnchor),
            stack.leadingAnchor.constraint(greaterThanOrEqualTo: view.leadingAnchor, constant: 24),
            stack.trailingAnchor.constraint(lessThanOrEqualTo: view.trailingAnchor, constant: -24),
        ])
    }

    func showError(_ message: String) {
        spinner.stopAnimating()
        statusLabel.text = "Workspace Unavailable"
        detailLabel.text = message
        detailLabel.textColor = .systemRed
        retryButton.isHidden = onRetry == nil
        configureButton.isHidden = onConfigureTargets == nil
        standaloneButton.isHidden = false
    }

    @objc private func handleRetry() {
        onRetry?()
    }

    @objc private func handleConfigure() {
        onConfigureTargets?()
    }

    @objc private func handleStandalone() {
        onOpenStandalone()
    }
}

/// Pure UIKit sheet for independently configuring:
/// 1) Media / Local Synced Library Target & optional paired Remote Sync Peer (disconnectable without blocking local work)
/// 2) Management Execution Node & Local/Remote Management Authorization
/// 3) Read-Only Ceiling
@MainActor
final class TargetConfigurationViewController: UIViewController {
    private weak var host: UiHostController?
    private let initialConfiguration: TroveLaunchConfiguration?
    private let onProfileApplied: ((TroveTargetProfile) -> Void)?

    private var targetStatusToken: UUID?
    private var connectionToken: UUID?

    private let scrollView = UIScrollView()
    private let contentStack = UIStackView()

    let activeTargetLabel = UILabel()
    let syncStatusLabel = UILabel()
    let syncNowButton = UIButton(type: .system)

    let libraryRootField = UITextField()
    let platformSockField = UITextField()
    let remoteSyncNodeField = UITextField()
    let remoteSyncSockField = UITextField()
    let remoteSyncPairingField = UITextField()
    let detachRemoteButton = UIButton(type: .system)

    let managementNodeField = UITextField()
    let managementSockField = UITextField()
    let managementTokenField = UITextField()
    let localManagementSwitch = UISwitch()
    let remoteManagementSwitch = UISwitch()
    let readOnlyCeilingSwitch = UISwitch()

    let statusFeedbackLabel = UILabel()

    init(
        host: UiHostController?,
        initialConfiguration: TroveLaunchConfiguration? = nil,
        onProfileApplied: ((TroveTargetProfile) -> Void)? = nil
    ) {
        self.host = host
        self.initialConfiguration = initialConfiguration ?? host?.launchConfiguration
        self.onProfileApplied = onProfileApplied
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    deinit {
        let host = self.host
        let targetToken = targetStatusToken
        let connToken = connectionToken
        Task { @MainActor in
            if let targetToken { host?.removeTargetStatusObserver(targetToken) }
            if let connToken { host?.removeConnectionObserver(connToken) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        title = "Targets & Execution Node"
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.target-config"

        navigationItem.leftBarButtonItem = UIBarButtonItem(
            barButtonSystemItem: .close,
            target: self,
            action: #selector(handleClose)
        )
        navigationItem.rightBarButtonItem = UIBarButtonItem(
            title: "Apply",
            style: .done,
            target: self,
            action: #selector(handleApply)
        )
        navigationItem.rightBarButtonItem?.accessibilityIdentifier = "trove.target-config.apply"

        buildLayout()
        populateInitialValues()

        if let host {
            targetStatusToken = host.observeTargetStatus { [weak self] status in
                self?.applyTargetStatus(status)
            }
            connectionToken = host.observeConnection { [weak self] conn in
                self?.applyConnection(conn)
            }
        }
    }

    /// Programmatically applies authorization, read-only ceiling, and persisted target profile (used by Apply button & XCTest).
    func applyChanges() async {
        let profile = buildProfile()
        profile.save()

        if let host {
            _ = await host.setManagementAuthorization(
                localManagement: localManagementSwitch.isOn,
                remoteManagement: remoteManagementSwitch.isOn,
                managementNodeId: normalizedText(managementNodeField)
            )
            _ = await host.setReadOnlyCeiling(readOnlyCeilingSwitch.isOn)

            if let mgmtSock = normalizedText(managementSockField), !mgmtSock.isEmpty {
                _ = try? host.attachManagementUnix(
                    managementSock: mgmtSock,
                    workspaceId: profile.workspaceId
                )
            } else if let mgmtToken = normalizedText(managementTokenField), !mgmtToken.isEmpty {
                _ = try? host.attachManagementPaired(
                    managementToken: mgmtToken,
                    workspaceId: profile.workspaceId
                )
            }

            if let remoteNode = normalizedText(remoteSyncNodeField),
               let remoteSock = normalizedText(remoteSyncSockField),
               let remotePairing = normalizedText(remoteSyncPairingField)
            {
                let cfg = initialConfiguration ?? TroveLaunchConfiguration.fromProcessArguments([])
                if let remoteLib = try? await TroveLibrary.connectDaemon(
                    platformSock: remoteSock,
                    managementSock: normalizedText(managementSockField),
                    workspaceId: profile.workspaceId,
                    fileGrantToken: cfg.fileGrantToken,
                    mediaCacheRoot: cfg.mediaCacheRoot,
                    location: .pair(pairingId: remotePairing)
                ) {
                    _ = try? await host.attachRemoteSyncLibrary(remoteNodeId: remoteNode, remoteLibrary: remoteLib)
                }
            }
            _ = host.refreshTargetStatus()
            statusFeedbackLabel.text = "Applied target & execution-node configuration."
            statusFeedbackLabel.textColor = .systemGreen
        }
        onProfileApplied?(profile)
    }

    func buildProfile() -> TroveTargetProfile {
        let base = TroveTargetProfile.load() ?? TroveTargetProfile()
        return TroveTargetProfile(
            workspaceId: initialConfiguration?.workspaceId ?? base.workspaceId,
            libraryRoot: normalizedText(libraryRootField),
            platformSock: normalizedText(platformSockField),
            pairingId: initialConfiguration?.pairingId ?? base.pairingId,
            remoteSyncNodeId: normalizedText(remoteSyncNodeField),
            remoteSyncPlatformSock: normalizedText(remoteSyncSockField),
            remoteSyncPairingId: normalizedText(remoteSyncPairingField),
            managementNodeId: normalizedText(managementNodeField),
            managementSock: normalizedText(managementSockField),
            managementToken: normalizedText(managementTokenField),
            managementPairingId: initialConfiguration?.managementPairingId ?? base.managementPairingId,
            localManagementAuthorized: localManagementSwitch.isOn,
            remoteManagementAuthorized: remoteManagementSwitch.isOn,
            readOnlyCeiling: readOnlyCeilingSwitch.isOn
        )
    }

    // MARK: - Private Setup & Rendering

    private func buildLayout() {
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scrollView)

        contentStack.axis = .vertical
        contentStack.spacing = 12
        contentStack.translatesAutoresizingMaskIntoConstraints = false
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

        activeTargetLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        activeTargetLabel.numberOfLines = 0
        activeTargetLabel.accessibilityIdentifier = "trove.target-config.active-summary"

        syncStatusLabel.font = .systemFont(ofSize: 12)
        syncStatusLabel.textColor = .secondaryLabel
        syncStatusLabel.numberOfLines = 0
        syncStatusLabel.accessibilityIdentifier = "trove.target-config.sync-summary"

        var syncCfg = UIButton.Configuration.tinted()
        syncCfg.title = "Check Remote Sync Watermark"
        syncNowButton.configuration = syncCfg
        syncNowButton.accessibilityIdentifier = "trove.target-config.poll-sync"
        syncNowButton.addTarget(self, action: #selector(handlePollSync), for: .touchUpInside)

        contentStack.addArrangedSubview(makeSectionHeader("Active Target & Sync"))
        contentStack.addArrangedSubview(activeTargetLabel)
        contentStack.addArrangedSubview(syncStatusLabel)
        contentStack.addArrangedSubview(syncNowButton)

        contentStack.addArrangedSubview(makeSectionHeader("Media / Library Target"))
        configureTextField(libraryRootField, placeholder: "Local Synced Library Root", id: "trove.target-config.library-root")
        configureTextField(platformSockField, placeholder: "Optional Daemon Platform Socket", id: "trove.target-config.platform-sock")
        contentStack.addArrangedSubview(libraryRootField)
        contentStack.addArrangedSubview(platformSockField)

        contentStack.addArrangedSubview(makeSectionHeader("Optional Remote Sync Peer (Offline Safe)"))
        configureTextField(remoteSyncNodeField, placeholder: "Remote Sync Node ID (e.g. nas-node)", id: "trove.target-config.remote-sync-node")
        configureTextField(remoteSyncSockField, placeholder: "Remote Sync Platform Socket", id: "trove.target-config.remote-sync-sock")
        configureTextField(remoteSyncPairingField, placeholder: "Remote Sync Pairing ID", id: "trove.target-config.remote-sync-pairing")
        var detachCfg = UIButton.Configuration.plain()
        detachCfg.title = "Detach Remote Sync Peer (Stay Local Offline)"
        detachCfg.baseForegroundColor = .systemOrange
        detachRemoteButton.configuration = detachCfg
        detachRemoteButton.accessibilityIdentifier = "trove.target-config.detach-remote"
        detachRemoteButton.addTarget(self, action: #selector(handleDetachRemote), for: .touchUpInside)
        contentStack.addArrangedSubview(remoteSyncNodeField)
        contentStack.addArrangedSubview(remoteSyncSockField)
        contentStack.addArrangedSubview(remoteSyncPairingField)
        contentStack.addArrangedSubview(detachRemoteButton)

        contentStack.addArrangedSubview(makeSectionHeader("Management Execution Node & Authorization"))
        configureTextField(managementNodeField, placeholder: "Execution Node ID (independent of library)", id: "trove.target-config.management-node")
        configureTextField(managementSockField, placeholder: "Local Management Unix Socket", id: "trove.target-config.management-sock")
        configureTextField(managementTokenField, placeholder: "Paired Remote Management Token", id: "trove.target-config.management-token")
        contentStack.addArrangedSubview(managementNodeField)
        contentStack.addArrangedSubview(managementSockField)
        contentStack.addArrangedSubview(managementTokenField)

        localManagementSwitch.accessibilityIdentifier = "trove.target-config.local-mgmt-auth"
        remoteManagementSwitch.accessibilityIdentifier = "trove.target-config.remote-mgmt-auth"
        readOnlyCeilingSwitch.accessibilityIdentifier = "trove.target-config.read-only-ceiling"
        contentStack.addArrangedSubview(makeToggleRow("Authorize Local Management", toggle: localManagementSwitch))
        contentStack.addArrangedSubview(makeToggleRow("Authorize Remote Management", toggle: remoteManagementSwitch))
        contentStack.addArrangedSubview(makeToggleRow("Read-Only Ceiling (Block Writes)", toggle: readOnlyCeilingSwitch))

        statusFeedbackLabel.font = .systemFont(ofSize: 12)
        statusFeedbackLabel.textColor = .secondaryLabel
        statusFeedbackLabel.numberOfLines = 0
        statusFeedbackLabel.accessibilityIdentifier = "trove.target-config.feedback"
        contentStack.addArrangedSubview(statusFeedbackLabel)
    }

    private func populateInitialValues() {
        let saved = TroveTargetProfile.load()
        libraryRootField.text = initialConfiguration?.libraryRoot ?? saved?.libraryRoot
        platformSockField.text = initialConfiguration?.platformSock ?? saved?.platformSock
        remoteSyncNodeField.text = initialConfiguration?.remoteSyncNodeId ?? saved?.remoteSyncNodeId
        remoteSyncSockField.text = initialConfiguration?.remoteSyncPlatformSock ?? saved?.remoteSyncPlatformSock
        remoteSyncPairingField.text = initialConfiguration?.remoteSyncPairingId ?? saved?.remoteSyncPairingId
        managementNodeField.text = host?.targetStatus?.managementNodeId ?? initialConfiguration?.managementNodeId ?? saved?.managementNodeId
        managementSockField.text = initialConfiguration?.managementSock ?? saved?.managementSock
        managementTokenField.text = initialConfiguration?.managementToken ?? saved?.managementToken
        localManagementSwitch.isOn = host?.targetStatus?.localManagementAuthorized ?? initialConfiguration?.localManagementAuthorized ?? saved?.localManagementAuthorized ?? false
        remoteManagementSwitch.isOn = host?.targetStatus?.remoteManagementAuthorized ?? initialConfiguration?.remoteManagementAuthorized ?? saved?.remoteManagementAuthorized ?? false
        readOnlyCeilingSwitch.isOn = host?.targetStatus?.readOnlyCeiling ?? initialConfiguration?.readOnlyCeiling ?? saved?.readOnlyCeiling ?? false

        if let status = host?.targetStatus {
            applyTargetStatus(status)
        } else {
            activeTargetLabel.text = "Library: \(libraryRootField.text ?? "Local Synced Library")"
        }
        if let conn = host?.connectionSnapshot {
            applyConnection(conn)
        }
    }

    private func applyTargetStatus(_ status: TargetStatusSnapshot) {
        activeTargetLabel.text = status.targetSummaryText
        localManagementSwitch.isOn = status.localManagementAuthorized
        remoteManagementSwitch.isOn = status.remoteManagementAuthorized
        readOnlyCeilingSwitch.isOn = status.readOnlyCeiling
        if let node = status.managementNodeId, !node.isEmpty, (managementNodeField.text ?? "").isEmpty {
            managementNodeField.text = node
        }
        detachRemoteButton.isEnabled = status.remoteSyncAttached
    }

    private func applyConnection(_ conn: ConnectionSnapshot) {
        let pendingText = conn.pendingSyncCount > 0 ? " • Pending Sync: \(conn.pendingSyncCount)" : ""
        let confirmedText = conn.remoteConfirmedCount > 0 ? " • Confirmed: \(conn.remoteConfirmedCount)" : ""
        syncStatusLabel.text = "\(conn.badgeText)\(pendingText)\(confirmedText)"
    }

    private func makeSectionHeader(_ text: String) -> UILabel {
        let label = UILabel()
        label.text = text
        label.font = .systemFont(ofSize: 12, weight: .bold)
        label.textColor = .secondaryLabel
        return label
    }

    private func configureTextField(_ field: UITextField, placeholder: String, id: String) {
        field.borderStyle = .roundedRect
        field.font = .monospacedSystemFont(ofSize: 12, weight: .regular)
        field.autocapitalizationType = .none
        field.autocorrectionType = .no
        field.placeholder = placeholder
        field.accessibilityIdentifier = id
    }

    private func makeToggleRow(_ title: String, toggle: UISwitch) -> UIView {
        let label = UILabel()
        label.text = title
        label.font = .systemFont(ofSize: 13)
        let row = UIStackView(arrangedSubviews: [label, toggle])
        row.axis = .horizontal
        row.alignment = .center
        row.distribution = .equalSpacing
        return row
    }

    private func normalizedText(_ field: UITextField) -> String? {
        let trimmed = (field.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        return trimmed.isEmpty ? nil : trimmed
    }

    @objc private func handleClose() {
        dismiss(animated: true)
    }

    @objc private func handleApply() {
        Task { @MainActor in
            await applyChanges()
            if presentingViewController != nil {
                dismiss(animated: true)
            }
        }
    }

    @objc private func handleDetachRemote() {
        Task { @MainActor in
            _ = await host?.detachRemoteSyncLibrary()
            remoteSyncNodeField.text = nil
            statusFeedbackLabel.text = "Remote sync peer detached; local library remains fully available."
            statusFeedbackLabel.textColor = .secondaryLabel
        }
    }

    @objc private func handlePollSync() {
        Task { @MainActor in
            let confirmed = await host?.pollRemoteWatermarks() ?? []
            statusFeedbackLabel.text = confirmed.isEmpty
                ? "Sync watermark checked (no newly confirmed commits)."
                : "Confirmed \(confirmed.count) commit(s) on remote sync peer."
            statusFeedbackLabel.textColor = .secondaryLabel
        }
    }
}
