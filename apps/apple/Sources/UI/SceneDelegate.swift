import TroveFfiApple
import UIKit

extension TroveLaunchConfiguration {
    var supportsLocalServiceReconnect: Bool {
        platformSock != nil && managementSock != nil && libraryRoot == nil && pairingId == nil && fileGrantToken == nil
    }

    func permitsReconnect(to candidate: TroveLaunchConfiguration) -> Bool {
        platformSock == candidate.platformSock && managementSock == candidate.managementSock
            && workspaceId == candidate.workspaceId && candidate.libraryRoot == nil
            && candidate.pairingId == nil && candidate.fileGrantToken == nil
            && managementPairingId == candidate.managementPairingId && managementNodeId == candidate.managementNodeId
            && managementToken == candidate.managementToken
            && remoteSyncNodeId == candidate.remoteSyncNodeId && remoteSyncPlatformSock == candidate.remoteSyncPlatformSock
            && remoteSyncPairingId == candidate.remoteSyncPairingId
            && (!readOnlyCeiling || candidate.readOnlyCeiling)
            && (candidate.localManagementAuthorized != true || localManagementAuthorized == true)
            && (candidate.remoteManagementAuthorized != true || remoteManagementAuthorized == true)
    }
}

/// Pure UIKit Window Scene Delegate managing launch configuration, workspace mounting,
/// background finite-task media pause/drain, foreground paused restore, and cooperative quit drain.
@MainActor
final class TroveSceneDelegate: UIResponder, UIWindowSceneDelegate {
    var window: UIWindow?

    private(set) var hostController: UiHostController?
    private(set) var workspaceRootController: WorkspaceRootViewController?

    private var backgroundTaskId: UIBackgroundTaskIdentifier = .invalid
    private var launchTask: Task<Void, Never>?
    private var foregroundTask: Task<Void, Never>?
    private var closeAllTask: Task<UiCloseReport, Never>?
    private var isShuttingDown = false
    // A cancelled replacement may fail its own drain while the prior receipt is still needed.
    private var unmountedHosts: [UiHostController] = []

    /// Injectable factory for deterministic XCTest verification of default launch without process arguments.
    var hostFactory: (@MainActor (TroveLaunchConfiguration) async throws -> UiHostController)?

    func scene(
        _ scene: UIScene,
        willConnectTo session: UISceneSession,
        options connectionOptions: UIScene.ConnectionOptions
    ) {
        guard let windowScene = scene as? UIWindowScene else { return }
        configureTitlebar(for: windowScene)
        let window = UIWindow(windowScene: windowScene)
        self.window = window

        launchWorkspace()
    }

    /// Configures a unified compact titlebar on Mac Catalyst so window traffic lights sit cleanly
    /// inline over the full-height sidebar without a tall blank titlebar strip.
    func configureTitlebar(for windowScene: UIWindowScene) {
        #if targetEnvironment(macCatalyst)
        guard let titlebar = windowScene.titlebar else { return }
        titlebar.titleVisibility = .hidden
        titlebar.toolbarStyle = .unifiedCompact
        titlebar.separatorStyle = .none
        if titlebar.toolbar == nil {
            titlebar.toolbar = NSToolbar(identifier: NSToolbar.Identifier("studio.everglow.trove.unified-compact"))
        }
        #endif
    }

    private func launchWorkspace() {
        #if TROVE_UI_SMOKE
        guard let launch = SmokeLaunch.current else { return }
        startLaunch(configuration: .fromProcessArguments(
            launch.arguments, savedProfile: nil, secretStore: InMemorySecretStore()
        ))
        #else
        let arguments = ProcessInfo.processInfo.arguments
        let saved = TroveTargetProfile.load()
        #if targetEnvironment(macCatalyst)
        let profile: TroveTargetProfile?
        do {
            profile = try MacMountTarget.launchProfile(arguments: arguments, saved: saved)
        } catch {
            let status = TroveLaunchStatusViewController(
                statusText: "Checking Library…",
                onRetry: { [weak self] in self?.launchWorkspace() },
                onConfigureTargets: { [weak self] in
                    self?.presentInitialTargetConfiguration(current: TroveLaunchConfiguration())
                }
            )
            window?.rootViewController = status
            window?.makeKeyAndVisible()
            status.loadViewIfNeeded()
            status.showError("The library configuration could not be read. Check the launch arguments or mount settings.")
            return
        }
        #else
        let profile = saved
        #endif
        startLaunch(configuration: .fromProcessArguments(arguments, savedProfile: profile))
        #endif
    }

    /// Launches the unified Trove workspace directly for BOTH regular no-argument launches
    /// (restoring or creating the local synced library workspace) AND explicit CLI socket/root launches.
    func startLaunch(configuration config: TroveLaunchConfiguration) {
        startLaunch(configuration: config, reconnecting: nil)
    }

    private func reconnectConfiguration(for host: UiHostController) -> TroveLaunchConfiguration? {
        guard let original = host.launchConfiguration, original.supportsLocalServiceReconnect,
              !host.isAuthorizationRevoked, !host.localLibraryAccessDenied,
              host.connectionSnapshot?.phase != .unauthorized else { return nil }
        let updated = TroveTargetProfile.load().map {
            TroveLaunchConfiguration.fromProcessArguments(savedProfile: $0)
        } ?? original
        guard original.permitsReconnect(to: updated),
              host.targetStatus?.readOnlyCeiling != true || updated.readOnlyCeiling,
              updated.localManagementAuthorized != true || host.targetStatus?.localManagementAuthorized == true,
              updated.remoteManagementAuthorized != true || host.targetStatus?.remoteManagementAuthorized == true
        else { return nil }
        return updated
    }

    private func showChangedAccess() {
        let blocked = TroveLaunchStatusViewController(statusText: "Library access changed")
        window?.rootViewController = blocked
        blocked.showError("Library access changed. Reopen Trove to use the new settings.")
    }

    private func startLaunch(configuration config: TroveLaunchConfiguration, reconnecting confirmedHost: UiHostController?) {
        guard !isShuttingDown else { return }
        // Confirmation belongs to one launch and one host, never to the generic Retry action.
        let confirmedStatus = confirmedHost?.targetStatus
        let pendingLaunch = launchTask
        pendingLaunch?.cancel()
        let initialStatus = config.platformSock != nil
            ? "Connecting to Library…"
            : "Restoring Local Synced Library…"
        let loading = TroveLaunchStatusViewController(
            statusText: initialStatus,
            detailText: config.workspaceId,
            onRetry: { [weak self] in self?.startLaunch(configuration: config) },
            onConfigureTargets: { [weak self] in self?.presentInitialTargetConfiguration(current: config) }
        )
        if hostController == nil {
            window?.rootViewController = loading
            window?.makeKeyAndVisible()
        }

        let factory = hostFactory
        launchTask = Task { @MainActor [weak self] in
            // A cancelled open can still return an owned library. Join its drain
            // before a replacement opens the same store or acquires a new grant.
            await pendingLaunch?.value
            guard let self, !Task.isCancelled, !self.isShuttingDown else { return }
            if let confirmedHost {
                let mounted = self.hostController === confirmedHost && confirmedHost.canReconnectLocalService
                let retrying = self.hostController == nil && self.unmountedHosts.count == 1
                    && self.unmountedHosts.first === confirmedHost
                guard mounted || retrying else { return }
                guard confirmedHost.targetStatus == confirmedStatus,
                      self.reconnectConfiguration(for: confirmedHost) == config else {
                    if retrying {
                        self.showChangedAccess()
                    } else {
                        self.presentErrorAlert(title: "Library Settings Changed", message: "Reopen Trove to use the new connection settings.")
                    }
                    return
                }
            }
            if let previous = self.hostController ?? self.unmountedHosts.first {
                let result = await previous.closeWorkspace()
                guard !Task.isCancelled, !self.isShuttingDown else { return }
                if let confirmedHost {
                    guard (self.hostController ?? self.unmountedHosts.first) === confirmedHost else { return }
                    guard confirmedHost.targetStatus == confirmedStatus,
                          self.reconnectConfiguration(for: confirmedHost) == config else {
                        self.showChangedAccess()
                        return
                    }
                }
                guard result.permitsLaunch(config, confirmedReconnectFrom: confirmedHost?.launchConfiguration) else {
                    let message = result.report.errors.joined(separator: "\n")
                    if self.workspaceRootController != nil && !previous.isClosed {
                        self.presentErrorAlert(title: "Unable to Reconnect", message: message)
                    } else {
                        self.window?.rootViewController = loading
                        loading.showError("The previous library couldn’t close safely.\n\(message)")
                    }
                    return
                }
                self.hostController = nil
                // A cancelled or failed open cannot pass this exception to a later launch.
                self.unmountedHosts = result.report.clean ? [] : [previous]
                self.workspaceRootController = nil
                self.window?.rootViewController = loading
            }
            do {
                let host: UiHostController
                if let factory {
                    host = try await factory(config)
                } else {
                    host = try await UiHostController.openDefaultOrConfigured(configuration: config)
                }
                let accessChanged = confirmedHost.map {
                    $0.targetStatus != confirmedStatus || self.reconnectConfiguration(for: $0) != config
                } ?? false
                guard !Task.isCancelled, !self.isShuttingDown, !accessChanged else {
                    let report = await host.closeAll()
                    if !report.clean { self.unmountedHosts.append(host) }
                    if accessChanged, !Task.isCancelled, !self.isShuttingDown {
                        self.showChangedAccess()
                    }
                    return
                }
                self.unmountedHosts.removeAll()
                self.attachHostController(host)
            } catch {
                guard !Task.isCancelled, !self.isShuttingDown else { return }
                if let confirmedHost, self.unmountedHosts.first === confirmedHost {
                    guard confirmedHost.targetStatus == confirmedStatus,
                          self.reconnectConfiguration(for: confirmedHost) == config else {
                        self.showChangedAccess()
                        return
                    }
                    loading.offerLocalReconnect { [weak self, weak loading, weak confirmedHost] in
                        guard let self, let loading, let confirmedHost, !self.isShuttingDown,
                              self.window?.rootViewController === loading,
                              self.unmountedHosts.count == 1, self.unmountedHosts.first === confirmedHost else { return }
                        guard confirmedHost.targetStatus == confirmedStatus,
                              self.reconnectConfiguration(for: confirmedHost) == config else {
                            self.showChangedAccess()
                            return
                        }
                        self.startLaunch(configuration: config, reconnecting: confirmedHost)
                    }
                    loading.showError("Couldn’t reconnect. Check that the local library service is running, then confirm another attempt.")
                    return
                }
                loading.showError(config.platformSock != nil
                    ? "Couldn’t connect to the library. Check that its service is running and retry, or choose another library."
                    : "Couldn’t open the local library. Check its location and access permissions, then retry.")
            }
        }
    }

    /// Mounts a live `UiHostController` and its `WorkspaceRootViewController` into this scene's window.
    func attachHostController(_ host: UiHostController) {
        if let windowScene = window?.windowScene {
            configureTitlebar(for: windowScene)
        }
        self.hostController = host
        #if TROVE_UI_SMOKE
        host.observeSmokeWindow()
        #endif
        host.onErrorPresented = { [weak self] message in
            self?.presentErrorAlert(title: "Trove Error", message: message)
        }
        if let config = host.launchConfiguration, config.supportsLocalServiceReconnect {
            host.onReconnectLocalService = { [weak self, weak host] in
                guard let self, let host, self.hostController === host, !self.isShuttingDown,
                      host.canReconnectLocalService else { return }
                if let updated = self.reconnectConfiguration(for: host) {
                    self.startLaunch(configuration: updated, reconnecting: host)
                } else {
                    self.presentErrorAlert(title: "Library Settings Changed", message: "Reopen Trove to use the new connection settings.")
                }
            }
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
        presenter.present(sheet.configurationNavigationController(), animated: true)
    }

    // MARK: - Scene Background & Foreground Lifecycle

    func sceneDidEnterBackground(_ scene: UIScene) {
        foregroundTask?.cancel()
        foregroundTask = nil
        endBackgroundTaskIfNeeded()
        backgroundTaskId = UIApplication.shared.beginBackgroundTask(withName: "trove-scene-background-drain") { [weak self] in
            Task { @MainActor [weak self] in
                self?.endBackgroundTaskIfNeeded()
            }
        }

        let host = hostController
        Task { @MainActor [weak self] in
            if let host {
                await host.pauseAllMediaForBackground()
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

    /// Cooperative shutdown drain invoked by Catalyst `⌘Q` Quit Trove or scene disconnect (3A-P0-6, P1-10).
    /// Retains ONE shared task so concurrent/repeated calls join the real drain, strictly awaits any in-flight
    /// `launchTask` to finish (closing any late-arriving host), and reports ALL errors in `UiCloseReport`.
    func cooperativeCloseAll() async -> UiCloseReport {
        if let existing = closeAllTask {
            return await existing.value
        }
        let task = Task<UiCloseReport, Never> { @MainActor in
            self.isShuttingDown = true
            self.foregroundTask?.cancel()
            self.foregroundTask = nil
            let pendingLaunch = self.launchTask
            pendingLaunch?.cancel()
            if let pendingLaunch {
                await pendingLaunch.value
            }
            self.launchTask = nil

            var errors: [String] = []
            var hosts = self.unmountedHosts
            if let mounted = self.hostController { hosts.append(mounted) }
            for host in hosts {
                let report = await host.closeAll()
                if !report.clean {
                    errors.append(contentsOf: report.errors)
                }
            }
            if errors.isEmpty {
                self.hostController = nil
                self.unmountedHosts.removeAll()
                self.workspaceRootController = nil
            }
            return UiCloseReport(clean: errors.isEmpty, errors: errors)
        }
        closeAllTask = task
        let report = await task.value
        if !report.clean {
            closeAllTask = nil
            isShuttingDown = false
        }
        return report
    }

    func presentErrorAlert(title: String, message: String) {
        guard var presenter = window?.rootViewController else { return }
        while let next = presenter.presentedViewController {
            presenter = next
        }
        if let current = presenter as? UIAlertController, current.preferredStyle == .alert {
            if current.message?.contains(message) != true {
                current.message = [current.message, message].compactMap { $0 }.joined(separator: "\n")
            }
            return
        }
        let alert = UIAlertController(title: title, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "OK", style: .default))
        presenter.present(alert, animated: true)
    }

    private func restorePaused() {
        // Both scene signals can overlap. Share one in-flight refresh of
        // subscription deadlines and keep playback paused throughout.
        guard !isShuttingDown, foregroundTask == nil, let host = hostController else { return }
        foregroundTask = Task { @MainActor [weak self] in
            await host.restoreFromBackgroundPaused()
            if !Task.isCancelled { self?.foregroundTask = nil }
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
/// Regular launch without arguments restores the local synced library workspace automatically.
@MainActor
final class TroveLaunchStatusViewController: UIViewController {
    private let statusLabel = UILabel()
    private let detailLabel = UILabel()
    private let spinner = UIActivityIndicatorView(style: .medium)
    private let retryButton = UIButton(type: .system)
    private let reconnectButton = UIButton(type: .system)
    private let configureButton = UIButton(type: .system)
    private let onRetry: (() -> Void)?
    private let onConfigureTargets: (() -> Void)?

    init(
        statusText: String,
        detailText: String? = nil,
        onRetry: (() -> Void)? = nil,
        onConfigureTargets: (() -> Void)? = nil
    ) {
        self.onRetry = onRetry
        self.onConfigureTargets = onConfigureTargets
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
        retryConfig.title = "Retry"
        retryButton.configuration = retryConfig
        retryButton.accessibilityIdentifier = "trove.launch.retry"
        retryButton.isHidden = true
        retryButton.addTarget(self, action: #selector(handleRetry), for: .touchUpInside)

        reconnectButton.accessibilityIdentifier = "trove.launch.reconnect-local"
        reconnectButton.isHidden = true

        var configureConfig = UIButton.Configuration.tinted()
        configureConfig.title = "Configure Targets & Execution Node…"
        configureButton.configuration = configureConfig
        configureButton.accessibilityIdentifier = "trove.launch.configure-targets"
        configureButton.isHidden = true
        configureButton.addTarget(self, action: #selector(handleConfigure), for: .touchUpInside)

        let stack = UIStackView(arrangedSubviews: [
            spinner,
            statusLabel,
            detailLabel,
            retryButton,
            reconnectButton,
            configureButton,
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

    func offerLocalReconnect(_ reconnect: @escaping @MainActor () -> Void) {
        loadViewIfNeeded()
        reconnectButton.configuration = .filled()
        reconnectButton.configuration?.title = "Reconnect Local Library"
        reconnectButton.isHidden = false
        reconnectButton.addAction(UIAction { [weak self] _ in
            guard let self, self.viewIfLoaded?.window != nil, self.presentedViewController == nil else { return }
            let prompt = UIAlertController(
                title: "Reconnect to this library?",
                message: "The previous connection closed with interrupted cover reads. Try opening the same local library again?",
                preferredStyle: .alert
            )
            prompt.addAction(UIAlertAction(title: "Cancel", style: .cancel))
            prompt.addAction(UIAlertAction(title: "Reconnect", style: .default) { _ in reconnect() })
            self.present(prompt, animated: true)
        }, for: .primaryActionTriggered)
    }

    func showError(_ message: String) {
        loadViewIfNeeded()
        spinner.stopAnimating()
        statusLabel.text = "Workspace Unavailable"
        detailLabel.text = message
        detailLabel.textColor = .systemRed
        retryButton.isHidden = onRetry == nil || !reconnectButton.isHidden
        configureButton.isHidden = onConfigureTargets == nil || !reconnectButton.isHidden
    }

    @objc private func handleRetry() {
        guard !retryButton.isHidden else { return }
        onRetry?()
    }

    @objc private func handleConfigure() {
        guard !configureButton.isHidden else { return }
        onConfigureTargets?()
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
    private let defaults: UserDefaults
    private let secretStore: any TroveSecretStore
    private let onProfileApplied: ((TroveTargetProfile) -> Void)?

    private var targetStatusToken: UUID?
    private var connectionToken: UUID?
    private var isApplyingChanges = false
    private let requiresActiveHost: Bool
    private var canEditSettings: Bool {
        !isApplyingChanges && presentedViewController == nil && !isBeingDismissed
            && navigationController?.isBeingDismissed != true
            && (host?.canChangeTargetSettings ?? !requiresActiveHost)
    }
    private var clearManagementTokenRequested = false
    private var launchRequiresReadOnly: Bool {
        initialConfiguration?.readOnlyCeiling == true &&
            (initialConfiguration?.hasExplicitTarget == true || ProcessInfo.processInfo.arguments.contains("-trove-read-only"))
    }
    private(set) var lastApplyErrorMessage: String?

    private struct CapturedTargetForm: Sendable {
        let workspaceId: String
        let libraryRoot: String?
        let platformSock: String?
        let pairingId: String?
        let remoteSyncNodeId: String?
        let remoteSyncSock: String?
        let remoteSyncPairingId: String?
        let managementNodeId: String?
        let managementSock: String?
        let managementPairingId: String?
        let enteredManagementToken: String?
        let clearManagementToken: Bool
        let localManagementAuthorized: Bool
        let remoteManagementAuthorized: Bool
        let readOnlyCeiling: Bool
    }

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
    let managementPairingField = UITextField()
    let managementTokenField = UITextField()
    let clearManagementTokenButton = UIButton(type: .system)
    let localManagementSwitch = UISwitch()
    let remoteManagementSwitch = UISwitch()
    let readOnlyCeilingSwitch = UISwitch()

    let statusFeedbackLabel = UILabel()

    init(
        host: UiHostController?,
        initialConfiguration: TroveLaunchConfiguration? = nil,
        defaults: UserDefaults = .standard,
        secretStore: any TroveSecretStore = KeychainSecretStore.shared,
        onProfileApplied: ((TroveTargetProfile) -> Void)? = nil
    ) {
        self.host = host
        self.requiresActiveHost = host != nil
        self.initialConfiguration = initialConfiguration ?? host?.launchConfiguration
        self.defaults = defaults
        self.secretStore = secretStore
        self.onProfileApplied = onProfileApplied
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func configurationNavigationController() -> UINavigationController {
        let navigation = UINavigationController(rootViewController: self)
        navigation.modalPresentationStyle = .pageSheet
        navigation.preferredContentSize = CGSize(width: 680, height: 720)
        return navigation
    }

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

    /// Programmatically applies authorization, read-only ceiling, secret token storage, and persisted target profile
    /// (used by Apply button & XCTest). Captures ALL form controls atomically before ANY async/stateful setter (P0-1/P0-2/P0-3/P1-2).
    @discardableResult
    func applyChanges() async -> Bool {
        guard canEditSettings else { return false }
        // P0-3: Snapshot ALL switch & text field values into an immutable struct BEFORE any callback can mutate UI!
        let captured = captureForm()
        let profile = makeProfile(from: captured)
        profile.save(defaults: defaults)

        // P0-1: Store or clear management token ONLY in `secretStore` (Keychain), NEVER in `UserDefaults`!
        let effectiveManagementToken: String?
        if let entered = captured.enteredManagementToken {
            TroveTargetProfile.saveManagementToken(entered, workspaceId: captured.workspaceId, secretStore: secretStore)
            effectiveManagementToken = entered
        } else if captured.clearManagementToken {
            TroveTargetProfile.deleteManagementToken(workspaceId: captured.workspaceId, secretStore: secretStore)
            effectiveManagementToken = nil
        } else {
            effectiveManagementToken = currentManagementToken(workspaceId: captured.workspaceId)
        }
        clearManagementTokenRequested = false
        managementTokenField.text = nil
        updateTokenPlaceholder(workspaceId: captured.workspaceId)

        lastApplyErrorMessage = nil
        var applyErrors: [String] = []

        if let host {
            isApplyingChanges = true
            defer { isApplyingChanges = false }

            // P0-2: Apply authorization FIRST so Rust and UiHostController immediately enforce disable/detach!
            _ = await host.setManagementAuthorization(
                localManagement: captured.localManagementAuthorized,
                remoteManagement: captured.remoteManagementAuthorized,
                managementNodeId: captured.managementNodeId
            )

            // P0-3: Apply captured read-only ceiling (immune to synchronous switch reset during authorization update).
            _ = await host.setReadOnlyCeiling(captured.readOnlyCeiling)

            // P0-2 & P1-2: Enforce management attachment strictly according to captured authorization switches;
            // detach when disabled or endpoint cleared, and NEVER swallow attachment errors!
            if !captured.localManagementAuthorized && !captured.remoteManagementAuthorized {
                await host.detachManagementSession()
            } else if captured.remoteManagementAuthorized, let token = effectiveManagementToken, !token.isEmpty {
                do {
                    if let mgmtPairing = captured.managementPairingId, !mgmtPairing.isEmpty {
                        guard let mgmtPlatformSock = captured.platformSock
                            ?? captured.remoteSyncSock
                            ?? captured.managementSock
                            ?? initialConfiguration?.platformSock,
                            !mgmtPlatformSock.isEmpty
                        else {
                            throw UiError(
                                code: .invalidArgument,
                                message: "Paired remote management requires a platform socket alongside the pairing ID."
                            )
                        }
                        _ = try await host.attachManagementPairedEndpoint(
                            managementNodeId: captured.managementNodeId ?? mgmtPairing,
                            managementPairingId: mgmtPairing,
                            platformSock: mgmtPlatformSock,
                            managementSock: captured.managementSock,
                            managementToken: token,
                            workspaceId: captured.workspaceId
                        )
                    } else {
                        _ = try host.attachManagementPaired(
                            managementToken: token,
                            workspaceId: captured.workspaceId
                        )
                    }
                } catch {
                    applyErrors.append("Remote management attach failed: \(error.localizedDescription)")
                    host.presentExternalError(error)
                }
            } else if captured.localManagementAuthorized, let mgmtSock = captured.managementSock, !mgmtSock.isEmpty {
                do {
                    _ = try host.attachManagementUnix(
                        managementSock: mgmtSock,
                        workspaceId: captured.workspaceId
                    )
                } catch {
                    applyErrors.append("Local management attach failed: \(error.localizedDescription)")
                    host.presentExternalError(error)
                }
            } else {
                // Authorized mode has no configured endpoint/token -> detach any stale management session!
                await host.detachManagementSession()
            }

            if let remoteNode = captured.remoteSyncNodeId,
               let remoteSock = captured.remoteSyncSock,
               let remotePairing = captured.remoteSyncPairingId
            {
                let cfg = initialConfiguration ?? TroveLaunchConfiguration.fromProcessArguments([], secretStore: secretStore)
                do {
                    _ = try await host.attachRemoteSyncEndpoint(
                        remoteNodeId: remoteNode,
                        remotePairingId: remotePairing,
                        platformSock: remoteSock,
                        managementSock: captured.managementSock,
                        workspaceId: captured.workspaceId,
                        fileGrantToken: cfg.fileGrantToken,
                        mediaCacheRoot: cfg.mediaCacheRoot
                    )
                } catch {
                    applyErrors.append("Remote sync attach failed: \(error.localizedDescription)")
                    host.presentExternalError(error)
                }
            }

            if let refreshed = host.refreshTargetStatus() {
                applyTargetStatus(refreshed, forceSwitches: true)
            }
        }

        if applyErrors.isEmpty {
            statusFeedbackLabel.text = "Applied target & execution-node configuration."
            statusFeedbackLabel.textColor = .systemGreen
            onProfileApplied?(profile)
            return true
        } else {
            let combined = applyErrors.joined(separator: "\n")
            lastApplyErrorMessage = combined
            statusFeedbackLabel.text = combined
            statusFeedbackLabel.textColor = .systemRed
            return false
        }
    }

    func buildProfile() -> TroveTargetProfile {
        makeProfile(from: captureForm())
    }

    // Empty fields on an explicit target must stay empty when the sheet is applied.
    private var savedTarget: TroveTargetProfile? {
        initialConfiguration?.hasExplicitTarget == true ? nil : TroveTargetProfile.load(defaults: defaults)
    }

    private func currentManagementToken(workspaceId: String) -> String? {
        if initialConfiguration?.hasExplicitTarget == true { return initialConfiguration?.managementToken }
        return TroveTargetProfile.loadManagementToken(workspaceId: workspaceId, secretStore: secretStore)
            ?? initialConfiguration?.managementToken
    }

    private func captureForm() -> CapturedTargetForm {
        let base = savedTarget ?? TroveTargetProfile()
        return CapturedTargetForm(
            workspaceId: initialConfiguration?.workspaceId ?? base.workspaceId,
            libraryRoot: normalizedText(libraryRootField),
            platformSock: normalizedText(platformSockField),
            pairingId: initialConfiguration?.pairingId ?? base.pairingId,
            remoteSyncNodeId: normalizedText(remoteSyncNodeField),
            remoteSyncSock: normalizedText(remoteSyncSockField),
            remoteSyncPairingId: normalizedText(remoteSyncPairingField),
            managementNodeId: normalizedText(managementNodeField),
            managementSock: normalizedText(managementSockField),
            managementPairingId: normalizedText(managementPairingField),
            enteredManagementToken: normalizedText(managementTokenField),
            clearManagementToken: clearManagementTokenRequested,
            localManagementAuthorized: localManagementSwitch.isOn,
            remoteManagementAuthorized: remoteManagementSwitch.isOn,
            readOnlyCeiling: launchRequiresReadOnly || readOnlyCeilingSwitch.isOn
        )
    }

    private func makeProfile(from form: CapturedTargetForm) -> TroveTargetProfile {
        TroveTargetProfile(
            workspaceId: form.workspaceId,
            libraryRoot: form.libraryRoot,
            platformSock: form.platformSock,
            pairingId: form.pairingId,
            remoteSyncNodeId: form.remoteSyncNodeId,
            remoteSyncPlatformSock: form.remoteSyncSock,
            remoteSyncPairingId: form.remoteSyncPairingId,
            managementNodeId: form.managementNodeId,
            managementSock: form.managementSock,
            managementPairingId: form.managementPairingId,
            localManagementAuthorized: form.localManagementAuthorized,
            remoteManagementAuthorized: form.remoteManagementAuthorized,
            readOnlyCeiling: form.readOnlyCeiling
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
        if let reconnect = host?.onReconnectLocalService {
            var configuration = UIButton.Configuration.tinted()
            configuration.title = "Reconnect Local Library"
            configuration.image = UIImage(systemName: "arrow.clockwise")
            configuration.imagePadding = 6
            let button = UIButton(configuration: configuration, primaryAction: UIAction { [weak self] _ in
                guard let self, self.canEditSettings, self.host?.canReconnectLocalService == true else { return }
                let prompt = UIAlertController(
                    title: "Reconnect to this library?",
                    message: "Playback will stop and unapplied settings will be discarded. The mounted volume will stay connected.",
                    preferredStyle: .alert
                )
                prompt.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                prompt.addAction(UIAlertAction(title: "Reconnect", style: .default) { [weak self] _ in
                    guard let self, !self.isApplyingChanges, self.host?.canReconnectLocalService == true else { return }
                    self.navigationController?.presentingViewController?.dismiss(animated: true, completion: reconnect)
                })
                self.present(prompt, animated: true)
            })
            button.accessibilityIdentifier = "trove.target-config.reconnect-local"
            contentStack.addArrangedSubview(button)
        }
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
        configureTextField(managementPairingField, placeholder: "Paired Remote Management Pairing ID", id: "trove.target-config.management-pairing")
        configureTextField(managementTokenField, placeholder: "Paired Remote Management Token", id: "trove.target-config.management-token")
        managementTokenField.isSecureTextEntry = true
        managementTokenField.textContentType = .password
        managementTokenField.spellCheckingType = .no

        var clearTokCfg = UIButton.Configuration.plain()
        clearTokCfg.title = "Clear Saved Token"
        clearTokCfg.baseForegroundColor = .systemRed
        clearManagementTokenButton.configuration = clearTokCfg
        clearManagementTokenButton.accessibilityIdentifier = "trove.target-config.clear-token"
        clearManagementTokenButton.addTarget(self, action: #selector(handleClearManagementToken), for: .touchUpInside)

        let tokenRow = UIStackView(arrangedSubviews: [managementTokenField, clearManagementTokenButton])
        tokenRow.axis = .horizontal
        tokenRow.spacing = 8
        tokenRow.alignment = .center
        clearManagementTokenButton.setContentHuggingPriority(.required, for: .horizontal)

        contentStack.addArrangedSubview(managementNodeField)
        contentStack.addArrangedSubview(managementSockField)
        contentStack.addArrangedSubview(managementPairingField)
        contentStack.addArrangedSubview(tokenRow)

        localManagementSwitch.accessibilityIdentifier = "trove.target-config.local-mgmt-auth"
        remoteManagementSwitch.accessibilityIdentifier = "trove.target-config.remote-mgmt-auth"
        readOnlyCeilingSwitch.accessibilityIdentifier = "trove.target-config.read-only-ceiling"
        readOnlyCeilingSwitch.isEnabled = !launchRequiresReadOnly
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
        let saved = savedTarget
        let workspaceId = initialConfiguration?.workspaceId ?? saved?.workspaceId ?? "default"
        libraryRootField.text = initialConfiguration?.libraryRoot ?? saved?.libraryRoot
        platformSockField.text = initialConfiguration?.platformSock ?? saved?.platformSock
        remoteSyncNodeField.text = initialConfiguration?.remoteSyncNodeId ?? saved?.remoteSyncNodeId
        remoteSyncSockField.text = initialConfiguration?.remoteSyncPlatformSock ?? saved?.remoteSyncPlatformSock
        remoteSyncPairingField.text = initialConfiguration?.remoteSyncPairingId ?? saved?.remoteSyncPairingId
        managementNodeField.text = host?.targetStatus?.managementNodeId ?? initialConfiguration?.managementNodeId ?? saved?.managementNodeId
        managementSockField.text = initialConfiguration?.managementSock ?? saved?.managementSock
        managementPairingField.text = initialConfiguration?.managementPairingId ?? saved?.managementPairingId
        // P0-1: NEVER echo back any saved token in plaintext; show placeholder when configured!
        managementTokenField.text = nil
        clearManagementTokenRequested = false
        updateTokenPlaceholder(workspaceId: workspaceId)

        localManagementSwitch.isOn = host?.targetStatus?.localManagementAuthorized ?? initialConfiguration?.localManagementAuthorized ?? saved?.localManagementAuthorized ?? false
        remoteManagementSwitch.isOn = host?.targetStatus?.remoteManagementAuthorized ?? initialConfiguration?.remoteManagementAuthorized ?? saved?.remoteManagementAuthorized ?? false
        readOnlyCeilingSwitch.isOn = host?.targetStatus?.readOnlyCeiling ?? initialConfiguration?.readOnlyCeiling ?? saved?.readOnlyCeiling ?? false

        if let status = host?.targetStatus {
            applyTargetStatus(status, forceSwitches: true)
        } else {
            activeTargetLabel.text = "Library: \(libraryRootField.text ?? "Local Synced Library")"
        }
        if let conn = host?.connectionSnapshot {
            applyConnection(conn)
        }
    }

    private func updateTokenPlaceholder(workspaceId: String) {
        let hasStoredToken = !(currentManagementToken(workspaceId: workspaceId) ?? "").isEmpty
        if hasStoredToken && !clearManagementTokenRequested {
            managementTokenField.placeholder = "Configured (leave blank to keep)"
            clearManagementTokenButton.isHidden = false
        } else {
            managementTokenField.placeholder = "Paired Remote Management Token"
            clearManagementTokenButton.isHidden = true
        }
    }

    private func applyTargetStatus(_ status: TargetStatusSnapshot, forceSwitches: Bool = false) {
        activeTargetLabel.text = status.targetSummaryText
        if forceSwitches || !isApplyingChanges {
            localManagementSwitch.isOn = status.localManagementAuthorized
            remoteManagementSwitch.isOn = status.remoteManagementAuthorized
            readOnlyCeilingSwitch.isOn = launchRequiresReadOnly || status.readOnlyCeiling
        }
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

    @objc private func handleClearManagementToken() {
        guard canEditSettings else { return }
        clearManagementTokenRequested = true
        managementTokenField.text = nil
        let workspaceId = initialConfiguration?.workspaceId ?? TroveTargetProfile.load(defaults: defaults)?.workspaceId ?? "default"
        TroveTargetProfile.deleteManagementToken(workspaceId: workspaceId, secretStore: secretStore)
        updateTokenPlaceholder(workspaceId: workspaceId)
        statusFeedbackLabel.text = "Saved management token cleared."
        statusFeedbackLabel.textColor = .secondaryLabel
    }

    @objc private func handleApply() {
        Task { @MainActor in
            let succeeded = await applyChanges()
            if succeeded, presentingViewController != nil {
                dismiss(animated: true)
            }
        }
    }

    @objc private func handleDetachRemote() {
        Task { @MainActor in
            guard canEditSettings else { return }
            _ = await host?.detachRemoteSyncLibrary()
            remoteSyncNodeField.text = nil
            statusFeedbackLabel.text = "Remote sync peer detached; local library remains fully available."
            statusFeedbackLabel.textColor = .secondaryLabel
        }
    }

    @objc private func handlePollSync() {
        Task { @MainActor in
            guard canEditSettings else { return }
            let confirmed = await host?.pollRemoteWatermarks() ?? []
            statusFeedbackLabel.text = confirmed.isEmpty
                ? "Sync watermark checked (no newly confirmed commits)."
                : "Confirmed \(confirmed.count) commit(s) on remote sync peer."
            statusFeedbackLabel.textColor = .secondaryLabel
        }
    }
}
