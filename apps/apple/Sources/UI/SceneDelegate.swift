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

    func scene(
        _ scene: UIScene,
        willConnectTo session: UISceneSession,
        options connectionOptions: UIScene.ConnectionOptions
    ) {
        guard let windowScene = scene as? UIWindowScene else { return }
        let window = UIWindow(windowScene: windowScene)
        self.window = window

        let config = TroveLaunchConfiguration.fromProcessArguments()
        if config.platformSock != nil || config.libraryRoot != nil {
            let loading = TroveLaunchStatusViewController(
                statusText: "Connecting to Trove…",
                onOpenStandalone: { [weak self] in self?.mountStandaloneMediaHost() }
            )
            window.rootViewController = loading
            window.makeKeyAndVisible()

            launchTask = Task { @MainActor [weak self] in
                guard let self else { return }
                do {
                    let host: UiHostController
                    if config.platformSock != nil {
                        host = try await UiHostController.connectDaemon(configuration: config)
                    } else {
                        host = try await UiHostController.openExisting(configuration: config)
                    }
                    self.attachHostController(host)
                } catch {
                    loading.showError("Failed to connect: \(error.localizedDescription)")
                }
            }
        } else {
            let landing = TroveLaunchStatusViewController(
                statusText: "Trove Unified Workspace (No daemon socket configured)",
                onOpenStandalone: { [weak self] in self?.mountStandaloneMediaHost() }
            )
            window.rootViewController = landing
            window.makeKeyAndVisible()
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

/// Lightweight pure UIKit startup / disconnected landing screen.
@MainActor
final class TroveLaunchStatusViewController: UIViewController {
    private let statusLabel = UILabel()
    private let detailLabel = UILabel()
    private let standaloneButton = UIButton(type: .system)
    private let onOpenStandalone: () -> Void

    init(statusText: String, onOpenStandalone: @escaping () -> Void) {
        self.onOpenStandalone = onOpenStandalone
        super.init(nibName: nil, bundle: nil)
        statusLabel.text = statusText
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
        detailLabel.text = "Pass -trove-platform-sock or -trove-library-root to open a workspace, or inspect standalone local media."

        var config = UIButton.Configuration.filled()
        config.title = "Open Standalone Media"
        standaloneButton.configuration = config
        standaloneButton.accessibilityIdentifier = "trove.launch.open-standalone"
        standaloneButton.addTarget(self, action: #selector(handleStandalone), for: .touchUpInside)

        let stack = UIStackView(arrangedSubviews: [statusLabel, detailLabel, standaloneButton])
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
        statusLabel.text = "Connection Unavailable"
        detailLabel.text = message
        detailLabel.textColor = .systemRed
    }

    @objc private func handleStandalone() {
        onOpenStandalone()
    }
}
