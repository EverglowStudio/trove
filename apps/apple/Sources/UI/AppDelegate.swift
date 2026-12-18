import TroveFfiApple
import UIKit
#if targetEnvironment(macCatalyst)
import Darwin
#endif

/// Pure UIKit application entry point (retiring SwiftUI `@main struct TroveApp: App`).
/// On Mac Catalyst, replaces the default `.quit` menu command with cooperative `⌘Q` Quit Trove
/// that drains all active media stages, Rust UI sessions, and library handles before exiting.
@main
@MainActor
final class TroveAppDelegate: UIResponder, UIApplicationDelegate {
    private var isQuitting = false

    func application(
        _ application: UIApplication,
        didFinishLaunchingWithOptions launchOptions: [UIApplication.LaunchOptionsKey: Any]? = nil
    ) -> Bool {
        true
    }

    func application(
        _ application: UIApplication,
        configurationForConnecting connectingSceneSession: UISceneSession,
        options: UIScene.ConnectionOptions
    ) -> UISceneConfiguration {
        let config = UISceneConfiguration(name: "Default Configuration", sessionRole: connectingSceneSession.role)
        config.delegateClass = TroveSceneDelegate.self
        return config
    }

    #if targetEnvironment(macCatalyst)
    override func buildMenu(with builder: any UIMenuBuilder) {
        super.buildMenu(with: builder)
        guard builder.system == .main else { return }

        let quitCommand = UIKeyCommand(
            title: "Quit Trove",
            action: #selector(handleCooperativeQuit),
            input: "q",
            modifierFlags: .command
        )
        let quitMenu = UIMenu(
            title: "",
            identifier: UIMenu.Identifier("app.trove.cooperative-quit"),
            options: .displayInline,
            children: [quitCommand]
        )
        builder.replace(menu: .quit, with: quitMenu)
    }

    @objc private func handleCooperativeQuit() {
        Task { @MainActor in
            _ = await performCooperativeQuit(exitOnSuccess: true)
        }
    }
    #endif

    /// Cooperative shutdown drain across all connected scenes.
    /// When `exitOnSuccess` is true (Catalyst `⌘Q`), exits ONLY if every scene drains cleanly;
    /// otherwise cancels exit and surfaces an explicit error alert.
    func performCooperativeQuit(exitOnSuccess: Bool) async -> UiCloseReport {
        guard !isQuitting else {
            return UiCloseReport(clean: false, errors: ["Quit already in progress"])
        }
        isQuitting = true
        defer { isQuitting = false }

        var allErrors: [String] = []
        let delegates = UIApplication.shared.connectedScenes.compactMap { $0.delegate as? TroveSceneDelegate }
        for sceneDelegate in delegates {
            let report = await sceneDelegate.cooperativeCloseAll()
            if !report.clean {
                allErrors.append(contentsOf: report.errors)
            }
        }

        let combined = UiCloseReport(clean: allErrors.isEmpty, errors: allErrors)
        if combined.clean {
            #if targetEnvironment(macCatalyst)
            if exitOnSuccess {
                Darwin.exit(EXIT_SUCCESS)
            }
            #endif
        } else {
            let summary = combined.errors.joined(separator: "\n")
            delegates.first?.presentErrorAlert(
                title: "Unable to Quit Cleanly",
                message: "Trove cancelled quit because cleanup reported errors:\n\(summary)"
            )
        }
        return combined
    }
}
