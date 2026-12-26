#if os(tvOS)
import UIKit
import TroveFfiApple

@main
@MainActor
final class TroveTV: UIResponder, UIApplicationDelegate {
    var window: UIWindow?
    private var library: TroveLibrary?

    func application(_ application: UIApplication, didFinishLaunchingWithOptions options: [UIApplication.LaunchOptionsKey: Any]?) -> Bool {
        let window = UIWindow(frame: UIScreen.main.bounds)
        self.window = window
        let root = UIViewController()
        window.rootViewController = root
        window.makeKeyAndVisible()
        Task { await connect(root) }
        return true
    }

    private func connect(_ root: UIViewController) async {
        do {
            // tvOS can reclaim this working set. No pending local media downloads live here.
            let directory = try FileManager.default.url(for: .cachesDirectory, in: .userDomainMask,
                                                         appropriateFor: nil, create: true)
                .appendingPathComponent("Trove", isDirectory: true)
            let library: TroveLibrary
            let exists = FileManager.default.fileExists(atPath: directory.path)
            let empty = try !exists || FileManager.default.contentsOfDirectory(atPath: directory.path).isEmpty
            if !empty {
                library = try await TroveLibrary.openExisting(root: directory.path, workspaceId: "personal", location: .local)
            } else {
                library = try await TroveLibrary.initializeLocal(root: directory.path, workspaceId: "personal")
            }
            self.library = library
            let shelf = MediaSourcesController(browser: TroveMediaBrowser(library: library))
            window?.rootViewController = UINavigationController(rootViewController: shelf)
        } catch {
            let panel = UIAlertController(title: "Cannot open media library", message: nil, preferredStyle: .alert)
            panel.addAction(UIAlertAction(title: "Retry", style: .default) { [weak self] _ in
                Task { await self?.connect(root) }
            })
            root.present(panel, animated: true)
        }
    }
}
#endif
