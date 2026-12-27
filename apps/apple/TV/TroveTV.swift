#if os(tvOS)
import UIKit
import TroveFfiApple

@main
@MainActor
final class TroveTV: UIResponder, UIApplicationDelegate {
    var window: UIWindow?
    private weak var shelf: MediaSourcesController?

    private var directoryTask: UIBackgroundTaskIdentifier = .invalid

    func applicationDidEnterBackground(_ application: UIApplication) {
        guard let drain = shelf?.stopDirectoryWatch(), directoryTask == .invalid else { return }
        let id = application.beginBackgroundTask(withName: "trove-directory-drain") { [weak self] in
            self?.endDirectoryTask()
        }
        directoryTask = id
        Task { @MainActor [weak self] in
            await drain.value
            if self?.directoryTask == id { self?.endDirectoryTask() }
        }
    }

    private func endDirectoryTask() {
        guard directoryTask != .invalid else { return }
        let id = directoryTask
        directoryTask = .invalid
        UIApplication.shared.endBackgroundTask(id)
    }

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
                library = try await TroveLibrary.openExisting(root: directory.path, workspaceId: "default", location: .local)
            } else {
                library = try await TroveLibrary.initializeLocal(root: directory.path, workspaceId: "default")
            }
            let shelf = MediaSourcesController(library: library)
            self.shelf = shelf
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
