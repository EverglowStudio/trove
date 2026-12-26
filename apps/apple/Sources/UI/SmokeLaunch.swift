#if TROVE_UI_SMOKE
import Foundation

struct SmokeLaunch {
    let root: URL
    let workspace: String
    let launch: Int

    private var libraryRoot: URL { root.appendingPathComponent("library") }

    func canOpenExisting(libraryPath: String?, workspaceId: String) -> Bool {
        guard libraryPath == libraryRoot.path, workspaceId == workspace,
              let database = try? libraryRoot.appendingPathComponent("library.sqlite")
                  .resourceValues(forKeys: [.isRegularFileKey, .fileSizeKey])
        else { return false }
        return database.isRegularFile == true && (database.fileSize ?? 0) > 0
    }

    var arguments: [String] {
        [
            "-trove-library-root", libraryRoot.path,
            "-trove-store-dir", root.appendingPathComponent("store").path,
            "-trove-cache-root", root.appendingPathComponent("cache").path,
            "-trove-workspace", workspace,
            "-trove-smoke-launch", String(launch),
        ]
    }

    // Reject incomplete launches before any mount, saved profile or default library resolution.
    static let current: SmokeLaunch? = {
        let argv = ProcessInfo.processInfo.arguments
        guard Bundle.main.bundleIdentifier == "studio.everglow.trove.ui-smoke",
              let start = argv.firstIndex(of: "-trove-library-root"), argv.count >= start + 10,
              argv[start + 1].hasPrefix("/"), let number = Int(argv[start + 9]), (1...2).contains(number)
        else { return nil }
        let root = URL(fileURLWithPath: argv[start + 1]).deletingLastPathComponent()
        let run = SmokeLaunch(root: root, workspace: argv[start + 7], launch: number)
        guard run.workspace.hasPrefix("ui-smoke-"), Array(argv[start..<(start + 10)]) == run.arguments,
              let data = try? Data(contentsOf: root.appendingPathComponent("plan.json")),
              let plan = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              plan["platform"] as? String == "mac", plan["workspace_id"] as? String == run.workspace,
              plan["scenario"] as? String == "search_and_rate",
              FileManager.default.fileExists(atPath: root.appendingPathComponent("fixture.json").path)
        else { return nil }
        run.save("started", [:])
        return run
    }()

    func file(_ name: String) -> URL {
        root.appendingPathComponent("mac-\(launch)-\(name).json")
    }

    func save(_ name: String, _ values: [String: Any]) {
        var record = values
        record["pid"] = ProcessInfo.processInfo.processIdentifier
        do {
            try JSONSerialization.data(withJSONObject: record).write(to: file(name), options: .atomic)
        } catch {
            NSLog("Smoke observation write failed: %@", name)
        }
    }
}
#endif
