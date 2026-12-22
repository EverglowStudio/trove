#if targetEnvironment(macCatalyst)
import Foundation

/// The per-user LaunchAgent is the mount's source of truth. Do not probe SQLite
/// or infer that a missing socket means the user wants a new library.
struct MacMountTarget: Decodable {
    static let label = "com.everglowstudio.trove.filestore-mount"
    static var installedURL: URL {
        URL(fileURLWithPath: NSHomeDirectory(), isDirectory: true)
            .appendingPathComponent("Library/LaunchAgents/\(label).plist")
    }

    private let label: String
    private let arguments: [String]
    private enum CodingKeys: String, CodingKey {
        case label = "Label"
        case arguments = "ProgramArguments"
    }

    static func launchProfile(
        arguments: [String], saved: TroveTargetProfile?, agent: URL = installedURL
    ) throws -> TroveTargetProfile? {
        let root = try value("-trove-library-root", in: arguments)
        let socket = try value("-trove-platform-sock", in: arguments)
        guard root == nil || socket == nil else { throw CocoaError(.fileReadCorruptFile) }
        let flags = arguments.filter { $0.hasPrefix("-trove-") }.map { $0.prefix { $0 != "=" } }
        guard Set(flags).count == flags.count else { throw CocoaError(.fileReadCorruptFile) }
        // Keep the saved ceiling for launch resolution, even for an explicit target.
        guard saved == nil, flags.isEmpty else {
            return saved
        }
        let data: Data
        do {
            data = try Data(contentsOf: agent)
        } catch CocoaError.fileReadNoSuchFile {
            return nil
        }
        return try PropertyListDecoder().decode(Self.self, from: data).profile()
    }

    private static func value(_ flag: String, in arguments: [String]) throws -> String? {
        var result: String?
        for (index, argument) in arguments.enumerated() {
            guard argument == flag || argument.hasPrefix(flag + "=") else { continue }
            guard result == nil else { throw CocoaError(.fileReadCorruptFile) }
            let value: String
            if argument == flag {
                guard index + 1 < arguments.count else { throw CocoaError(.fileReadCorruptFile) }
                value = arguments[index + 1]
            } else {
                value = String(argument.dropFirst(flag.count + 1))
            }
            guard !value.hasPrefix("-"), !value.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            else { throw CocoaError(.fileReadCorruptFile) }
            result = value
        }
        return result
    }

    private var hasMountCommand: Bool {
        // All top-level daemon options take a value, which may itself be a command name.
        var tokens = arguments.dropFirst().makeIterator()
        var hasRoot = false
        while let token = tokens.next() {
            if token == "mount" || token == "mount-init" { return hasRoot }
            switch token.prefix(while: { $0 != "=" }) {
            case "--data-root": hasRoot = true
            case "--cas-root", "--progress-file", "--staging-bytes", "--log-filter": break
            default: return false
            }
            if !token.contains("=") {
                guard let value = tokens.next(), !value.hasPrefix("-"), !value.isEmpty else { return false }
            }
        }
        return false
    }

    private func profile() throws -> TroveTargetProfile {
        guard let root = try Self.value("--data-root", in: arguments),
              let workspace = try Self.value("--workspace-id", in: arguments),
              label == Self.label, arguments.first?.hasSuffix("/trove-daemon") == true,
              hasMountCommand, root.hasPrefix("/"), root != "/",
              !root.contains("\0"),
              !workspace.contains("/"), !workspace.contains("\0"),
              workspace.trimmingCharacters(in: .whitespacesAndNewlines) == workspace
        else { throw CocoaError(.fileReadCorruptFile) }
        let directory = URL(fileURLWithPath: root, isDirectory: true)
        return TroveTargetProfile(
            workspaceId: workspace,
            platformSock: directory.appendingPathComponent("platform.sock").path,
            managementSock: directory.appendingPathComponent("management.sock").path
        )
    }
}
#endif
