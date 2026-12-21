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
        guard saved == nil, !arguments.contains(where: { $0.hasPrefix("-trove-") }) else {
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

    private func profile() throws -> TroveTargetProfile {
        func value(_ flag: String) throws -> String {
            let matches = arguments.indices.filter { arguments[$0] == flag }
            guard matches.count == 1, let index = matches.first, index + 1 < arguments.count else {
                throw CocoaError(.fileReadCorruptFile)
            }
            return arguments[index + 1]
        }
        let root = try value("--data-root")
        let workspace = try value("--workspace-id")
        guard label == Self.label, arguments.first?.hasSuffix("/trove-daemon") == true,
              arguments.contains("mount"), root.hasPrefix("/"), root != "/",
              !root.contains("\0"), !workspace.isEmpty, !workspace.hasPrefix("-"),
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
