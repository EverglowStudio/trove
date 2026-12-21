#if targetEnvironment(macCatalyst)
import Foundation
import XCTest
@testable import Trove

@MainActor
final class MacMountTargetContracts: XCTestCase {
    private func install(_ url: URL, root: String, workspace: String, extra: [String] = []) throws {
        let command = ["/Applications/TroveDaemon.app/Contents/MacOS/trove-daemon",
                       "--data-root", root, "mount", "--workspace-id", workspace] + extra
        let data = try PropertyListSerialization.data(
            fromPropertyList: ["Label": MacMountTarget.label, "ProgramArguments": command],
            format: .xml, options: 0
        )
        try data.write(to: url)
    }

    func testInstalledMountUsesBothDaemonSocketsEvenWhenOffline() async throws {
        let agent = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: agent) }
        XCTAssertNil(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
        let root = agent.path + " data"
        try install(agent, root: root, workspace: "catalog-a")
        let profile = try XCTUnwrap(MacMountTarget.launchProfile(arguments: ["Trove"], saved: nil, agent: agent))
        let config = TroveLaunchConfiguration.fromProcessArguments(
            [], savedProfile: profile, secretStore: InMemorySecretStore()
        )
        XCTAssertEqual(config.workspaceId, "catalog-a")
        XCTAssertEqual(config.managementSock, root + "/management.sock")
        XCTAssertEqual(UiHostController.resolveBootstrapMode(configuration: config),
                       .connectDaemon(platformSock: root + "/platform.sock"))
        XCTAssertNil(config.libraryRoot)
        XCTAssertNil(config.fileGrantToken)
        XCTAssertNil(config.pairingId)
        XCTAssertFalse(config.autoCreateDefaultLocalLibrary)
        XCTAssertEqual(config.localManagementAuthorized, false)
        XCTAssertEqual(config.remoteManagementAuthorized, false)
    }

    func testInvalidMountDoesNotCreateLibraryOrOverrideExplicitTargets() async throws {
        let agent = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: agent) }
        try Data("invalid".utf8).write(to: agent)
        XCTAssertThrowsError(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
        let saved = TroveTargetProfile(workspaceId: "chosen", libraryRoot: "/chosen", readOnlyCeiling: true)
        XCTAssertEqual(try MacMountTarget.launchProfile(arguments: [], saved: saved, agent: agent), saved)
        XCTAssertNil(try MacMountTarget.launchProfile(arguments: ["-trove-store-dir", "/test"], saved: nil, agent: agent))
        for (root, workspace, extra) in [
            ("relative", "catalog", []), ("/a", "../unsafe", []), ("/a", "w", ["--data-root", "/b"]),
        ] {
            try install(agent, root: root, workspace: workspace, extra: extra)
            XCTAssertThrowsError(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
        }
    }
}
#endif
