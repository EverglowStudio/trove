#if targetEnvironment(macCatalyst)
import Foundation
import XCTest
@testable import Trove

@MainActor
final class MacMountTargetContracts: XCTestCase {
    private func install(_ url: URL, root: String, workspace: String, extra: [String] = []) throws {
        try install(url, options: ["--data-root", root, "mount", "--workspace-id", workspace] + extra)
    }

    private func install(_ url: URL, options: [String]) throws {
        let command = ["/Applications/TroveDaemon.app/Contents/MacOS/trove-daemon"] + options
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
        for command in ["mount", "mount-init"] {
            try install(agent, options: [
                "--data-root", root, "--log-filter", "info", "--cas-root=/cas",
                command, "--workspace-id", "catalog-a", "--keep-serving-after-detach",
                "--root-item-id", "11111111-1111-4111-8111-111111111111",
                "--mount-id", "22222222-2222-4222-8222-222222222222",
                "--mount-path", "/private-unused-mount", "--volume-name", "Trove", "--uid", "501", "--gid", "20",
            ])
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
    }

    func testMountAcceptsBothArgumentFormsAndRejectsAmbiguity() async throws {
        let agent = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: agent) }
        for root in [["--data-root=/a=b"], ["--data-root", "/a=b"]] {
            for workspace in [["--workspace-id=catalog"], ["--workspace-id", "catalog"]] {
                try install(agent, options: root + ["mount"] + workspace)
                let profile = try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent)
                XCTAssertEqual(profile?.platformSock, "/a=b/platform.sock")
                XCTAssertEqual(profile?.managementSock, "/a=b/management.sock")
                XCTAssertEqual(profile?.workspaceId, "catalog")
            }
        }
        for extra in [["--data-root=/a"], ["--workspace-id=other"], ["--workspace-id", "catalog"]] {
            try install(agent, options: ["--data-root", "/a", "mount", "--workspace-id=catalog"] + extra)
            XCTAssertThrowsError(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
        }
        for command in ["mount", "mount-init"] {
            for options in [["--data-root=/a", "run", "--workspace-id", command],
                            ["--data-root=/a", "--log-filter", command, "run", "--workspace-id=catalog"],
                            ["--data-root=/a", "--workspace-id", command],
                            [command, "--data-root=/a", "--workspace-id=catalog"]] {
                try install(agent, options: options)
                XCTAssertThrowsError(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
            }
        }
        for options in [["--data-root=", "mount", "--workspace-id=catalog"],
                        ["--data-root=/a", "mount", "--workspace-id="],
                        ["--data-root=/a", "mount", "--workspace-id", "--view"]] {
            try install(agent, options: options)
            XCTAssertThrowsError(try MacMountTarget.launchProfile(arguments: [], saved: nil, agent: agent))
        }
    }

    func testExplicitLibraryIsolatedFromSavedMountButRetainsRestrictions() async throws {
        let agent = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        let saved = TroveTargetProfile(
            workspaceId: "daily", platformSock: "/daily/platform.sock", pairingId: "pair",
            remoteSyncNodeId: "node", remoteSyncPlatformSock: "/daily/sync", remoteSyncPairingId: "sync",
            managementNodeId: "exec", managementSock: "/daily/management.sock", managementPairingId: "mgmt",
            localManagementAuthorized: true, remoteManagementAuthorized: false, readOnlyCeiling: true
        )
        let secrets = InMemorySecretStore()
        for workspace in ["default", "daily"] {
            TroveTargetProfile.saveManagementToken("test", workspaceId: workspace, secretStore: secrets)
        }
        func resolve(_ arguments: [String]) throws -> TroveLaunchConfiguration {
            let profile = try MacMountTarget.launchProfile(arguments: arguments, saved: saved, agent: agent)
            return .fromProcessArguments(arguments, savedProfile: profile, secretStore: secrets)
        }
        let restored = try resolve([])
        XCTAssertEqual(restored.platformSock, saved.platformSock)
        XCTAssertEqual(restored.workspaceId, "daily")
        XCTAssertEqual(restored.managementToken, "test")
        XCTAssertEqual(restored.localManagementAuthorized, true)
        XCTAssertTrue(restored.readOnlyCeiling)
        XCTAssertEqual(try resolve(["-trove-read-only"]), restored)
        let config = try resolve(["-trove-library-root", agent.path])
        XCTAssertTrue(config.hasExplicitTarget)
        XCTAssertEqual(UiHostController.resolveBootstrapMode(configuration: config), .initializeLocal(root: agent.path))
        XCTAssertEqual(config.workspaceId, "default")
        XCTAssertNotEqual(config.storeDir, restored.storeDir)
        XCTAssertNil(config.platformSock)
        XCTAssertNil(config.managementSock)
        XCTAssertNil(config.managementToken)
        XCTAssertNil(config.managementNodeId)
        XCTAssertNil(config.managementPairingId)
        XCTAssertNil(config.pairingId)
        XCTAssertNil(config.remoteSyncNodeId)
        XCTAssertNil(config.remoteSyncPlatformSock)
        XCTAssertNil(config.remoteSyncPairingId)
        XCTAssertTrue(config.readOnlyCeiling)
        XCTAssertEqual(config.localManagementAuthorized, false)
        XCTAssertEqual(config.remoteManagementAuthorized, false)
        let explicit = try resolve(["-trove-library-root=/other", "-trove-workspace", "daily",
                                    "-trove-store-dir", "/store", "-trove-management-token", "explicit"])
        XCTAssertEqual(explicit.libraryRoot, "/other")
        XCTAssertEqual(explicit.workspaceId, "daily")
        XCTAssertEqual(explicit.storeDir, "/store")
        XCTAssertEqual(explicit.managementToken, "explicit")
        XCTAssertEqual(explicit.remoteManagementAuthorized, false)
        XCTAssertTrue(explicit.readOnlyCeiling)
        let daemon = try resolve(["-trove-platform-sock=/other.sock", "-trove-management-sock", "/other.mgmt"])
        XCTAssertEqual(daemon.platformSock, "/other.sock")
        XCTAssertEqual(daemon.managementSock, "/other.mgmt")
        XCTAssertNil(daemon.managementToken)
        XCTAssertNil(daemon.pairingId)
        XCTAssertTrue(daemon.readOnlyCeiling)
        XCTAssertEqual(daemon.localManagementAuthorized, false)
        XCTAssertEqual(daemon.remoteManagementAuthorized, false)
        for arguments in [["-trove-library-root", "/a", "-trove-platform-sock=/socket"],
                          ["-trove-workspace", "daily", "-trove-workspace=other"],
                          ["-trove-library-root=/a", "-trove-library-root", "/a"],
                          ["-trove-library-root"], ["-trove-library-root="]] {
            XCTAssertThrowsError(try resolve(arguments))
        }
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
