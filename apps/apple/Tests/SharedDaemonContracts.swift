#if targetEnvironment(macCatalyst)
import CryptoKit
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// A coordinator supplies a fixed item and a digest independently read from
/// the same file. Never write an item, publish a mount or print library data.
@MainActor
final class SharedDaemonContracts: XCTestCase {
    private struct Fixture: Decodable {
        let platformSock: String
        let workspaceId: String
        let itemId: String
        let hash: String
        let size: UInt64
        let mediaType: String
        let prefixSha256: String
    }

    private func waitForHost(_ scene: TroveSceneDelegate, replacing old: UiHostController? = nil) async throws -> UiHostController {
        let deadline = ContinuousClock.now + .seconds(45)
        while ContinuousClock.now < deadline {
            if let host = scene.hostController, host !== old,
               scene.workspaceRootController?.viewIfLoaded?.window?.isKeyWindow == true {
                return host
            }
            try Task.checkCancellation()
            await Task.yield()
        }
        throw Failure.launch
    }

    private enum Failure: Error { case launch, target, content }

    private func check(_ host: UiHostController, fixture: Fixture) async throws {
        guard let config = host.launchConfiguration, config.workspaceId == fixture.workspaceId,
              config.platformSock == fixture.platformSock, config.pairingId == nil,
              config.fileGrantToken == nil, config.libraryRoot == nil,
              config.readOnlyCeiling, host.isReadOnlyEnforced, let library = host.library
        else { throw Failure.target }
        XCTAssertFalse(host.viewsCatalog.builtin.isEmpty)
        XCTAssertNil(host.lastErrorMessage)
        let selected = try await library.openMediaTarget(target: LibraryMediaOpenTarget(
            itemId: fixture.itemId, entryId: fixture.itemId, displayName: "Read-only comparison",
            expectedHash: fixture.hash, expectedSize: fixture.size, mediaType: fixture.mediaType
        ))
        do {
            let session = selected.media()
            let state = session.snapshot()
            guard state.source.identity == .cas(hash: fixture.hash), state.source.size == fixture.size,
                  selected.info().representation == .original, fixture.size > 0 else { throw Failure.content }
            let length = UInt32(min(256 * 1024, fixture.size))
            let read = try session.readAt(generation: state.generation, offset: 0, length: length, priority: .visible)
            let buffer = try await read.wait()
            var bytes = Data(count: Int(buffer.length()))
            try buffer.copyInto(destination: &bytes)
            guard bytes.count == Int(length),
                  SHA256.hash(data: bytes).map({ String(format: "%02x", $0) }).joined() == fixture.prefixSha256
            else { throw Failure.content }
        } catch {
            try await selected.close()
            throw error
        }
        try await selected.close()
    }

    func testFixedFileBeforeAndAfterLocalReconnect() async throws {
        let process = ProcessInfo.processInfo
        guard let path = process.environment["TROVE_SHARED_READ_MANIFEST"] else {
            throw XCTSkip("Requires an independently verified file and an isolated client")
        }
        let fixture = try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
        guard process.arguments.contains("-trove-read-only"),
              process.arguments.contains("-trove-store-dir"),
              process.arguments.contains("-trove-cache-root") else { throw Failure.target }
        let window = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let scene = try XCTUnwrap(window.delegate as? TroveSceneDelegate)
        do {
            let first = try await waitForHost(scene)
            try await check(first, fixture: fixture)
            let reconnect = try XCTUnwrap(first.onReconnectLocalService)
            reconnect()
            let reopened = try await waitForHost(scene, replacing: first)
            XCTAssertTrue(first.isClosed)
            try await check(reopened, fixture: fixture)
        } catch {
            _ = await scene.cooperativeCloseAll()
            throw error
        }
        let report = await scene.cooperativeCloseAll()
        XCTAssertTrue(report.clean)
    }
}
#endif
