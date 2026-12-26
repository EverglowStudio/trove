#if TROVE_LIBERIKA && !os(tvOS)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

@MainActor
enum NativePlaybackFixture {
    static func episode() throws -> URL {
        let root = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_MEDIA_FIXTURES"])
        return URL(fileURLWithPath: root).appendingPathComponent("e1.mp4")
    }

    static func temporaryFile(_ name: String, run: (URL) async throws -> Void) async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: false)
        defer {
            do { try FileManager.default.removeItem(at: root) }
            catch { XCTFail("Could not remove test directory: \(error)") }
        }
        try await run(root.appendingPathComponent(name))
    }

    static func wait(_ session: TroveMediaSession, until predicate: (MediaState) -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while true {
            let state = session.snapshot()
            if predicate(state) { return }
            if let error = state.error, state.phase != .closing { throw error }
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out in \(state.phase), generation \(state.generation), position \(String(describing: state.observedPositionUs)), reports \(state.presentedReports)")
                throw MediaError.Backend
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    static func assertDrained(_ session: TroveMediaSession, _ result: MediaCloseResult,
                              failure: MediaError? = nil) {
        let state = session.snapshot()
        XCTAssertEqual(state.phase, .closed)
        XCTAssertEqual(state.closeResult, result)
        XCTAssertEqual(result.firstError, failure)
        XCTAssertTrue(result.cleanupErrors.isEmpty)
        XCTAssertEqual(result.omittedCleanupErrors, 0)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
    }

    static func withPlayer(_ url: URL, corrupt: Bool = false,
                           beforeMount: (TroveMediaSession) async throws -> Void = { _ in },
                           run: (TroveMediaSession) async throws -> Void) async throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        let controller = UIViewController()
        let surface = VideoSurface.SurfaceView()
        surface.frame = CGRect(x: 0, y: 0, width: 320, height: 180)
        controller.view.addSubview(surface)
        window.rootViewController = controller
        window.isHidden = false
        defer { window.isHidden = true; window.rootViewController = nil }

        let session = try await TroveMediaSession.openFile(path: url.path)
        let source = session.snapshot().source
        var owner: NativeVideoBackend?
        do {
            let route = try await session.selectReader(
                hint: MediaFileHint(name: url.lastPathComponent, mediaType: nil), explicitVideo: nil)
            XCTAssertEqual(route, .video)
            let backend = try await NativeVideoBackend.open(session: session, surface: surface) { error in
                // A failed probe closes the Rust pump before the next display tick.
                if corrupt, error as? MediaError == .Closed { return }
                XCTFail("Unexpected renderer error: \(error)")
            }
            owner = backend
            let muted = await backend.setAudio(muted: true, volume: 1)
            XCTAssertTrue(muted)
            try await beforeMount(session)
            backend.mount()
            XCTAssertTrue(surface.videoLayer === backend.layer)
            try await run(session)
            if !corrupt { XCTAssertTrue(surface.videoLayer === backend.layer) }
            let result = try await backend.close()
            XCTAssertNil(surface.videoLayer)
            XCTAssertEqual(session.snapshot().source, source)
            if corrupt {
                let failure = try XCTUnwrap(session.snapshot().error)
                XCTAssertTrue([MediaError.Backend, .Unsupported].contains(failure))
                assertDrained(session, result, failure: failure)
            } else {
                assertDrained(session, result)
            }
            let closed = session.snapshot()
            try await Task.sleep(for: .milliseconds(150))
            XCTAssertEqual(session.snapshot(), closed)
        } catch {
            if let owner { _ = try? await owner.close() }
            else { _ = try? await session.close() }
            throw error
        }
    }
}
#endif
