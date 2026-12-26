#if !os(tvOS)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

@MainActor
final class NativeVideoContracts: XCTestCase {
    func testOmittedCleanupErrorsBlockTransition() {
        let incomplete = MediaCloseResult(firstError: nil, cleanupErrors: [], omittedCleanupErrors: 1)
        XCTAssertThrowsError(try incomplete.requireSuccess())
    }

    func testLocalFilesPresentAndDrainOnOnePaneSurface() async throws {
        guard let directory = ProcessInfo.processInfo.environment["TROVE_MEDIA_FIXTURES"] else {
            throw XCTSkip("Requires the two generated media fixtures in TROVE_MEDIA_FIXTURES")
        }
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        let root = UIViewController()
        let surface = VideoSurface.SurfaceView()
        surface.frame = CGRect(x: 0, y: 0, width: 320, height: 180)
        root.view.addSubview(surface)
        window.rootViewController = root
        window.isHidden = false
        defer { window.isHidden = true; window.rootViewController = nil }

        for name in ["e1.mp4", "e2.mp4"] {
            let url = URL(fileURLWithPath: directory).appendingPathComponent(name)
            let session = try await TroveMediaSession.openFile(path: url.path)
            do {
                let route = try await session.selectReader(
                    hint: MediaFileHint(name: name, mediaType: nil), explicitVideo: nil)
                guard case .video = route else { throw MediaError.Unsupported }
                let backend = try await NativeVideoBackend.open(session: session, surface: surface) { error in
                    XCTFail("Unexpected renderer error: \(error)")
                }
                await backend.setAudio(muted: true, volume: 0.5)
                backend.mount()
                XCTAssertTrue(surface.videoLayer === backend.layer)
                try backend.command(.play)
                let deadline = ContinuousClock.now + .seconds(10)
                while session.snapshot().presentedReports == 0 {
                    if let error = session.snapshot().error { throw error }
                    guard ContinuousClock.now < deadline else { throw MediaError.Backend }
                    try await Task.sleep(for: .milliseconds(20))
                }
                XCTAssertEqual(session.snapshot().capabilities?.backend, "liberika")
                try backend.command(.pause)
                try backend.command(.seek(positionUs: 100_000))
                let report = try await backend.close()
                try report.requireSuccess()
                let repeated = try await backend.close()
                XCTAssertEqual(repeated, report)
                XCTAssertThrowsError(try backend.command(.play))
                let changed = await backend.setAudio(muted: false, volume: 1)
                XCTAssertFalse(changed)
                backend.mount()
                XCTAssertNil(surface.videoLayer)
                let final = session.snapshot()
                XCTAssertEqual(final.phase, .closed)
                XCTAssertEqual(final.budget.inFlight, 0)
                XCTAssertEqual(final.budget.resources, 0)
            } catch {
                _ = try? await session.close()
                throw error
            }
        }
    }
}
#endif
