import AVFoundation
import Foundation
import TroveFfiApple
import UIKit
import WeftMediaApple
import XCTest
@testable import Trove

@MainActor
final class AppleVideoContracts: XCTestCase {
    private var directory: URL?
    private var harness: Harness?

    override func tearDown() async throws {
        if let harness { try? await harness.close() }
        harness = nil
        if let directory { try FileManager.default.removeItem(at: directory) }
        directory = nil
    }

    private func fixture() async throws -> URL {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("m06-\(makeUUIDv7().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        self.directory = directory
        let url = directory.appendingPathComponent("changing.mp4")
        try await VideoFixture.write(to: url)
        return url
    }

    private func open() async throws -> Harness {
        let url = try await fixture()
        let value = try await Harness.open(url: url)
        harness = value
        try await eventually { value.session.snapshot().capabilities != nil }
        return value
    }

    func testRealOpenPlayPauseSeekRateEndedAndClose() async throws {
        let host = try await open()
        XCTAssertEqual(host.session.snapshot().capabilities?.backend, "libmpv")
        XCTAssertEqual(host.session.snapshot().capabilities?.output, "CAMetalLayer (ANGLE Metal)")
        XCTAssertNil(host.session.snapshot().budget.decoderScratchBytes)
        XCTAssertNil(host.session.snapshot().budget.gpuBytes)
        _ = try host.session.command(command: .play)
        try await eventually {
            let state = host.session.snapshot()
            return state.phase == .playing && (state.observedPositionUs ?? 0) > 300_000 && state.presentedReports > 0
        }
        _ = try host.session.command(command: .pause)
        try await eventually { host.session.snapshot().phase == .paused && host.session.snapshot().observedRate == 0 }
        let first = try host.session.command(command: .seek(positionUs: 2_000_000))
        let last = try host.session.command(command: .seek(positionUs: 700_000))
        XCTAssertGreaterThan(last.generation, first.generation)
        _ = try host.session.command(command: .setRate(rate: 2))
        try await eventually {
            let state = host.session.snapshot()
            return state.generation == last.generation && state.phase != .seeking
                && abs(Int64(state.observedPositionUs ?? 0) - 700_000) < 100_000
        }
        _ = try host.session.command(command: .play)
        try await eventually { host.session.snapshot().phase == .playing && host.session.snapshot().observedRate == 2 }
        try await eventually { host.session.snapshot().phase == .ended }
        try await host.close()
        XCTAssertEqual(host.session.snapshot().phase, .closed)
        XCTAssertNil(host.session.snapshot().closeResult?.firstError)
        XCTAssertEqual(host.session.snapshot().closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(host.session.snapshot().closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(host.session.snapshot().budget.resources, 0)
        XCTAssertEqual(host.session.snapshot().budget.inFlight, 0)
        XCTAssertEqual(host.session.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(host.session.snapshot().budget.decodedBytes, 0)
    }

    func testRapidSeekAndCloseCannotPublishOldFrames() async throws {
        let host = try await open()
        _ = try host.session.command(command: .play)
        try await eventually { host.session.snapshot().presentedReports > 0 }
        for position in [2_500_000, 200_000, 2_000_000, 500_000] {
            _ = try host.session.command(command: .seek(positionUs: UInt64(position)))
        }
        try await host.close()
        let state = host.session.snapshot()
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(host.session.snapshot(), state)
        XCTAssertEqual(state.phase, .closed)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
        XCTAssertNil(state.closeResult?.firstError)
        XCTAssertEqual(state.closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(state.closeResult?.omittedCleanupErrors, 0)
    }

    func testMPVBytesRetainRustBudgetThroughActualLastRelease() async throws {
        let url = try await fixture()
        let lengths: [UInt32] = [1, 2, 14, 15, 1024]
        for length in lengths {
            try await retainedBytes(url: url, length: length)
        }
    }

    private func retainedBytes(url: URL, length: UInt32) async throws {
        let session = try await TroveMediaSession.openFile(path: url.path)
        let bridge = TroveVideoBridge(session: session, onError: { _ in })
        let read = try bridge.read(generation: session.snapshot().generation, offset: 0, length: length)
        var data: VideoBytes? = try await read.value()
        XCTAssertEqual(data?.count, Int(length))
        XCTAssertEqual(session.snapshot().budget.resources, 2)
        XCTAssertEqual(session.snapshot().budget.inFlight, 0)
        let close = Task { try await session.close().requireSuccess() }
        try await eventually { session.snapshot().phase == .closing }
        XCTAssertNil(session.snapshot().closeResult)
        XCTAssertGreaterThan(session.snapshot().budget.compressedBytes, 0)
        data = nil
        try await eventually { session.snapshot().closeResult != nil }
        try await close.value
        XCTAssertEqual(session.snapshot().phase, .closed)
        XCTAssertNil(session.snapshot().closeResult?.firstError)
        XCTAssertEqual(session.snapshot().closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(session.snapshot().closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(session.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(session.snapshot().budget.decodedBytes, 0)
        XCTAssertEqual(session.snapshot().budget.inFlight, 0)
        XCTAssertEqual(session.snapshot().budget.resources, 0)
    }

    // Migrated from Weft's RangeContracts: real demux observations replace the
    // retired signature parser. The unchanged writer's MP4 is renamed to MKV;
    // the original Matroska input is copied, not converted.
    func testContainerObservationUsesBytesNotFilename() async throws {
        let written = try await fixture()
        let mp4 = written.deletingLastPathComponent().appendingPathComponent("actual-mp4.mkv")
        try FileManager.default.moveItem(at: written, to: mp4)
        try await assertContainer(url: mp4, expected: ["mov,mp4,m4a,3gp,3g2,mj2"])
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_MPV_EBML_CONTRACT_FILE"],
            "Central execution must supply the original pinned media fixture tracks.mkv; missing input is not a PASS.")
        let ebml = mp4.deletingLastPathComponent().appendingPathComponent("actual-matroska.mp4")
        try FileManager.default.copyItem(at: URL(fileURLWithPath: path), to: ebml)
        // mpv's native Matroska demuxer and its libavformat demuxer use different
        // symbolic names for this same container. Unknown/extension-derived
        // answers, including the deliberately wrong MP4 name, must fail.
        try await assertContainer(url: ebml, expected: ["mkv", "matroska", "matroska,webm"])
    }

    private func assertContainer(url: URL, expected: Set<String>) async throws {
        let host = try await Harness.open(url: url)
        harness = host
        try await eventually { host.session.snapshot().capabilities != nil }
        let state = host.session.snapshot()
        let capabilities = try XCTUnwrap(state.capabilities)
        XCTAssertEqual(capabilities.backend, "libmpv")
        XCTAssertEqual(capabilities.output, "CAMetalLayer (ANGLE Metal)")
        XCTAssertTrue(expected.contains(capabilities.container), "Unexpected observed container: \(capabilities.container)")
        XCTAssertNil(state.error)
        try await host.close()
        harness = nil
        let closed = host.session.snapshot()
        XCTAssertEqual(closed.source, state.source)
        XCTAssertEqual(closed.phase, .closed)
        XCTAssertNil(closed.closeResult?.firstError)
        XCTAssertEqual(closed.closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(closed.closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(closed.budget.resources, 0)
        XCTAssertEqual(closed.budget.inFlight, 0)
        XCTAssertEqual(closed.budget.compressedBytes, 0)
        XCTAssertEqual(closed.budget.decodedBytes, 0)
    }

    func testImageAndGenericSourcesDoNotRouteToVideo() {
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "/fixture.png")), .image)
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "/fixture.gif")), .image)
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "/fixture.bin")), .source)
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "/fixture.mkv")), .video)
    }

    func testChangedNativeVersionNeverPublishesBytes() async throws {
        let url = try await fixture()
        let session = try await TroveMediaSession.openFile(path: url.path)
        let bridge = TroveVideoBridge(session: session, onError: { _ in })
        let file = try FileHandle(forWritingTo: url)
        try file.seekToEnd()
        try file.write(contentsOf: Data([0]))
        try file.close()
        do {
            _ = try await bridge.read(generation: session.snapshot().generation, offset: 0, length: 16).value()
            XCTFail("Changed source produced bytes")
        } catch { XCTAssertEqual(error as? MediaError, .SourceChanged) }
        do { try await session.close().requireSuccess(); XCTFail("Close lost the source error") }
        catch { XCTAssertEqual(error as? MediaError, .SourceChanged) }
        XCTAssertEqual(session.snapshot().phase, .closed)
        XCTAssertEqual(session.snapshot().closeResult?.firstError, .SourceChanged)
        XCTAssertEqual(session.snapshot().closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(session.snapshot().closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(session.snapshot().budget.resources, 0)
        XCTAssertEqual(session.snapshot().budget.inFlight, 0)
        XCTAssertEqual(session.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(session.snapshot().budget.decodedBytes, 0)
    }

    func testCorruptMovieCannotBecomePlayingAndStillCloses() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("m06-\(makeUUIDv7().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        self.directory = directory
        let url = directory.appendingPathComponent("corrupt.mp4")
        try Data(repeating: 0x53, count: 4096).write(to: url)
        let host = try await Harness.open(url: url)
        harness = host
        try await eventually { [.unsupported, .failed].contains(host.session.snapshot().phase) }
        let failure = host.session.snapshot().error
        XCTAssertNil(host.session.snapshot().capabilities)
        XCTAssertEqual(host.session.snapshot().presentedReports, 0)
        do { try await host.close(); XCTAssertNil(failure, "Close lost the actual movie failure") }
        catch {
            XCTAssertNotNil(failure)
            XCTAssertEqual(error as? MediaError, failure)
        }
        XCTAssertEqual(host.session.snapshot().phase, .closed)
        XCTAssertEqual(host.session.snapshot().closeResult?.firstError, failure)
        XCTAssertEqual(host.session.snapshot().closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(host.session.snapshot().closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(host.session.snapshot().budget.resources, 0)
        XCTAssertEqual(host.session.snapshot().budget.inFlight, 0)
        XCTAssertEqual(host.session.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(host.session.snapshot().budget.decodedBytes, 0)
    }

    private func eventually(_ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for actual backend state")
                throw VideoFixture.FixtureError.timeout
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}

@MainActor
private final class Harness {
    let session: TroveMediaSession
    let bridge: TroveVideoBridge
    let backend: MPVVideoBackend
    let requests: UniFfiStream<BackendRequest>
    let window: UIWindow
    var reader: Task<Void, Never>?

    static func open(url: URL) async throws -> Harness {
        let session = try await TroveMediaSession.openFile(path: url.path)
        let bridge = TroveVideoBridge(session: session, onError: { error in XCTFail("Unexpected report failure: \(error)") })
        let backend = MPVVideoBackend(bridge: bridge)
        guard let scene = UIApplication.shared.connectedScenes.compactMap({ $0 as? UIWindowScene }).first else {
            try await session.close().requireSuccess()
            throw VideoFixture.FixtureError.missingWindow
        }
        let window = UIWindow(windowScene: scene)
        let controller = UIViewController()
        window.rootViewController = controller
        backend.layer.frame = CGRect(x: 0, y: 0, width: 320, height: 192)
        controller.view.layer.addSublayer(backend.layer)
        window.makeKeyAndVisible()
        let requests = try session.attachBackend()
        let harness = Harness(session: session, bridge: bridge, backend: backend, requests: requests, window: window)
        harness.reader = Task {
            do {
                for try await request in requests { backend.apply(try bridge.request(request)) }
            } catch { XCTFail("Backend stream failed: \(error)") }
        }
        return harness
    }

    private init(session: TroveMediaSession, bridge: TroveVideoBridge, backend: MPVVideoBackend,
                 requests: UniFfiStream<BackendRequest>, window: UIWindow) {
        self.session = session; self.bridge = bridge; self.backend = backend
        self.requests = requests; self.window = window
    }

    func close() async throws {
        let request = try session.command(command: .close)
        backend.apply(try bridge.request(request))
        await reader?.value
        let backendClose = await backend.waitUntilClosed()
        XCTAssertTrue(backendClose.result.drained)
        XCTAssertNil(backendClose.acknowledgementError)
        XCTAssertTrue(backendClose.acknowledged)
        guard backendClose.acknowledged else { throw SourceCloseIssue.incomplete }
        XCTAssertNil(backendClose.result.firstError)
        XCTAssertTrue(backendClose.result.cleanupErrors.isEmpty)
        XCTAssertEqual(backendClose.result.omittedCleanupErrors, 0)
        var failure: Error?
        do { try await session.close().requireSuccess() } catch { failure = error }
        do { try await requests.close() } catch { failure = failure ?? error }
        window.isHidden = true
        backend.layer.removeFromSuperlayer()
        window.rootViewController = nil
        if let failure { throw failure }
    }
}
