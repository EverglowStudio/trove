import Foundation
import QuartzCore
import TroveFfiApple
import UIKit
import WeftMediaApple
import XCTest
@testable import Trove

/// Hold delivery, not Rust commands: the real session advances while the real
/// MPV adapter still owns the previous request. No backend event or
/// read error is fabricated, and no production scheduling hook is required.
@MainActor
final class AppleVideoInterleavingContracts: XCTestCase {
    private var directory: URL?
    private var host: InterleavingHost?

    override func tearDown() async throws {
        if let host { try? await host.close() }
        host = nil
        if let directory { try FileManager.default.removeItem(at: directory) }
        directory = nil
    }

    private func open(holdLoadingRead: Bool = false) async throws -> InterleavingHost {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("m06-interleaving-\(makeUUIDv7().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        self.directory = directory
        let url = directory.appendingPathComponent("changing.mp4")
        try await VideoFixture.write(to: url)
        let host = try await InterleavingHost.open(url: url, holdLoadingRead: holdLoadingRead)
        self.host = host
        return host
    }

    func testCompletedSeekIsAcknowledgedAfterStaleSequenceDelivery() async throws {
        let host = try await open()
        try await eventually { host.session.snapshot().capabilities != nil }
        let session = host.session
        let source = session.snapshot().source
        let backend = host.backend
        let layer = backend.layer
        host.holdDelivery = true
        let seek = try host.session.command(command: .seek(positionUs: 900_000))
        var next: BackendRequest?
        host.bridge.beforeSeeked = { request in
            XCTAssertEqual(request.sequence, seek.sequence)
            // This hook runs only after MPV's actual PLAYBACK_RESTART and position. Advance
            // Rust synchronously before forwarding that completion, while the
            // request stream's S+1 delivery remains held.
            next = try host.session.command(command: .setRate(rate: 2))
            XCTAssertEqual(host.delivered?.sequence, seek.sequence)
        }
        try await eventually { host.pending?.sequence == seek.sequence }
        try host.deliverPending()
        try await eventually { host.bridge.rejectedSeeks.contains { $0.sequence == seek.sequence } }
        let newer = try XCTUnwrap(next)
        XCTAssertEqual(newer.generation, seek.generation)
        XCTAssertGreaterThan(newer.sequence, seek.sequence)
        XCTAssertEqual(host.bridge.rejectedSeeks.last?.failure, .stale)
        XCTAssertEqual(host.delivered?.sequence, seek.sequence)
        XCTAssertEqual(host.session.snapshot().phase, .seeking)
        try await eventually { host.pending?.sequence == newer.sequence }
        try host.resumeDelivery()
        try await eventually {
            host.bridge.acceptedSeeks.contains { $0.sequence == newer.sequence }
                && host.session.snapshot().phase != .seeking
        }
        let accepted = try XCTUnwrap(host.bridge.acceptedSeeks.last)
        let rejected = try XCTUnwrap(host.bridge.rejectedSeeks.last)
        XCTAssertEqual(accepted.position, rejected.position)
        XCTAssertLessThan(abs(Int64(accepted.position) - 900_000), 100_000)
        try await continueAndClose(host, session: session, source: source, backend: backend, layer: layer)
    }

    func testStaleReadBeforeSeekDeliveryKeepsThePinnedSourceUsable() async throws {
        try await invalidatedLoadingRead(command: .seek(positionUs: 800_000), cancelWaiter: false)
    }

    func testCancelledReadBeforeTrackDeliveryKeepsThePinnedSourceUsable() async throws {
        try await invalidatedLoadingRead(command: .selectTrack(kind: .subtitle, id: nil), cancelWaiter: true)
    }

    private func invalidatedLoadingRead(command: MediaCommand, cancelWaiter: Bool) async throws {
        let host = try await open(holdLoadingRead: true)
        try await eventually { host.bridge.heldRead?.entered == true }
        let held = try XCTUnwrap(host.bridge.heldRead)
        let previous = try XCTUnwrap(host.delivered)
        let session = host.session
        let source = session.snapshot().source
        let backend = host.backend
        let layer = backend.layer
        XCTAssertNil(host.session.snapshot().capabilities)
        // Let the admitted native I/O finish while its FFI waiter remains held.
        // This makes the uncancelled wait deterministically fail with Stale,
        // rather than racing NativeFileSource's earlier cancellation check.
        try await eventually { host.session.snapshot().budget.inFlight == 0 }
        XCTAssertGreaterThan(host.session.snapshot().budget.resources, 0)
        host.holdDelivery = true
        let newer = try host.session.command(command: command)
        XCTAssertGreaterThan(newer.generation, previous.generation)
        XCTAssertEqual(host.session.snapshot().generation, newer.generation)
        try await eventually { host.pending?.sequence == newer.sequence }
        XCTAssertEqual(host.delivered?.sequence, previous.sequence)
        // Both outcomes come from the actual FFI handle. Without cancel(), the
        // retained old-generation read fails its Rust current-generation check.
        // With cancel(), the real one-shot waiter returns Cancelled instead.
        host.bridge.releaseLoadingReads(cancelWaiter: cancelWaiter)
        try await eventually { held.failure != nil }
        XCTAssertEqual(held.failure, cancelWaiter ? .cancelled : .stale)
        XCTAssertEqual(host.delivered?.sequence, previous.sequence)
        XCTAssertNotEqual(host.session.snapshot().phase, .failed)
        XCTAssertNil(host.session.snapshot().error)
        XCTAssertTrue(host.bridge.nativeFailures.isEmpty)
        try host.resumeDelivery()
        try await eventually {
            host.session.snapshot().capabilities != nil && host.session.snapshot().phase != .seeking
        }
        XCTAssertEqual(host.session.snapshot().generation, newer.generation)
        XCTAssertEqual(host.session.snapshot().capabilities?.backend, "libmpv")
        XCTAssertTrue(host.bridge.readGenerations.contains(newer.generation))
        XCTAssertNil(host.session.snapshot().error)
        XCTAssertTrue(host.bridge.nativeFailures.isEmpty)
        try await continueAndClose(host, session: session, source: source, backend: backend, layer: layer)
    }

    private func continueAndClose(_ host: InterleavingHost, session: TroveMediaSession,
                                  source: SourceDescriptor, backend: MPVVideoBackend, layer: CAMetalLayer) async throws {
        let track = try host.session.command(command: .selectTrack(kind: .subtitle, id: nil))
        try await eventually { host.bridge.acceptedTracks.contains(track.sequence) }
        XCTAssertNil(host.session.snapshot().observedSubtitleTrack)
        let seek = try host.session.command(command: .seek(positionUs: 300_000))
        try await eventually {
            host.bridge.acceptedSeeks.contains { $0.sequence == seek.sequence }
                && host.session.snapshot().phase != .seeking
        }
        XCTAssertLessThan(abs(Int64(host.session.snapshot().observedPositionUs ?? 0) - 300_000), 100_000)
        _ = try host.session.command(command: .play)
        try await eventually {
            let state = host.session.snapshot()
            return state.phase == .playing && (state.observedPositionUs ?? 0) > 400_000 && state.presentedReports > 0
                && host.bridge.frameGenerations.contains(seek.generation)
        }
        // MPV retires the old stream cookie and reloads on generation changes.
        // The supported identity is the same backend/layer and pinned Rust
        // session/source, with real reads and frames from the new generation.
        XCTAssertTrue(host.session === session)
        XCTAssertEqual(host.session.snapshot().source, source)
        XCTAssertTrue(host.backend === backend)
        XCTAssertTrue(host.backend.layer === layer)
        XCTAssertEqual(host.session.snapshot().capabilities?.backend, "libmpv")
        XCTAssertEqual(host.session.snapshot().capabilities?.output, "CAMetalLayer (ANGLE Metal)")
        XCTAssertTrue(host.bridge.readGenerations.contains(seek.generation))
        XCTAssertNil(host.session.snapshot().error)
        XCTAssertTrue(host.bridge.nativeFailures.isEmpty)
        try await host.close()
        let state = host.session.snapshot()
        XCTAssertEqual(state.phase, .closed)
        XCTAssertNil(state.closeResult?.firstError)
        XCTAssertEqual(state.closeResult?.cleanupErrors.count, 0)
        XCTAssertEqual(state.closeResult?.omittedCleanupErrors, 0)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
    }

    private func eventually(_ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for the controlled backend interleaving")
                throw VideoFixture.FixtureError.timeout
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}

@MainActor
private final class InterleavingHost {
    let session: TroveMediaSession
    let bridge: InterleavingBridge
    let backend: MPVVideoBackend
    let requests: UniFfiStream<BackendRequest>
    let window: UIWindow
    var holdDelivery = false
    private(set) var pending: BackendRequest?
    private(set) var delivered: BackendRequest?
    private var reader: Task<Void, Never>?

    static func open(url: URL, holdLoadingRead: Bool) async throws -> InterleavingHost {
        let session = try await TroveMediaSession.openFile(path: url.path)
        let base = TroveVideoBridge(session: session, onError: { error in XCTFail("Unexpected report failure: \(error)") })
        let bridge = InterleavingBridge(base: base, holdLoadingRead: holdLoadingRead)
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
        let host = InterleavingHost(session: session, bridge: bridge, backend: backend, requests: requests, window: window)
        host.reader = Task { [weak host] in
            do {
                for try await request in requests {
                    guard let host else { return }
                    if host.holdDelivery { host.pending = request }
                    else { try host.deliver(request) }
                }
            } catch { XCTFail("Backend stream failed: \(error)") }
        }
        return host
    }

    private init(session: TroveMediaSession, bridge: InterleavingBridge, backend: MPVVideoBackend,
                 requests: UniFfiStream<BackendRequest>, window: UIWindow) {
        self.session = session; self.bridge = bridge; self.backend = backend
        self.requests = requests; self.window = window
    }

    private func deliver(_ request: BackendRequest) throws {
        delivered = request
        backend.apply(try bridge.base.request(request))
    }

    func deliverPending() throws {
        let request = try XCTUnwrap(pending)
        pending = nil
        try deliver(request)
    }

    func resumeDelivery() throws {
        holdDelivery = false
        try deliverPending()
    }

    func close() async throws {
        bridge.beforeSeeked = nil
        let request = try session.command(command: .close)
        holdDelivery = false
        pending = nil
        try deliver(request)
        await reader?.value
        let backendClose = await backend.waitUntilClosed()
        XCTAssertTrue(backendClose.result.drained)
        XCTAssertNil(backendClose.result.firstError)
        XCTAssertTrue(backendClose.result.cleanupErrors.isEmpty)
        XCTAssertEqual(backendClose.result.omittedCleanupErrors, 0)
        XCTAssertNil(backendClose.acknowledgementError)
        XCTAssertTrue(backendClose.acknowledged)
        guard backendClose.acknowledged else { throw SourceCloseIssue.incomplete }
        var failure: Error?
        do { try await session.close().requireSuccess() } catch { failure = error }
        do { try await requests.close() } catch { failure = failure ?? error }
        window.isHidden = true
        backend.layer.removeFromSuperlayer()
        window.rootViewController = nil
        if let failure { throw failure }
    }
}

@MainActor
private final class InterleavingBridge: VideoBridge {
    struct SeekObservation {
        let sequence: UInt64
        let position: UInt64
        let failure: VideoFailure?
    }
    let base: TroveVideoBridge
    var size: UInt64 { base.size }
    var beforeSeeked: ((VideoRequest) throws -> Void)?
    private var holdLoadingRead: Bool
    private var heldReads: [HeldVideoRead] = []
    var heldRead: HeldVideoRead? { heldReads.first }
    private(set) var rejectedSeeks: [SeekObservation] = []
    private(set) var acceptedSeeks: [SeekObservation] = []
    private(set) var acceptedTracks: [UInt64] = []
    private(set) var nativeFailures: [VideoFailure] = []
    private(set) var readGenerations: [UInt64] = []
    private(set) var frameGenerations: [UInt64] = []

    init(base: TroveVideoBridge, holdLoadingRead: Bool) {
        self.base = base; self.holdLoadingRead = holdLoadingRead
    }

    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead {
        let read = try base.read(generation: generation, offset: offset, length: length)
        readGenerations.append(generation)
        guard holdLoadingRead else { return read }
        let held = HeldVideoRead(read: read, bridge: base)
        // Withhold every initial data response, so readiness cannot bypass the
        // selected request via another MPV stream callback.
        heldReads.append(held)
        return held
    }

    func releaseLoadingReads(cancelWaiter: Bool) {
        holdLoadingRead = false
        for held in heldReads {
            if cancelWaiter { held.cancel() } else { held.release() }
        }
    }

    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation {
        try base.reserveFrame(generation: generation, bytes: bytes)
    }

    func drain(includeResident: Bool) async -> VideoCloseResult { await base.drain(includeResident: includeResident) }
    func classify(_ error: Error) -> VideoFailure { base.classify(error) }

    func report(_ event: VideoEvent, for request: VideoRequest) throws {
        if case .seeked = event, let hook = beforeSeeked {
            beforeSeeked = nil
            try hook(request)
        }
        if case let .failed(failure) = event { nativeFailures.append(failure) }
        if case .unsupported = event { nativeFailures.append(.unsupported) }
        do { try base.report(event, for: request) }
        catch {
            if case let .seeked(position) = event {
                rejectedSeeks.append(SeekObservation(sequence: request.sequence, position: position, failure: classify(error)))
            }
            throw error
        }
        if case let .seeked(position) = event {
            acceptedSeeks.append(SeekObservation(sequence: request.sequence, position: position, failure: nil))
        }
        if case .tracksSelected = event { acceptedTracks.append(request.sequence) }
        if case .frameAvailable = event { frameGenerations.append(request.generation) }
    }
}

@MainActor
private final class HeldVideoRead: VideoRead {
    private let read: any VideoRead
    private let bridge: TroveVideoBridge
    private var released = false
    private var continuation: CheckedContinuation<Void, Never>?
    private(set) var entered = false
    private(set) var failure: VideoFailure?

    init(read: any VideoRead, bridge: TroveVideoBridge) { self.read = read; self.bridge = bridge }

    func release() {
        released = true
        continuation?.resume()
        continuation = nil
    }

    func cancel() { read.cancel(); release() }

    func value() async throws -> VideoBytes {
        entered = true
        if !released { await withCheckedContinuation { continuation = $0 } }
        do { return try await read.value() }
        catch { failure = bridge.classify(error); throw error }
    }
}
