import Foundation
import TroveFfiApple
import WeftMediaApple
import XCTest
@testable import Trove

@MainActor
final class SourceCloseContracts: XCTestCase {
    private enum HostFailure: Error { case stream }

    func testMediaReportOwnsAcceptedBackendFailuresAndHostErrorsRemainTyped() throws {
        let media = MediaCloseResult(firstError: .Io, cleanupErrors: [.Backend, .Worker],
                                     omittedCleanupErrors: 0)
        let backend = VideoBackendCloseResult(result: VideoCloseResult(firstError: .backend,
            cleanupErrors: [.worker], drained: true), acknowledgementError: nil)
        var host = SourceCloseErrors()
        host.append(error: HostFailure.stream)
        let result = SourceCloseResult.collected(media: media, backend: backend, host: host, complete: true)
        guard case .media(.Io) = result.firstError else { return XCTFail("Lost Rust primary") }
        XCTAssertEqual(result.cleanupErrors.count, 3)
        guard case .media(.Backend) = result.cleanupErrors[0],
              case .media(.Worker) = result.cleanupErrors[1],
              case let .binding(error) = result.cleanupErrors[2],
              error is HostFailure else { return XCTFail("Lost ordered typed cleanup") }
        XCTAssertTrue(result.complete)
        XCTAssertEqual(result.omittedCleanupErrors, 0)
        XCTAssertThrowsError(try result.requireSuccess())
    }

    func testRejectedAcknowledgementRetainsNativeErrorsAndIsIncomplete() throws {
        let backend = VideoBackendCloseResult(result: VideoCloseResult(firstError: .io,
            cleanupErrors: [.worker], drained: true), acknowledgementError: .stale)
        let result = SourceCloseResult.collected(media: nil, backend: backend,
                                                host: SourceCloseErrors(), complete: false)
        XCTAssertNil(result.media)
        XCTAssertFalse(result.complete)
        XCTAssertFalse(try XCTUnwrap(result.backend).acknowledged)
        guard case .platform(.io) = result.firstError,
              case .platform(.worker) = result.cleanupErrors[0],
              case .platform(.stale) = result.cleanupErrors[1] else {
            return XCTFail("ACK failure replaced native cleanup")
        }
        XCTAssertThrowsError(try result.requireSuccess())
    }

    func testEqualFailuresAreDistinctAndBoundedOmissionsSaturate() {
        var host = SourceCloseErrors()
        for _ in 0..<19 { host.append(.media(.Io)) }
        host.merge(MediaCloseResult(firstError: .Io, cleanupErrors: [], omittedCleanupErrors: .max))
        let result = SourceCloseResult.collected(media: nil, backend: nil, host: host, complete: true)
        XCTAssertEqual(result.cleanupErrors.count, 16)
        XCTAssertEqual(result.omittedCleanupErrors, UInt32.max)
        guard case .media(.Io) = result.firstError else { return XCTFail("Lost primary") }
        for failure in result.cleanupErrors {
            guard case .media(.Io) = failure else { return XCTFail("Changed a cleanup failure") }
        }
    }

    func testActualRustAckRequiresDrainAndPreservesAllTypedCategories() async throws {
        let cases: [(VideoFailure, MediaError)] = [
            (.cancelled, .Cancelled), (.stale, .Stale), (.closed, .Closed), (.busy, .Busy),
            (.sourceChanged, .SourceChanged), (.io, .Io), (.integrity, .Integrity),
            (.worker, .Worker), (.unsupported, .Unsupported), (.invalidInput, .InvalidInput),
            (.backend, .Backend),
        ]
        let url = FileManager.default.temporaryDirectory.appendingPathComponent("mpv-close-\(makeUUIDv7().uuidString)")
        try Data([0, 1, 2, 3]).write(to: url)
        defer { try? FileManager.default.removeItem(at: url) }
        for (nativeFailure, mediaFailure) in cases {
            let session = try await TroveMediaSession.openFile(path: url.path)
            let requests = try session.attachBackend()
            let bridge = TroveVideoBridge(session: session) { _ in XCTFail("Unexpected accepted-report failure") }
            XCTAssertEqual(bridge.classify(mediaFailure), nativeFailure)
            let request = try bridge.request(session.command(command: .close))
            XCTAssertThrowsError(try bridge.report(.closed(VideoCloseResult(drained: false)), for: request))
            XCTAssertNil(session.snapshot().closeResult)
            try bridge.report(.closed(VideoCloseResult(firstError: nativeFailure,
                cleanupErrors: [.integrity, .worker], drained: true)), for: request)
            let first = try await session.close()
            let repeated = try await session.close()
            XCTAssertEqual(first, repeated)
            XCTAssertEqual(first.firstError, mediaFailure)
            XCTAssertEqual(first.cleanupErrors, [.Integrity, .Worker])
            XCTAssertEqual(first.omittedCleanupErrors, 0)
            XCTAssertEqual(session.snapshot().phase, .closed)
            XCTAssertEqual(session.snapshot().budget.resources, 0)
            XCTAssertEqual(session.snapshot().budget.inFlight, 0)
            try await requests.close()
        }
    }
}
