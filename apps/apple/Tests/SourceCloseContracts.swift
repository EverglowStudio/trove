import Foundation
import TroveFfiApple
import XCTest
@testable import Trove

@MainActor
final class SourceCloseContracts: XCTestCase {
    private enum HostFailure: Error { case stream }

    func testMediaReportOwnsAcceptedBackendFailuresAndHostErrorsRemainTyped() throws {
        let media = MediaCloseResult(firstError: .Io, cleanupErrors: [.Backend, .Worker],
                                     omittedCleanupErrors: 0)
        var host = SourceCloseErrors()
        host.append(error: HostFailure.stream)
        let result = SourceCloseResult.collected(media: media, host: host, complete: true)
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
        var host = SourceCloseErrors()
        host.append(error: MediaError.Io)
        host.append(error: MediaError.Worker)
        host.append(error: MediaError.Stale)
        let result = SourceCloseResult.collected(media: nil, host: host, complete: false)
        XCTAssertNil(result.media)
        XCTAssertFalse(result.complete)
        guard case .media(.Io) = result.firstError,
              case .media(.Worker) = result.cleanupErrors[0],
              case .media(.Stale) = result.cleanupErrors[1] else {
            return XCTFail("Lost ordered cleanup failures")
        }
        XCTAssertThrowsError(try result.requireSuccess())
    }

    func testEqualFailuresAreDistinctAndBoundedOmissionsSaturate() {
        var host = SourceCloseErrors()
        for _ in 0..<19 { host.append(.media(.Io)) }
        host.merge(MediaCloseResult(firstError: .Io, cleanupErrors: [], omittedCleanupErrors: .max))
        let result = SourceCloseResult.collected(media: nil, host: host, complete: true)
        XCTAssertEqual(result.cleanupErrors.count, 16)
        XCTAssertEqual(result.omittedCleanupErrors, UInt32.max)
        guard case .media(.Io) = result.firstError else { return XCTFail("Lost primary") }
        for failure in result.cleanupErrors {
            guard case .media(.Io) = failure else { return XCTFail("Changed a cleanup failure") }
        }
    }
}
