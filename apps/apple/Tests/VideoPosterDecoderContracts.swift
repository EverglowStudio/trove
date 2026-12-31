import AVFoundation
import TroveFfiApple
import XCTest
@testable import Trove

private actor HeldPosterSource: MediaByteSource {
    private(set) var waiting = false
    private(set) var cancelled = false
    private(set) var closed = false

    nonisolated func descriptor() -> SourceDescriptor {
        SourceDescriptor(identity: .versioned(sourceId: "poster", version: "1"),
                         size: 128 * 1024 * 1024, representation: .original, channel: .pinned)
    }

    func readAt(offset: UInt64, length: UInt32, cancellation: MediaReadCancellation) async throws -> SourceRead {
        guard length > 0, length <= 64 * 1024, offset + UInt64(length) <= descriptor().size else {
            throw MediaError.InvalidInput
        }
        if offset == 0, length == 12 {
            return .data(source: descriptor(), bytes: Data([0, 0, 0, 24]) + Data("ftypisom".utf8))
        }
        waiting = true
        try await cancellation.cancelled()
        cancelled = cancellation.isCancelled()
        return .data(source: descriptor(), bytes: Data(count: Int(length)))
    }

    func renew(cancellation: MediaReadCancellation) async throws -> SourceDescriptor { throw MediaError.Unsupported }
    func close() async throws { closed = true }
}

@MainActor
final class VideoPosterDecoderContracts: XCTestCase {
    func testContainerWithoutFilename() throws {
        let size = Data([0, 0, 0, 24])
        XCTAssertEqual(try VideoPosterDecoder.container(size + Data("ftypisom".utf8)), .mp4)
        XCTAssertEqual(try VideoPosterDecoder.container(size + Data("ftypqt  ".utf8)), .mov)
        XCTAssertEqual(try VideoPosterDecoder.container(size + Data("moovabcd".utf8)), .mov)
        XCTAssertThrowsError(try VideoPosterDecoder.container(Data("#EXTM3U\nfile".utf8)))
        XCTAssertThrowsError(try VideoPosterDecoder.container(size))
    }

    func testRangesClampAtEOFWithoutOverflow() throws {
        let range = VideoPosterDecoder.range
        XCTAssertEqual(try range(100, 30, 40, 20, false), 40..<50)
        XCTAssertEqual(try range(100, 30, 40, 0, true), 40..<100)
        XCTAssertEqual(try range(100, 99, 99, Int.max, false), 99..<100)
        XCTAssertEqual(try range(100, 100, 100, 1, false), 100..<100)
        XCTAssertThrowsError(try range(100, -1, 0, 2, false))
        XCTAssertThrowsError(try range(100, 101, 101, 1, true))
        XCTAssertThrowsError(try range(100, 3, 2, 1, false))
        XCTAssertThrowsError(try range(100, 3, 5, 1, false))
        XCTAssertThrowsError(try range(100, 3, 3, -1, false))
    }

    func testCancelDuringAVFoundationReadDrainsRustSource() async throws {
        let source = HeldPosterSource()
        let media = try TroveMediaSession.openSource(source: source)
        let decode = Task { try await VideoPosterDecoder.decode(media: media, maxEdge: 160) }
        let deadline = ContinuousClock.now + .seconds(10)
        while !(await source.waiting), ContinuousClock.now < deadline {
            try await Task.sleep(for: .milliseconds(10))
        }
        let waiting = await source.waiting
        XCTAssertTrue(waiting)
        decode.cancel()
        if case .success = await decode.result { XCTFail("Cancelled poster produced a raster") }
        NativePlaybackFixture.assertDrained(media, try await media.close())
        let cancelled = await source.cancelled
        let closed = await source.closed
        XCTAssertTrue(cancelled)
        XCTAssertTrue(closed)
    }

    func testMP4PosterHonorsTierAndReleasesReads() async throws {
        guard ProcessInfo.processInfo.environment["TROVE_MEDIA_FIXTURES"] != nil else {
            throw XCTSkip("Requires e1.mp4 in TROVE_MEDIA_FIXTURES")
        }
        let url = try NativePlaybackFixture.episode()
        let media = try await TroveMediaSession.openFile(path: url.path)
        let image: CGImage
        do {
            image = try await VideoPosterDecoder.decode(media: media, maxEdge: 160)
        } catch {
            NativePlaybackFixture.assertDrained(media, try await media.close())
            throw error
        }
        XCTAssertGreaterThan(min(image.width, image.height), 0)
        XCTAssertLessThanOrEqual(max(image.width, image.height), 160)
        NativePlaybackFixture.assertDrained(media, try await media.close())
    }
}
