import AVFoundation
import TroveFfiApple
import XCTest
@testable import Trove

private actor HeldPosterSource: MediaByteSource {
    let header: Data

    init(header: Data = Data([0, 0, 0, 24]) + Data("ftypisom".utf8)) {
        self.header = header
    }

    private(set) var waiting = false
    private(set) var cancelled = false
    private(set) var closed = false

    nonisolated func descriptor() -> SourceDescriptor {
        SourceDescriptor(identity: .versioned(sourceId: "poster", version: "1"),
                         size: 128 * 1024 * 1024, representation: .original, channel: .pinned)
    }

    func readAt(offset: UInt64, length: UInt32, cancellation: MediaReadCancellation) async throws -> SourceRead {
        guard length > 0, length <= 256 * 1024, offset + UInt64(length) <= descriptor().size else {
            throw MediaError.InvalidInput
        }
        if offset == 0, length == 5 * 188 {
            return .data(source: descriptor(), bytes: header + Data(count: Int(length) - header.count))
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
    func testContainerWithoutFilename() async throws {
        let size = Data([0, 0, 0, 24])
        for (header, quickTime) in [(size + Data("ftypisom".utf8), false),
                                    (size + Data("ftypqt  ".utf8), true),
                                    (size + Data("moovabcd".utf8), true)] {
            let media = try TroveMediaSession.openSource(source: HeldPosterSource(header: header))
            let request = media.videoPoster(generation: media.snapshot().generation, maxEdge: 160)
            switch try await request.wait() {
            case .mp4: XCTAssertFalse(quickTime)
            case .quickTime: XCTAssertTrue(quickTime)
            case .image: XCTFail("ISO BMFF posters need the preferred track transform")
            }
            do {
                _ = try await request.wait()
                XCTFail("Poster request was reused")
            } catch MediaError.InvalidInput {}
            NativePlaybackFixture.assertDrained(media, try await media.close())
        }
        let invalid = HeldPosterSource(header: Data("#EXTM3U\nfile".utf8))
        let media = try TroveMediaSession.openSource(source: invalid)
        do {
            _ = try await VideoPosterDecoder.decode(media: media, maxEdge: 160)
            XCTFail("A playlist is not a single-file movie")
        } catch MediaError.Unsupported {}
        NativePlaybackFixture.assertDrained(media, try await media.close())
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
        try await cancelPoster(HeldPosterSource())
    }

    func testCancelDuringControlledPosterReadDrainsRustSource() async throws {
        try await cancelPoster(HeldPosterSource(header: Data("RIFFxxxxAVI ".utf8)))
    }

    private func cancelPoster(_ source: HeldPosterSource) async throws {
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

    func testPosterHandlesLeadingEmptyEditAndVeryShortTrack() async throws {
        for (start, count) in [(5, 90), (0, 1), (0, 3), (390, 120)] {
            let url = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString + ".mp4")
            defer { try? FileManager.default.removeItem(at: url) }
            try await VideoFixture.write(to: url, frames: start..<(start + count))
            let media = try await TroveMediaSession.openFile(path: url.path)
            let result = await Task { try await VideoPosterDecoder.decode(media: media, maxEdge: 160) }.result
            NativePlaybackFixture.assertDrained(media, try await media.close())
            let image = try result.get()
            XCTAssertEqual(image.width, 160)
            XCTAssertEqual(image.height, 96)
        }
    }

    func testHEV1PosterUsesTheTrackTransform() async throws {
        try await NativePlaybackFixture.temporaryFile("rotated.mp4") { url in
            let transform = CGAffineTransform(a: 0, b: 1, c: -1, d: 0, tx: 96, ty: 0)
            try await VideoFixture.write(to: url, frames: 0..<30, codec: .hevc, transform: transform)
            // The writer emits hvc1. The less restrictive hev1 entry permits the same
            // out-of-band parameter sets. Only change the sample entry of this fixture.
            var bytes = try Data(contentsOf: url)
            let stsd = try XCTUnwrap(bytes.range(of: Data("stsd".utf8)))
            let entry = stsd.upperBound + 12
            guard bytes.count >= entry + 4, bytes[entry..<(entry + 4)] == Data("hvc1".utf8) else {
                throw VideoFixture.FixtureError.encoding
            }
            bytes.replaceSubrange(entry..<(entry + 4), with: "hev1".utf8)
            try bytes.write(to: url)
            let media = try await TroveMediaSession.openFile(path: url.path)
            let result = await Task { try await VideoPosterDecoder.decode(media: media, maxEdge: 160) }.result
            NativePlaybackFixture.assertDrained(media, try await media.close())
            let image = try result.get()
            XCTAssertEqual(image.width, 96)
            XCTAssertEqual(image.height, 160)
        }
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
