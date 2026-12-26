#if TROVE_LIBERIKA && !os(tvOS)
import Foundation
import TroveFfiApple
import XCTest
@testable import Trove

@MainActor
final class NativePlaybackContracts: XCTestCase {
    private typealias Fixture = NativePlaybackFixture

    func testPlayPauseLatestSeekRateAndNaturalEnd() async throws {
        try await Fixture.withPlayer(Fixture.episode()) { session in
            _ = try session.command(command: .play)
            try await Fixture.wait(session) {
                $0.phase == .playing && ($0.observedPositionUs ?? 0) > 300_000 && $0.presentedReports > 1
            }
            let playing = session.snapshot()
            XCTAssertEqual(playing.capabilities?.backend, "liberika")
            XCTAssertEqual(playing.capabilities?.output, "Metal")
            XCTAssertNil(playing.budget.decoderScratchBytes)
            XCTAssertNil(playing.budget.gpuBytes)
            _ = try session.command(command: .pause)
            try await Fixture.wait(session) { $0.phase == .paused }
            // The native rate is the configured speed even while paused.
            let paused = try XCTUnwrap(session.snapshot().observedPositionUs)
            try await Task.sleep(for: .milliseconds(150))
            XCTAssertEqual(session.snapshot().phase, .paused)
            XCTAssertEqual(session.snapshot().observedPositionUs, paused)

            let first = try session.command(command: .seek(positionUs: 9_000_000))
            let last = try session.command(command: .seek(positionUs: 700_000))
            XCTAssertGreaterThan(last.generation, first.generation)
            let rate = try session.command(command: .setRate(rate: 2))
            XCTAssertEqual(rate.generation, last.generation)
            XCTAssertGreaterThan(rate.sequence, last.sequence)
            try await Fixture.wait(session) {
                $0.generation == last.generation && $0.phase == .paused && $0.presentedReports > 0
                    && abs(Int64($0.observedPositionUs ?? 0) - 700_000) < 100_000
            }
            let frames = session.snapshot().presentedReports
            _ = try session.command(command: .play)
            try await Fixture.wait(session) {
                $0.phase == .playing && $0.observedRate == 2 && $0.presentedReports > frames
            }
            try await Fixture.wait(session) { $0.phase == .ended }
            let end = try XCTUnwrap(session.snapshot().observedPositionUs)
            XCTAssertEqual(end, 12_000_000, accuracy: 100_000)
        }
    }

    func testRapidSeekAndCloseCannotPublishOldFrames() async throws {
        try await Fixture.withPlayer(Fixture.episode()) { session in
            _ = try session.command(command: .play)
            try await Fixture.wait(session) { $0.phase == .playing && $0.presentedReports > 0 }
            for position: UInt64 in [2_500_000, 200_000, 2_000_000, 500_000] {
                _ = try session.command(command: .seek(positionUs: position))
            }
        }
    }

    func testStaleOpeningReadAfterSeek() async throws {
        try await invalidateOpeningRead(.seek(positionUs: 800_000), cancel: false)
    }

    func testCancelledOpeningReadAfterTrackChange() async throws {
        try await invalidateOpeningRead(.selectTrack(kind: .subtitle, id: nil), cancel: true)
    }

    private func invalidateOpeningRead(_ command: MediaCommand, cancel: Bool) async throws {
        // Hold the actual FFI waiter before the first display tick. Rust owns
        // request delivery, so the test never injects a backend report.
        try await Fixture.withPlayer(Fixture.episode(), beforeMount: { session in
            let old = session.snapshot().generation
            let held = try session.readAt(generation: old, offset: 17, length: 1024, priority: .visible)
            try await Fixture.wait(session) { $0.budget.inFlight == 0 && $0.budget.resources > 0 }
            XCTAssertNil(session.snapshot().capabilities)
            let newer = try session.command(command: command)
            XCTAssertGreaterThan(newer.generation, old)
            if cancel { held.cancel() }
            do {
                _ = try await held.wait()
                XCTFail("Superseded waiter returned bytes")
            } catch {
                XCTAssertEqual(error as? MediaError, cancel ? .Cancelled : .Stale)
            }
        }) { session in
            let generation = session.snapshot().generation
            _ = try session.command(command: .play)
            try await Fixture.wait(session) {
                $0.generation == generation && $0.phase == .playing && $0.presentedReports > 0
            }
            XCTAssertEqual(session.snapshot().capabilities?.backend, "liberika")
            _ = try session.command(command: .pause)
            try await Fixture.wait(session) { $0.phase == .paused }
            let seek = try session.command(command: .seek(positionUs: 300_000))
            try await Fixture.wait(session) {
                $0.generation == seek.generation && $0.phase == .paused && $0.presentedReports > 0
                    && abs(Int64($0.observedPositionUs ?? 0) - 300_000) < 100_000
            }
            _ = try session.command(command: .play)
            try await Fixture.wait(session) {
                $0.phase == .playing && ($0.observedPositionUs ?? 0) > 400_000 && $0.presentedReports > 1
            }
        }
    }

    func testCorruptMovieClosesWithProbeFailureAndNoFrames() async throws {
        try await Fixture.temporaryFile("corrupt.mp4") { url in
            try Data(repeating: 0x53, count: 4096).write(to: url)
            try await Fixture.withPlayer(url, corrupt: true, beforeMount: { session in
                _ = try session.command(command: .play)
            }) { session in
                try await Fixture.wait(session) { state in
                    XCTAssertNotEqual(state.phase, .playing)
                    XCTAssertNil(state.capabilities)
                    XCTAssertEqual(state.presentedReports, 0)
                    return state.phase == .closed
                }
            }
        }
    }

    func testMP4BytesUnderMatroskaName() async throws {
        try await assertContainer(Fixture.episode(), named: "movie.mkv", expected: ["mov,mp4,m4a,3gp,3g2,mj2", "mp4"])
    }

    func testMatroskaBytesUnderMP4Name() async throws {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_MPV_EBML_CONTRACT_FILE"],
                                 "Supply the original pinned tracks.mkv")
        try await assertContainer(URL(fileURLWithPath: path), named: "movie.mp4",
                                  expected: ["matroska,webm", "matroska", "mkv"])
    }

    private func assertContainer(_ original: URL, named name: String, expected: Set<String>) async throws {
        try await Fixture.temporaryFile(name) { url in
            try FileManager.default.copyItem(at: original, to: url)
            try await Fixture.withPlayer(url) { session in
                _ = try session.command(command: .play)
                try await Fixture.wait(session) { $0.presentedReports > 0 }
                let caps = try XCTUnwrap(session.snapshot().capabilities)
                XCTAssertEqual(caps.backend, "liberika")
                XCTAssertTrue(expected.contains(caps.container), "Unexpected container: \(caps.container)")
            }
        }
    }

    func testImageAndGenericHintsExcludeVideo() {
        for name in ["fixture.png", "fixture.gif"] {
            XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: name)), .image)
        }
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "fixture.bin")), .source)
        XCTAssertEqual(MediaSelectionKind(url: URL(fileURLWithPath: "fixture.mkv")), .video)
    }

    func testRustReadBudgetSurvivesUntilLastBufferRelease() async throws {
        let url = try Fixture.episode()
        for length: UInt32 in [1, 2, 14, 15, 1024] {
            let session = try await TroveMediaSession.openFile(path: url.path)
            do {
                let task = try session.readAt(generation: session.snapshot().generation, offset: 0,
                                              length: length, priority: .visible)
                var buffer: TroveMediaBuffer? = try await task.wait()
                XCTAssertEqual(buffer?.length(), length)
                XCTAssertEqual(session.snapshot().budget.resources, 1)
                XCTAssertEqual(session.snapshot().budget.inFlight, 0)
                let close = Task { try await session.close() }
                try await Fixture.wait(session) { $0.phase == .closing }
                XCTAssertNil(session.snapshot().closeResult)
                XCTAssertGreaterThan(session.snapshot().budget.compressedBytes, 0)
                withExtendedLifetime(buffer) {}
                buffer = nil
                try await Fixture.wait(session) { $0.phase == .closed }
                Fixture.assertDrained(session, try await close.value)
            } catch {
                _ = try? await session.close()
                throw error
            }
        }
    }

    func testOneByteReadDoesNotTruncateRemainingRanges() async throws {
        let url = try Fixture.episode()
        let original = try Data(contentsOf: url)
        let session = try await TroveMediaSession.openFile(path: url.path)
        do {
            let state = session.snapshot()
            XCTAssertEqual(state.source.size, UInt64(original.count))
            var offset = 17
            while offset < original.count {
                let length = offset == 17 ? 1 : min(256 * 1024, original.count - offset)
                let task = try session.readAt(generation: state.generation, offset: UInt64(offset),
                                              length: UInt32(length), priority: .visible)
                let buffer = try await task.wait()
                XCTAssertEqual(buffer.generation(), state.generation)
                let lease = try session.reserveResource(generation: state.generation, kind: .compressed,
                                                        bytes: UInt64(length), priority: .visible)
                var bytes = Data(count: length)
                try buffer.copyInto(destination: &bytes)
                XCTAssertEqual(bytes, original[offset..<(offset + length)])
                try lease.finish()
                offset += length
            }
            XCTAssertEqual(offset, original.count)
            Fixture.assertDrained(session, try await session.close())
        } catch {
            _ = try? await session.close()
            throw error
        }
    }

    func testOutOfRangeAndOverflowRejectWithoutPoisoningLastByte() async throws {
        let url = try Fixture.episode()
        let session = try await TroveMediaSession.openFile(path: url.path)
        do {
            let state = session.snapshot()
            let end = state.source.size
            for offset in [end - 1, end, UInt64.max] {
                XCTAssertThrowsError(try session.readAt(generation: state.generation, offset: offset,
                                                        length: 2, priority: .visible)) {
                    XCTAssertEqual($0 as? MediaError, .InvalidInput)
                }
            }
            let last = try session.readAt(generation: state.generation, offset: end - 1,
                                          length: 1, priority: .visible)
            let length = try await last.wait().length()
            XCTAssertEqual(length, 1)
            Fixture.assertDrained(session, try await session.close())
        } catch {
            _ = try? await session.close()
            throw error
        }
    }

    func testChangedVersionRejectsReadAndPreservesFirstError() async throws {
        try await Fixture.temporaryFile("changed.mp4") { url in
            try FileManager.default.copyItem(at: Fixture.episode(), to: url)
            let session = try await TroveMediaSession.openFile(path: url.path)
            do {
                let file = try FileHandle(forWritingTo: url)
                try file.seekToEnd()
                try file.write(contentsOf: Data([0]))
                try file.close()
                do {
                    let task = try session.readAt(generation: session.snapshot().generation, offset: 0,
                                                  length: 16, priority: .visible)
                    _ = try await task.wait()
                    XCTFail("Changed source returned bytes")
                } catch {
                    XCTAssertEqual(error as? MediaError, .SourceChanged)
                }
                Fixture.assertDrained(session, try await session.close(), failure: .SourceChanged)
            } catch {
                _ = try? await session.close()
                throw error
            }
        }
    }
}
#endif
