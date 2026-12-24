import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Real, separately provisioned Pair inputs. This consumer never provisions a Host or a file.
private struct LibraryRemuxFixture: Decodable {
    struct Original: Decodable { let hash: String; let size: String }
    struct Stream: Decodable { let index: UInt32; let kind: String; let codec: String }
    let root: String
    let workspaceId: String
    let pairingId: String
    let itemId: String
    let original: Original
    let streams: [Stream]
    let seekUs: String

    var configuration: LibraryConfiguration {
        LibraryConfiguration(root: URL(fileURLWithPath: root, isDirectory: true),
            workspaceID: workspaceId, location: .pair(pairingId: pairingId))
    }

    static func read() throws -> Self {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_M13_REMUX_PAIR_MANIFEST"],
            "Supply this platform's freshly provisioned loopback Pair manifest")
        return try JSONDecoder().decode(Self.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }
}

@MainActor
final class LibraryRemuxContracts: XCTestCase {
    private var model: MediaStageTestDriver?
    private var presentation: LibraryPresentation?
    private var original: TroveLibraryMedia?
    private var held: TroveMediaBuffer?
    private var closeObserver: Task<Void, Error>?
    private var window: UIWindow?

    override func tearDown() async throws {
        held = nil
        var failure: Error?
        if let model {
            model.closeLibrary()
            do {
                // A still-pending real control operation retains Rust's 240-second bound.
                try await eventually("owned product shutdown", seconds: 260) {
                    !model.transitioning && model.library == nil && !model.isOpen
                }
            } catch { failure = error }
            if let report = model.libraryCloseReport { assertDrained(report) }
            XCTAssertTrue(model.remuxCleanupErrors.isEmpty)
        }
        original?.beginClose()
        presentation?.beginClose()
        if let original {
            do { try await original.close() } catch { failure = failure ?? error }
        }
        if let closeObserver { _ = await closeObserver.result }
        if let presentation {
            do { assertDrained(try await presentation.close()) }
            catch { failure = failure ?? error }
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        closeObserver = nil
        original = nil
        presentation = nil
        model = nil
        if let failure { throw failure }
    }

    func testLocalProbeUnsupportedClosesTheSourceWithoutAttachingARenderer() async throws {
        executionTimeAllowance = 600
        // The Pair client root need not contain this remote Item locally. Use the
        // existing real Local fixture, not an invented Local copy of its remote row.
        struct LocalFixture: Decodable {
            let root: String
            let workspaceId: String
            let mediaFolderId: String
            let videoItemId: String
        }
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_M12_LIBRARY_MANIFEST"])
        let fixture = try JSONDecoder().decode(LocalFixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
        let model = try await openModel(LibraryConfiguration(root: URL(fileURLWithPath: fixture.root),
            workspaceID: fixture.workspaceId, location: .local))
        let library = try XCTUnwrap(model.library)
        library.showDirectory(fixture.mediaFolderId)
        try await eventually("Local media directory") {
            library.canBrowse && library.state.parentItemId == fixture.mediaFolderId
        }
        let entry = try entry(fixture.videoItemId, in: library)
        model.probeLibraryVideo(entry)
        try await eventually("Local Unsupported and source drain") { !model.transitioning }
        XCTAssertEqual(model.remuxError as? LibraryError, .Unsupported)
        XCTAssertNotNil(model.hostError)
        XCTAssertFalse(model.remuxOutputReceived)
        XCTAssertFalse(model.isOpen)
        XCTAssertEqual(model.state?.phase, .closed)
        XCTAssertEqual(model.state?.budget.resources, 0)
        XCTAssertEqual(model.state?.budget.compressedBytes, 0)
        assertNoRenderer(model)
        XCTAssertTrue(model.remuxStreams.isEmpty)
        XCTAssertTrue(model.remuxSelection.isEmpty)
        XCTAssertTrue(model.library === library)
        model.closeLibrary()
        try await eventually("Local Library close") { !model.transitioning && model.library == nil }
        assertDrained(try XCTUnwrap(model.libraryCloseReport))
        // Cleanup must not overwrite the primary Unsupported result.
        XCTAssertEqual(model.remuxError as? LibraryError, .Unsupported)
        XCTAssertTrue(model.remuxCleanupErrors.isEmpty)
    }

    func testPairActualTracksRemuxPlaybackSeekAndReopenOriginal() async throws {
        executionTimeAllowance = 600
        let fixture = try LibraryRemuxFixture.read()
        let (model, library, entry) = try await openPairModel(fixture)
        try await probe(model, entry: entry, fixture: fixture)
        let originalInfo = try XCTUnwrap(model.libraryInfo)
        XCTAssertEqual(originalInfo.representation, .original)
        XCTAssertEqual(originalInfo.file.hash, fixture.original.hash)
        XCTAssertEqual(originalInfo.file.size, try XCTUnwrap(UInt64(fixture.original.size)))
        XCTAssertFalse(model.canSubmitLibraryRemux)
        // This is the contract's explicit user choice from actual fixture facts.
        // The product has no default, array-position mapping or automatic fallback.
        let indices = try audioVideoIndices(fixture)
        for index in indices.reversed() { model.selectRemuxStream(index, selected: true) }
        XCTAssertEqual(model.remuxSelection, indices)
        XCTAssertTrue(model.canSubmitLibraryRemux)
        model.submitLibraryRemux()
        try await eventually("Rust remote output receipt", seconds: 260) {
            model.remuxOutputReceived || !model.transitioning
        }
        XCTAssertTrue(model.remuxOutputReceived, "The renderer cannot substitute for a returned Library media owner")
        XCTAssertNil(model.remuxError)
        XCTAssertTrue(model.remuxCleanupErrors.isEmpty)
        try await eventually("MP4 renderer Ready") { !model.transitioning && model.canControlVideo }
        XCTAssertNil(model.hostError)
        let remux = try XCTUnwrap(model.libraryInfo)
        XCTAssertEqual(remux.itemId, originalInfo.itemId)
        XCTAssertEqual(remux.entryId, originalInfo.entryId)
        XCTAssertEqual(remux.displayName, originalInfo.displayName)
        XCTAssertEqual(remux.representation, .remux(original: .cas(hash: fixture.original.hash)))
        XCTAssertEqual(remux.file.mediaType, "video/mp4")
        XCTAssertNotEqual(remux.file.hash, fixture.original.hash)
        XCTAssertGreaterThan(remux.file.size, 0)
        XCTAssertEqual(try self.entry(entry.itemId, in: library), entry)
        XCTAssertEqual(model.state?.source.identity, .cas(hash: remux.file.hash))
        XCTAssertEqual(model.state?.source.size, remux.file.size)
        try mount(VideoControlsViewController(session: model))
        model.videoCommand(.play)
        try await eventually("actual presented frames") {
            model.state?.phase == .playing && (model.state?.presentedReports ?? 0) > 0
        }
        model.videoCommand(.pause)
        try await eventually("pause before seek") { model.state?.phase == .paused }
        let seek = try XCTUnwrap(UInt64(fixture.seekUs))
        let generation = try XCTUnwrap(model.state?.generation)
        model.videoCommand(.seek(positionUs: seek))
        try await eventually("actual seek completion") {
            guard let state = model.state, let position = state.observedPositionUs else { return false }
            let distance = position >= seek ? position - seek : seek - position
            return state.generation > generation && state.phase != .seeking && distance < 100_000
        }
        XCTAssertNil(model.state?.error)
        XCTAssertEqual(model.libraryInfo, remux)
        model.openRemuxOriginal()
        try await eventually("original reopened with its exact identity") {
            !model.transitioning && model.libraryInfo?.representation == .original
        }
        XCTAssertEqual(model.libraryInfo, originalInfo)
        XCTAssertFalse(model.isLibraryRemux)
        XCTAssertEqual(try self.entry(entry.itemId, in: library), entry)
        // The original container may remain unsupported by AVFoundation. Reopen
        // proves its exact identity, not playback support or a second Remux.
        if let error = model.state?.error { XCTAssertEqual(error, .Unsupported) }
        model.closeLibrary()
        try await eventually("Pair product and backend drain") {
            !model.transitioning && model.library == nil && !model.isOpen
        }
        XCTAssertEqual(model.state?.phase, .closed)
        XCTAssertEqual(model.state?.budget.resources, 0)
        XCTAssertEqual(model.state?.budget.compressedBytes, 0)
        assertDrained(try XCTUnwrap(model.libraryCloseReport))
    }

    func testPairIdleProbeCancelAndBackgroundKeepTheLibraryOwner() async throws {
        executionTimeAllowance = 600
        let fixture = try LibraryRemuxFixture.read()
        let (model, library, entry) = try await openPairModel(fixture)
        try await probe(model, entry: entry, fixture: fixture)
        let selectable = model.remuxStreams.filter { $0.kind != .other && $0.index <= 127 }.map(\.index)
        XCTAssertGreaterThan(selectable.count, 8, "This is the supplied fourteen-track SavedV05 fixture")
        for index in selectable { model.selectRemuxStream(index, selected: true) }
        XCTAssertEqual(model.remuxSelection, Array(selectable.prefix(8)).sorted())
        model.selectRemuxStream(UInt32.max, selected: true)
        XCTAssertEqual(model.remuxSelection.count, 8)
        for index in selectable { model.selectRemuxStream(index, selected: false) }
        XCTAssertTrue(model.remuxSelection.isEmpty)
        XCTAssertFalse(model.canSubmitLibraryRemux)
        XCTAssertTrue(model.canCloseMedia)
        model.setOpen(false)
        try await eventually("idle probe source cancellation") { !model.transitioning && !model.isOpen }
        XCTAssertTrue(model.library === library)
        XCTAssertFalse(library.state.closed)
        XCTAssertNil(model.libraryCloseReport)
        XCTAssertEqual(model.state?.phase, .closed)
        XCTAssertEqual(model.state?.budget.resources, 0)
        XCTAssertEqual(model.state?.budget.compressedBytes, 0)
        XCTAssertTrue(model.remuxStreams.isEmpty)
        XCTAssertTrue(model.remuxSelection.isEmpty)
        XCTAssertFalse(model.canSubmitLibraryRemux)
        XCTAssertFalse(model.remuxOutputReceived)
        XCTAssertNil(model.remuxError)
        XCTAssertNil(model.hostError)
        try await probe(model, entry: entry, fixture: fixture)
        model.setActive(false)
        try await eventually("background idle probe and Library close") {
            !model.transitioning && !model.isOpen && model.library == nil
        }
        assertNoRenderer(model)
        XCTAssertTrue(model.remuxStreams.isEmpty)
        XCTAssertTrue(model.remuxSelection.isEmpty)
        XCTAssertFalse(model.remuxOutputReceived)
        XCTAssertNil(model.hostError)
        assertDrained(try XCTUnwrap(model.libraryCloseReport))
    }

    func testPairCloseSignalsAPendingRemuxBeforeItsTransitionCanStart() async throws {
        executionTimeAllowance = 600
        let fixture = try LibraryRemuxFixture.read()
        let (model, _, entry) = try await openPairModel(fixture)
        try await probe(model, entry: entry, fixture: fixture)
        for index in try audioVideoIndices(fixture) { model.selectRemuxStream(index, selected: true) }
        model.submitLibraryRemux()
        XCTAssertTrue(model.remuxPending)
        XCTAssertTrue(model.canCloseMedia)
        // No yield between submit and close: deterministically cover the host's
        // pre-admission cancellation fence, not a claimed remote Accepted race.
        model.closeLibrary()
        try await eventually("pending Remux and Library shutdown", seconds: 260) {
            !model.transitioning && model.library == nil && !model.isOpen
        }
        XCTAssertEqual(model.remuxError as? LibraryError, .Cancelled)
        XCTAssertTrue(model.remuxCleanupErrors.isEmpty)
        XCTAssertNil(model.hostError)
        XCTAssertFalse(model.remuxOutputReceived)
        XCTAssertTrue(model.remuxStreams.isEmpty)
        XCTAssertTrue(model.remuxSelection.isEmpty)
        assertNoRenderer(model)
        XCTAssertEqual(model.state?.phase, .closed)
        XCTAssertEqual(model.state?.budget.resources, 0)
        assertDrained(try XCTUnwrap(model.libraryCloseReport))
    }

    func testPairProbeCloseObserverCancellationCannotDrainAHeldRangeBuffer() async throws {
        executionTimeAllowance = 600
        let fixture = try LibraryRemuxFixture.read()
        let presentation = try await LibraryPresentation.open(fixture.configuration)
        self.presentation = presentation
        try await eventually("Pair root page") { presentation.canBrowse }
        let entry = try entry(fixture.itemId, in: presentation)
        let file = try XCTUnwrap(entry.file)
        XCTAssertEqual(file.hash, fixture.original.hash)
        XCTAssertEqual(file.size, try XCTUnwrap(UInt64(fixture.original.size)))
        let original = try await presentation.library.openItem(itemId: entry.itemId,
            expectedHash: file.hash, expectedSize: file.size)
        self.original = original
        let probe = try await presentation.library.probeVideo(original: original)
        assertStreams(probe.streams(), fixture: fixture)
        let media = original.media()
        let length = UInt32(min(file.size, 256 * 1024))
        XCTAssertGreaterThan(length, 0)
        let read = try media.readAt(generation: media.snapshot().generation, offset: 0,
            length: length, priority: .visible)
        held = try await read.wait()
        original.beginClose()
        let observer = Task { try await original.close() }
        closeObserver = observer
        observer.cancel()
        try await eventually("held Original Closing") { media.snapshot().phase == .closing }
        XCTAssertEqual(held?.length(), length)
        XCTAssertGreaterThan(media.snapshot().budget.resources, 0)
        XCTAssertNil(media.snapshot().closeResult)
        XCTAssertFalse(presentation.library.snapshot().closed)
        held = nil
        try await original.close()
        try await observer.value
        closeObserver = nil
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        // The opaque receipt remains readable, but it cannot revive its closed source.
        assertStreams(probe.streams(), fixture: fixture)
        do {
            _ = try await presentation.library.remoteRemux(probe: probe, streams: audioVideoIndices(fixture))
            XCTFail("A closed Original must reject this same opaque probe")
        } catch { XCTAssertEqual(error as? LibraryError, .Closed) }
        assertDrained(try await presentation.close())
    }

    private func openModel(_ configuration: LibraryConfiguration) async throws -> MediaStageTestDriver {
        let model = MediaStageTestDriver()
        self.model = model
        model.openLibrary(configuration)
        try await eventually("Library open") { !model.transitioning }
        XCTAssertNil(model.hostError)
        let library = try XCTUnwrap(model.library)
        try await eventually("Library root page") { library.canBrowse }
        return model
    }

    private func openPairModel(_ fixture: LibraryRemuxFixture) async throws
        -> (MediaStageTestDriver, LibraryPresentation, LibraryEntry) {
        let model = try await openModel(fixture.configuration)
        let library = try XCTUnwrap(model.library)
        let entry = try entry(fixture.itemId, in: library)
        XCTAssertEqual(entry.file?.hash, fixture.original.hash)
        XCTAssertEqual(entry.file?.size, try XCTUnwrap(UInt64(fixture.original.size)))
        return (model, library, entry)
    }

    private func entry(_ id: String, in presentation: LibraryPresentation) throws -> LibraryEntry {
        try XCTUnwrap(presentation.state.entries.first { $0.itemId == id })
    }

    private func probe(_ model: MediaStageTestDriver, entry: LibraryEntry, fixture: LibraryRemuxFixture) async throws {
        XCTAssertTrue(model.canProbeLibraryEntry(entry), "Explicit Probe cannot depend on a name or MIME hint")
        model.probeLibraryVideo(entry)
        XCTAssertTrue(model.transitioning, "The explicit Probe must enter its owned transition")
        XCTAssertTrue(model.remuxPending, "Waiting for an idle model is not a Probe receipt")
        try await eventually("actual Rust Probe receipt", seconds: 260) { !model.transitioning }
        XCTAssertNil(model.remuxError)
        XCTAssertNil(model.hostError)
        XCTAssertTrue(model.isOpen)
        XCTAssertEqual(model.libraryInfo?.representation, .original)
        XCTAssertFalse(model.remuxOutputReceived)
        assertNoRenderer(model)
        XCTAssertTrue(model.remuxSelection.isEmpty)
        assertStreams(model.remuxStreams, fixture: fixture)
    }

    private func assertStreams(_ streams: [LibraryVideoStream], fixture: LibraryRemuxFixture,
                               file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertFalse(streams.isEmpty, file: file, line: line)
        XCTAssertLessThanOrEqual(streams.count, 128, file: file, line: line)
        XCTAssertEqual(streams.map(\.index), fixture.streams.map(\.index), file: file, line: line)
        XCTAssertEqual(streams.map { kind($0.kind) }, fixture.streams.map(\.kind), file: file, line: line)
        XCTAssertEqual(streams.map(\.codec), fixture.streams.map(\.codec), file: file, line: line)
        for stream in streams {
            XCTAssertFalse(stream.timeBase.isEmpty, file: file, line: line)
            if let width = stream.width { XCTAssertGreaterThan(width, 0, file: file, line: line) }
            if let height = stream.height { XCTAssertGreaterThan(height, 0, file: file, line: line) }
            if let sampleRate = stream.sampleRate { XCTAssertGreaterThan(sampleRate, 0, file: file, line: line) }
            if let channels = stream.channels { XCTAssertGreaterThan(channels, 0, file: file, line: line) }
        }
    }

    private func kind(_ kind: LibraryVideoStreamKind) -> String {
        switch kind {
        case .video: return "Video"
        case .audio: return "Audio"
        case .subtitle: return "Subtitle"
        case .other: return "Other"
        }
    }

    private func audioVideoIndices(_ fixture: LibraryRemuxFixture) throws -> [UInt32] {
        let video = try XCTUnwrap(fixture.streams.first { $0.kind == "Video" })
        let audio = try XCTUnwrap(fixture.streams.first { $0.kind == "Audio" })
        XCTAssertNotEqual(video.index, audio.index)
        XCTAssertLessThanOrEqual(max(video.index, audio.index), 127)
        return [video.index, audio.index].sorted()
    }

    private func assertNoRenderer(_ model: MediaStageTestDriver, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(model.video, file: file, line: line)
        XCTAssertNil(model.image, file: file, line: line)
        XCTAssertNil(model.comic, file: file, line: line)
        XCTAssertNil(model.libraryImage, file: file, line: line)
    }

    private func assertDrained(_ report: LibraryCloseReport, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(report.firstError, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty, file: file, line: line)
        XCTAssertTrue(report.mediaDrained, file: file, line: line)
        XCTAssertTrue(report.cacheClosed, file: file, line: line)
        XCTAssertTrue(report.clientLocalDrained, file: file, line: line)
        XCTAssertEqual(report.hostClosed, true, file: file, line: line)
        // clientCleanupAcknowledged remains separate; false is never a drain receipt.
    }

    private func mount(_ controller: UIViewController) throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.rootViewController = controller
        window.makeKeyAndVisible()
        self.window = window
    }

    private func eventually(_ stage: String, seconds: Int = 20,
                            _ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(seconds)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for \(stage); no completion or drain is inferred")
                throw NSError(domain: "LibraryRemuxContracts", code: 1,
                    userInfo: [NSLocalizedDescriptionKey: stage])
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
