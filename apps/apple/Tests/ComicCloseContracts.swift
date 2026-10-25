import CryptoKit
import Foundation
import SwiftUI
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Only an actual page read after successful index/first-page display is held.
private actor ComicPayloadGate {
    struct Observation: Sendable {
        var entered = false
        var cancelled = false
        var drained = false
        var sourceClosed = false
    }
    private var armed = false
    private var released = false
    private var continuation: CheckedContinuation<Void, Never>?
    private var observation = Observation()

    func arm() { armed = true }
    func wait(_ cancellation: MediaReadCancellation) async throws -> Bool {
        guard armed else { return false }
        armed = false
        observation.entered = true
        // This proves the Rust archive reader was actually polled and signalled cancellation;
        // creating the caller's close Task is not considered evidence.
        try await cancellation.cancelled()
        observation.cancelled = cancellation.isCancelled()
        if !released { await withCheckedContinuation { continuation = $0 } }
        return true
    }
    func release() { released = true; continuation?.resume(); continuation = nil }
    func didDrain() { observation.drained = true }
    func didClose() { observation.sourceClosed = true }
    func snapshot() -> Observation { observation }
}

/// Real original CBZ bytes via FileHandle and the generated callback interface.
/// The failing case closes the held native handle before read, producing real I/O failure.
private final class ComicFileSource: MediaByteSource {
    let gate = ComicPayloadGate()
    private let url: URL
    private let descriptorValue: SourceDescriptor
    private let failPageRead: Bool

    init(url: URL, failPageRead: Bool) throws {
        self.url = url; self.failPageRead = failPageRead
        let bytes = try Data(contentsOf: url)
        let hash = SHA256.hash(data: bytes).map { String(format: "%02x", $0) }.joined()
        guard hash == "0fda8da4a0a75021bf2b42a602f0cf9248eb7d71a283c54d25b08b729d177cd5" else {
            throw NSError(domain: "ComicCloseContracts.OriginalCBZ", code: 1)
        }
        descriptorValue = SourceDescriptor(identity: .versioned(sourceId: "m11-comic-file", version: hash),
            size: UInt64(bytes.count), representation: .original, channel: .pinned)
    }
    func descriptor() -> SourceDescriptor { descriptorValue }
    func readAt(offset: UInt64, length: UInt32, cancellation: MediaReadCancellation) async throws -> SourceRead {
        guard length <= 256 * 1024, offset + UInt64(length) <= descriptorValue.size else { throw MediaError.InvalidInput }
        let handle: FileHandle
        do { handle = try FileHandle(forReadingFrom: url) } catch { throw MediaError.Io }
        defer { try? handle.close() }
        let held = try await gate.wait(cancellation)
        do {
            if held && failPageRead { try handle.close() }
            try handle.seek(toOffset: offset)
            let bytes = try handle.read(upToCount: Int(length)) ?? Data()
            if held { await gate.didDrain() }
            // Rust checks cancellation after this actual, uninterruptible read.
            return SourceRead(source: descriptorValue, bytes: bytes)
        } catch {
            if held { await gate.didDrain() }
            throw MediaError.Io
        }
    }
    func renew(cancellation: MediaReadCancellation) async throws -> SourceDescriptor { throw MediaError.Unsupported }
    func close() async throws { await gate.didClose() }
}

@MainActor
final class ComicCloseContracts: XCTestCase {
    private var window: UIWindow?
    private var source: ComicFileSource?
    private var media: TroveMediaSession?
    private var comic: ComicPresentation?

    override func tearDown() async throws {
        // Failure cleanup cannot release the test gate until assertions ended.
        await source?.gate.release()
        _ = try? media?.command(command: .close)
        try? await comic?.close()
        try? await media?.close()
        window?.isHidden = true; window?.rootViewController = nil; window = nil
        source = nil; comic = nil; media = nil
    }

    func testIndexedComicCloseActuallyCancelsPayloadBeforeDrain() async throws {
        try await closeHeldPage(failRead: false)
    }
    func testIndexedComicCloseRetainsNativeFileFailureAfterCancellation() async throws {
        try await closeHeldPage(failRead: true)
    }

    private func closeHeldPage(failRead: Bool) async throws {
        let root = ProcessInfo.processInfo.environment["TROVE_M11_CORPUS"].map { URL(fileURLWithPath: $0) }
            ?? FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0].appendingPathComponent("M11")
        let source = try ComicFileSource(url: root.appendingPathComponent("comic/pages.cbz"), failPageRead: failRead)
        self.source = source
        let media = try TroveMediaSession.openSource(source: source); self.media = media
        let comic = ComicPresentation(media: media, format: .zip) { error in XCTFail("Unexpected pre-close error: \(error)") }
        self.comic = comic
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.rootViewController = UIHostingController(rootView: Form { ComicReaderControls(presentation: comic) })
        window.makeKeyAndVisible(); self.window = window
        try await eventually { comic.pages.first?.image.state.phase == .submitted }
        XCTAssertEqual(comic.index?.pages.map(\.name), ["page-1.png", "page-2.jpg", "page-3-broken.png", "page-10.png"])
        await source.gate.arm()
        comic.layout(.doublePage, direction: .leftToRight)
        try await eventually { (await source.gate.snapshot()).entered }
        try await eventually { comic.pages.first?.image.state.phase == .submitted }
        XCTAssertEqual(comic.state?.visible, [0, 1])
        XCTAssertEqual(comic.pages.count, 1, "second page is a pending real payload")
        let firstPage = try XCTUnwrap(comic.pages.first)
        let evidence = try JSONSerialization.jsonObject(with: AppleImageEvidence.capture(firstPage.image.pipeline)) as! [String: Any]
        let pixels = try XCTUnwrap(evidence["quadrantRgba"] as? [[Int]])
        let expected = [[220, 32, 32, 255], [32, 200, 32, 255], [32, 64, 220, 255], [230, 210, 32, 255]]
        XCTAssertEqual(pixels.count, expected.count)
        for (index, pixel) in pixels.enumerated() {
            for (channel, value) in pixel.enumerated() { XCTAssertLessThanOrEqual(abs(value - expected[index][channel]), 3) }
        }
        var settled = false
        var failure: Error?
        let close = Task { @MainActor in
            do { try await comic.close() } catch { failure = error }
            settled = true
        }
        // No manual release until the actual generated Rust cancellation token fires.
        try await eventually { (await source.gate.snapshot()).cancelled }
        try await eventually { media.snapshot().phase == .closing }
        let pending = await source.gate.snapshot()
        XCTAssertFalse(pending.drained)
        XCTAssertFalse(pending.sourceClosed)
        XCTAssertFalse(settled)
        XCTAssertEqual(media.snapshot().phase, .closing)
        XCTAssertNil(media.snapshot().closeResult)
        XCTAssertGreaterThan(media.snapshot().budget.resources, 0)
        XCTAssertGreaterThan(media.snapshot().budget.compressedBytes, 0)
        // Independent returned images may truly drain while the page File read
        // still holds the parent close open. Keep its generated handles to inspect.
        try await eventually { firstPage.image.pipeline.imageView.image == nil && comic.pages.isEmpty }
        XCTAssertEqual(firstPage.media.snapshot().budget.resources, 0)
        XCTAssertGreaterThan(media.snapshot().budget.resources, 0)
        await source.gate.release()
        try await eventually { settled }
        await close.value
        let final = await source.gate.snapshot()
        XCTAssertTrue(final.drained)
        XCTAssertTrue(final.sourceClosed)
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(media.snapshot().budget.decodedBytes, 0)
        XCTAssertEqual(media.snapshot().budget.inFlight, 0)
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertNil(firstPage.image.pipeline.imageView.image)
        if failRead {
            XCTAssertEqual(failure as? ComicError, .Io)
            XCTAssertEqual(media.snapshot().closeResult?.firstError, .Io)
            do { try await comic.close(); XCTFail("Repeated archive close lost its failure") }
            catch { XCTAssertEqual(error as? ComicError, .Io) }
            do { try await media.close().requireSuccess(); XCTFail("Repeated source close lost its failure") }
            catch { XCTAssertEqual(error as? MediaError, .Io) }
        } else {
            XCTAssertNil(failure)
            XCTAssertNil(media.snapshot().closeResult?.firstError)
            XCTAssertEqual(media.snapshot().closeResult?.cleanupErrors.count, 0)
            XCTAssertEqual(media.snapshot().closeResult?.omittedCleanupErrors, 0)
            try await media.close().requireSuccess()
        }
    }

    private func eventually(_ predicate: @MainActor () async -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !(await predicate()) {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for real payload cancellation/drain")
                throw NSError(domain: "ComicCloseContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
