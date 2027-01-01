import Combine
import CoreGraphics
import CryptoKit
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Real source/decoder/UI-owner contracts. Screen observation remains a separate run.
@MainActor
final class MediaUIContracts: XCTestCase {
    private var window: UIWindow?
    private var media: TroveMediaSession?
    private var image: ImagePresentation?
    private var comic: ComicPresentation?

    override func tearDown() async throws {
        var failure: Error?
        if let image { do { try await image.close() } catch { failure = error } }
        if let comic { do { try await comic.close() } catch { failure = failure ?? error } }
        if let media { do { try await media.close().requireSuccess() } catch { failure = failure ?? error } }
        window?.isHidden = true; window?.rootViewController = nil; window = nil
        image = nil; comic = nil; media = nil
        if let failure { throw failure }
    }

    func testMediaStageBackendEventsPreserveBothGenerations() async throws {
        let ready = MediaStageIntent.observeBackendReady(mediaGeneration: 7, durationMs: 10_000)
        let end = MediaStageIntent.observeEnded(
            mediaGeneration: 7, backendGeneration: 3, positionMs: 9_994, durationMs: 10_000
        )
        let readyJSON = try JSONSerialization.jsonObject(with: Data(UiJson.encode(ready).utf8)) as? [String: Any]
        XCTAssertEqual(readyJSON?["kind"] as? String, "observe_backend_ready")
        XCTAssertEqual(readyJSON?["duration_ms"] as? Int, 10_000)
        let endJSON = try JSONSerialization.jsonObject(with: Data(UiJson.encode(end).utf8)) as? [String: Any]
        XCTAssertEqual(endJSON?["kind"] as? String, "observe_ended")
        XCTAssertEqual(endJSON?["media_generation"] as? Int, 7)
        XCTAssertEqual(endJSON?["backend_generation"] as? Int, 3)
        XCTAssertEqual(endJSON?["position_ms"] as? Int, 9_994)
        XCTAssertEqual(try UiJson.decode(PlaybackState.self, from: #"{"state":"ended"}"#), .ended)
    }

    func testTransportGestureKeepsDirectionAndRejectsReplacedSeekTargets() async throws {
        func snapshot(_ generation: UInt64, file: String, phase: MediaStageClosePhase = .idle) -> MediaStageSnapshot {
            let target = MediaOpenTarget(
                sessionId: "s", queryGeneration: 1, rowId: "row", title: "clip", workId: nil,
                artifactId: nil, bindingId: nil, fileId: file, expectedHash: "hash", expectedSize: 100,
                aliasOccurrence: nil, mediaKind: .video
            )
            return MediaStageSnapshot(
                paneId: "pane", openId: "test-open", mediaGeneration: generation, currentTarget: target,
                playbackState: .playing, playbackIntent: .playing, closePhase: phase
            )
        }
        let origin = snapshot(7, file: "a")
        let action = origin.playPauseAction
        let json = try JSONSerialization.jsonObject(with: Data(UiJson.encode(action).utf8)) as? [String: Any]
        XCTAssertEqual(json?["kind"] as? String, "set_playback_intent")
        XCTAssertEqual(json?["media_generation"] as? Int, 7)
        XCTAssertEqual(json?["intent"] as? String, "paused")
        XCTAssertTrue(snapshot(7, file: "a").hasSameActiveTarget(as: origin))
        XCTAssertFalse(snapshot(8, file: "a").hasSameActiveTarget(as: origin))
        XCTAssertFalse(snapshot(7, file: "b").hasSameActiveTarget(as: origin))
        XCTAssertFalse(snapshot(7, file: "a", phase: .drainingReads).hasSameActiveTarget(as: origin))
    }

    private func corpus() -> URL {
        if let path = ProcessInfo.processInfo.environment["TROVE_M11_CORPUS"] { return URL(fileURLWithPath: path) }
        return FileManager.default.urls(for: .documentDirectory, in: .userDomainMask)[0].appendingPathComponent("M11")
    }
    private func verified(_ relative: String, sha256: String) throws -> URL {
        let url = corpus().appendingPathComponent(relative)
        let bytes = try Data(contentsOf: url)
        XCTAssertEqual(SHA256.hash(data: bytes).map { String(format: "%02x", $0) }.joined(), sha256)
        return url
    }
    private func fixture(_ relative: String) throws -> URL {
        let manifest = try JSONSerialization.jsonObject(with: Data(contentsOf: corpus().appendingPathComponent("manifest.json"))) as! [String: Any]
        let rows = manifest["samples"] as! [[String: Any]]
        let expected = try XCTUnwrap(rows.first(where: { $0["path"] as? String == relative })?["sha256"] as? String)
        return try verified(relative, sha256: expected)
    }
    private func mount(_ controller: UIViewController) throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.rootViewController = controller
        window.makeKeyAndVisible(); self.window = window
    }
    private func openImage(_ path: String) async throws -> ImagePresentation {
        let media = try await TroveMediaSession.openFile(path: fixture(path).path)
        self.media = media
        let image = try ImagePresentation(media: media) { error in XCTFail("Unexpected image failure: \(error)") }
        self.image = image
        try mount(ImageReaderViewController(presentation: image))
        try await eventually { image.state.phase == .submitted }
        XCTAssertNil(media.snapshot().capabilities)
        return image
    }
    private func pixels(_ image: ImagePresentation) throws -> [[Int]] {
        let data = try AppleImageEvidence.capture(image.pipeline)
        let object = try JSONSerialization.jsonObject(with: data) as! [String: Any]
        return try XCTUnwrap(object["quadrantRgba"] as? [[Int]])
    }
    private func closeImage() async throws {
        try await image?.close(); try await media?.close().requireSuccess()
        XCTAssertEqual(media?.snapshot().budget.resources, 0)
        XCTAssertEqual(media?.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(media?.snapshot().budget.decodedBytes, 0)
        XCTAssertEqual(media?.snapshot().budget.inFlight, 0)
        image = nil; media = nil
        window?.isHidden = true; window = nil
    }

    func testOrientedImagePixelsZoomAndDrain() async throws {
        let image = try await openImage("image/orientation-6.jpg")
        XCTAssertEqual(image.state.metadata?.width, 360)
        XCTAssertEqual(image.state.metadata?.height, 640)
        let expected = [[32, 64, 220, 255], [220, 32, 32, 255], [230, 210, 32, 255], [32, 200, 32, 255]]
        let actual = try pixels(image)
        for (index, pixel) in actual.enumerated() {
            for (channel, value) in pixel.enumerated() { XCTAssertLessThanOrEqual(abs(value - expected[index][channel]), 18) }
        }
        // Exercise consecutive viewport changes while the previous renderer is retiring.
        for _ in 0..<8 {
            let generation = image.state.generation
            image.zoom(2)
            try await eventually { image.state.submitted?.generation == image.state.generation && image.state.generation > generation }
            XCTAssertEqual(image.state.viewport?.zoom, 2)
            image.zoom(1, centerX: 0.5, centerY: 0.5)
            try await eventually { image.state.viewport?.zoom == 1 && image.state.phase == .submitted }
        }
        // Layout can change in the same UI turn as a gesture, before observation catches up.
        let frame = try XCTUnwrap(image.state.viewport)
        let generation = image.state.generation
        image.zoom(2)
        image.resize(CGSize(width: CGFloat(frame.width) / 2, height: CGFloat(frame.height)), scale: 1)
        try await eventually { image.state.generation > generation && image.state.phase == .submitted }
        XCTAssertEqual(image.state.viewport?.zoom, 2)
        try await closeImage()
    }

    func testZoomAndLayoutInOneTurnPreserveTheLastViewport() async throws {
        let image = try await openImage("image/orientation-6.jpg")
        let original = try XCTUnwrap(image.pipeline.snapshot().viewport)
        let size = CGSize(width: original.width == 320 ? 321 : 320, height: 240)
        image.zoom(2, centerX: 0.4, centerY: 0.6)
        image.resize(size, scale: 1)
        image.zoom(3)
        let requested = image.pipeline.snapshot()
        XCTAssertEqual(requested.viewport?.width, UInt32(size.width))
        XCTAssertEqual(requested.viewport?.height, 240)
        XCTAssertEqual(requested.viewport?.zoom, 3)
        XCTAssertEqual(requested.viewport?.centerX, 0.4)
        XCTAssertEqual(requested.viewport?.centerY, 0.6)
        image.resize(size, scale: 1)
        XCTAssertEqual(image.pipeline.snapshot().generation, requested.generation)
        try await eventually {
            image.state.submitted?.generation == image.state.generation && image.state.generation >= requested.generation
        }
        XCTAssertEqual(image.state.viewport?.zoom, 3)
        XCTAssertEqual(image.state.viewport?.centerX, 0.4)
        XCTAssertEqual(image.state.viewport?.centerY, 0.6)
        try await closeImage()
    }

    func testAlphaSurvivesActualImageIOSurface() async throws {
        let image = try await openImage("image/alpha.png")
        for (pixel, expected) in zip(try pixels(image), [0, 64, 128, 255]) { XCTAssertLessThanOrEqual(abs(pixel[3] - expected), 1) }
        try await closeImage()
    }

    func testDisplayClockDrawsGifMarkerThenCloseFencesTheSurface() async throws {
        let image = try await openImage("image/animation.gif")
        image.animate(true)
        var previous: UInt32 = 0
        for _ in 0..<4 {
            try await eventually { image.state.phase == .submitted && (image.state.submitted?.frameIndex ?? 0) > 0 && image.state.submitted?.frameIndex != previous }
            let frame = try XCTUnwrap(image.state.submitted).frameIndex
            let surface = try XCTUnwrap(image.pipeline.imageView.image?.cgImage)
            let data = try XCTUnwrap(surface.dataProvider?.data)
            let bytes = try XCTUnwrap(CFDataGetBytePtr(data))
            let x = Int((Double(frame * 16 + 12) / 384 * Double(surface.width)).rounded(.down))
            let y = Int((120.0 / 216 * Double(surface.height)).rounded(.down))
            let offset = y * surface.bytesPerRow + x * 4
            for channel in 0..<4 { XCTAssertGreaterThanOrEqual(bytes[offset + channel], 245) }
            previous = frame
        }
        try await closeImage()
        XCTAssertNil(image.pipeline.imageView.image)
        XCTAssertEqual(image.state.phase, .closed)
    }

    func testComicRealPagesNaturalIndexDoubleDirectionStripAndClose() async throws {
        let media = try await TroveMediaSession.openFile(path: fixture("comic/pages.cbz").path)
        self.media = media
        let comic = ComicPresentation(media: media, format: .zip) { error in XCTFail("Unexpected archive error: \(error)") }
        self.comic = comic
        try mount(ComicReaderViewController(presentation: comic))
        try await eventually { comic.pages.first?.image.state.phase == .submitted }
        XCTAssertEqual(comic.index?.pages.map(\.name), ["page-1.png", "page-2.jpg", "page-3-broken.png", "page-10.png"])
        comic.layout(.doublePage, direction: .rightToLeft)
        try await eventually { comic.pages.count == 2 && comic.pages.allSatisfy { $0.image.state.phase == .submitted } }
        XCTAssertEqual(comic.state?.visible, [1, 0])
        XCTAssertEqual(comic.pages.first?.image.state.metadata?.width, 360)
        comic.layout(.verticalStrip, direction: .leftToRight)
        comic.strip(offset: 50, height: 100)
        try await eventually { comic.state?.visible == [0, 1] && comic.pages.count == 2 }
        try await comic.close(); try await media.close().requireSuccess()
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(comic.state?.closed, true)
        XCTAssertTrue(comic.pages.isEmpty)
    }

    func testComicRapidStripNavigationKeepsLatestGenerationAndDrains() async throws {
        let media = try await TroveMediaSession.openFile(path: fixture("comic/pages.cbz").path)
        self.media = media
        let comic = ComicPresentation(media: media, format: .zip) { error in XCTFail("Unexpected archive error: \(error)") }
        self.comic = comic
        try mount(ComicReaderViewController(presentation: comic))
        try await eventually { comic.pages.first?.image.state.phase == .submitted }

        var previousGeneration: UInt64?
        var generationRegressed = false
        let observation = comic.$state.compactMap { $0?.generation }.sink { generation in
            if let previousGeneration, generation < previousGeneration { generationRegressed = true }
            previousGeneration = generation
        }
        defer { observation.cancel() }
        comic.layout(.verticalStrip, direction: .leftToRight)
        for rank: UInt32 in [3, 0, 1, 3, 1] { comic.goTo(rank) }
        let latest = try XCTUnwrap(comic.state).generation
        XCTAssertEqual(comic.state?.first, 1)
        try await eventually {
            generationRegressed || (comic.state?.first == 1 && comic.state?.visible == [1]
                && comic.pages.map(\.id) == [1]
                && comic.pages.allSatisfy { $0.image.state.phase == .submitted })
        }
        XCTAssertFalse(generationRegressed)
        XCTAssertGreaterThanOrEqual(try XCTUnwrap(comic.state).generation, latest)
        XCTAssertTrue(comic.pageErrors.isEmpty)
        let displayed = comic.pages
        try await comic.close(); try await media.close().requireSuccess()
        XCTAssertEqual(comic.state?.closed, true)
        XCTAssertTrue(comic.pages.isEmpty)
        for page in displayed {
            XCTAssertNil(page.image.pipeline.imageView.image)
            XCTAssertEqual(page.media.snapshot().budget.resources, 0)
        }
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(media.snapshot().budget.decodedBytes, 0)
        XCTAssertEqual(media.snapshot().budget.inFlight, 0)
    }

    func testSelectedFileThumbnailReplacementDrainsBeforeReopen() async throws {
        let strip = FileThumbnails()
        let archive = try fixture("comic/pages.cbz")
        let alpha = try fixture("image/alpha.png")
        let rotated = try fixture("image/orientation-6.jpg")
        let gif = try fixture("image/animation.gif")
        do {
            strip.show([archive, alpha])
            try await eventually { strip.image(for: alpha) != nil }
            XCTAssertNil(strip.image(for: archive))
            let old = try XCTUnwrap(strip.image(for: alpha))
            let stageHost = UIViewController()
            let stageView = ImageStageView(presentation: old)
            stageView.frame = CGRect(x: 0, y: 0, width: 320, height: 96)
            stageHost.view.addSubview(stageView)
            try mount(stageHost)
            try await eventually { old.state.phase == .submitted }
            XCTAssertNotNil(old.pipeline.imageView.image)

            strip.show([rotated])
            strip.show([])
            strip.show([gif])
            XCTAssertTrue(old.pipeline.imageView.isHidden)
            try await eventually { strip.image(for: gif) != nil }
            XCTAssertNil(strip.image(for: rotated))
            XCTAssertNil(strip.image(for: alpha))
            XCTAssertNil(old.pipeline.imageView.image)
            XCTAssertEqual(old.state.phase, .closed)
            let budget = old.pipeline.budget()
            XCTAssertEqual(budget.resources, 0)
            XCTAssertEqual(budget.compressedBytes, 0)
            XCTAssertEqual(budget.decodedBytes, 0)
            XCTAssertEqual(budget.inFlight, 0)
            let latest = try XCTUnwrap(strip.image(for: gif))
            await strip.close()
            XCTAssertNil(strip.image(for: gif))
            XCTAssertEqual(latest.state.phase, .closed)

            strip.show([rotated])
            try await eventually { strip.image(for: rotated) != nil }
            await strip.close()
            XCTAssertNil(strip.image(for: rotated))
            XCTAssertNil(strip.closeError)
        } catch {
            await strip.close()
            throw error
        }
    }

    func testProductSelectionAndBackgroundDrainWithoutVideoAttachment() async throws {
        let driver = MediaStageTestDriver()
        let surfaceHost = UIViewController()
        try mount(surfaceHost)
        driver.choose(try fixture("image/animation.gif"))
        try await eventually { driver.image != nil && !driver.transitioning }
        let gif = try XCTUnwrap(driver.image)
        let gifStage = ImageReaderView(presentation: gif)
        gifStage.frame = surfaceHost.view.bounds
        surfaceHost.view.addSubview(gifStage)
        try await eventually { gif.state.phase == .submitted }
        gif.animate(true)
        driver.choose(try fixture("image/orientation-6.jpg"))
        try await eventually { driver.image != nil && driver.image !== gif && !driver.transitioning }
        let jpeg = try XCTUnwrap(driver.image)
        gifStage.removeFromSuperview()
        let jpegStage = ImageReaderView(presentation: jpeg)
        jpegStage.frame = surfaceHost.view.bounds
        surfaceHost.view.addSubview(jpegStage)
        try await eventually { jpeg.state.metadata?.width == 360 && !driver.transitioning }
        XCTAssertNil(driver.video)
        driver.setActive(false)
        try await eventually { !driver.isOpen && !driver.transitioning }
        XCTAssertEqual(driver.state?.budget.resources, 0)
        XCTAssertEqual(driver.lastImageState?.phase, .closed)
        XCTAssertNil(driver.hostError)
    }

    func testNativeRar5AndSevenZipPixelsAndSequentialCost() async throws {
        for (name, format, hash) in [
            ("native/rar5-solid.rar", ComicFormat.rar, "86d2d9caa117704c4592e53b2b467462d01da480582790df9756abda5d74e468"),
            ("native/7zip.7z", ComicFormat.sevenZip, "2e3d18828cbcdda1891f8ca287d4ec93cddc0051d2bfb1f9dbe19d92582a6200"),
        ] {
            let source = try await TroveMediaSession.openFile(path: verified(name, sha256: hash).path)
            media = source
            let reader = ComicPresentation(media: source, format: format) { error in XCTFail("Native archive failed: \(error)") }
            comic = reader
            try mount(ComicReaderViewController(presentation: reader))
            try await eventually { reader.pages.first?.image.state.phase == .submitted }
            XCTAssertEqual(reader.info?.access, .sequentialReplay)
            XCTAssertNil(reader.info?.decoderScratchBytes)
            let displayed = reader.pages
            XCTAssertEqual(displayed.first?.page.cost().access, .sequentialReplay)
            XCTAssertNotNil(displayed.first?.image.pipeline.imageView.image?.cgImage)
            try await reader.close(); try await source.close().requireSuccess()
            for page in displayed {
                XCTAssertNil(page.image.pipeline.imageView.image)
                XCTAssertEqual(page.media.snapshot().budget.resources, 0)
            }
            XCTAssertEqual(source.snapshot().budget.resources, 0)
            comic = nil; media = nil
            window?.isHidden = true; window = nil
        }
    }

    private func eventually(
        file: StaticString = #filePath, line: UInt = #line,
        _ predicate: @MainActor () -> Bool
    ) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                let detail = image.map { image in
                    let current = image.pipeline.snapshot()
                    return ", image=\(image.state.phase)/\(current.phase), generation=\(current.generation), "
                        + "submitted=\(String(describing: current.submitted?.generation)), "
                        + "viewport=\(String(describing: current.viewport)), draws=\(image.pipeline.drawSubmissions)"
                } ?? ""
                XCTFail("Timed out waiting for real media source, decoder or drain\(detail)", file: file, line: line)
                throw NSError(domain: "MediaUIContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
