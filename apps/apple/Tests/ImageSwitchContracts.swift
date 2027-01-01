#if targetEnvironment(macCatalyst)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Run alone after workspace_fixture seed-images NEW_ROOT, using the isolated
/// InteractiveQueryContracts launch arguments, TROVE_E03_PLATFORM_SOCK and the
/// printed TROVE_E03_EPOCH. TROVE_E03_IMAGES=diagnostic measures demand opens.
/// TROVE_E03_IMAGES=prefetch uses the production bidirectional handoff.
@MainActor
final class ImageSwitchContracts: XCTestCase {
    private func openZoomHost(_ root: URL) async throws -> UiHostController {
        let library = try await TroveLibrary.initializeLocal(
            root: root.appendingPathComponent("library").path, workspaceId: "zoom")
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "node-zoom",
            commandStorePath: root.appendingPathComponent("commands.sqlite").path)
        let config = TroveLaunchConfiguration(workspaceId: "zoom", storeDir: root.path, nodeId: "node-zoom")
        return try await UiHostController.open(appDriver: app, library: library, uiApp: app, launchConfiguration: config)
    }

    func testImageDoubleTapBeforeSurfaceMountPreservesSplit() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let host = try await openZoomHost(root)
        do {
            try await checkDoubleTapBeforeMount(host)
        } catch {
            _ = await host.closeAll()
            throw error
        }
        let result = await host.closeAll()
        XCTAssertTrue(result.clean, "\(result.errors)")
    }

    private func checkDoubleTapBeforeMount(_ host: UiHostController) async throws {
        // A binding without a local file keeps the selected target independent of decoder timing.
        func binding(_ index: Int, kind: MediaItemKind) -> MediaPaneBinding {
            MediaPaneBinding(title: "Item \(index)", rowId: "row-\(index)", workId: nil,
                artifactId: nil, bindingId: nil, fileId: "file-\(index)",
                expectedHash: String(format: "%064x", index), expectedSize: 1024,
                aliasOccurrence: nil, mediaKind: kind)
        }
        let image = binding(1, kind: .image)
        let source = try XCTUnwrap(host.workspaceSnapshot?.tabs["recent_imports"]?.root.collectPanes().first)
        let split = await host.dispatchWorkspace(
            .doubleClickMedia(tabId: "recent_imports", paneId: source.paneId, media: image))
        let tabId = try XCTUnwrap(split?.activeTabId)
        let tab = try XCTUnwrap(split?.tabs[tabId])
        XCTAssertTrue(tab.isSplitTab)
        let paneId = try XCTUnwrap(tab.root.collectPanes().first { $0.mediaState != nil }?.paneId)
        let stage = MediaStageViewController(host: host, tabId: tabId, paneId: paneId)
        stage.loadViewIfNeeded()
        let doubleTap = NSSelectorFromString("handleStageDoubleTapped")
        XCTAssertTrue(stage.responds(to: doubleTap))
        await stage.openMediaSequenceFromWorkspace(.flat(items: [image.workspaceTarget(tabId: tabId)]),
            groupIndex: 0, memberIndex: 0, tabId: tabId)
        let spec = try XCTUnwrap(stage.currentControlsSpec)
        XCTAssertEqual(spec.mediaKind, .image)
        XCTAssertTrue(spec.supportsDoubleClickMaximize)
        XCTAssertNil(stage.imagePresentation)
        XCTAssertNil(host.workspaceSnapshot?.tabs[tabId]?.maximizedPaneId)
        var maximizedDuringImageTap = false
        let token = host.observeWorkspace { snapshot in
            if snapshot.tabs[tabId]?.maximizedPaneId != nil { maximizedDuringImageTap = true }
        }
        _ = stage.perform(doubleTap)
        // Cross a main-actor turn and a workspace revision before switching the target.
        await Task.yield()
        let otherPane = try XCTUnwrap(tab.root.collectPanes().first { $0.viewState != nil })
        _ = await host.dispatchWorkspace(.focusPane(tabId: tabId, paneId: otherPane.paneId))
        let video = binding(2, kind: .video)
        await stage.openMediaSequenceFromWorkspace(.flat(items: [video.workspaceTarget(tabId: tabId)]),
            groupIndex: 0, memberIndex: 0, tabId: tabId)
        host.removeWorkspaceObserver(token)
        XCTAssertFalse(maximizedDuringImageTap, "An image double tap without a surface must not maximize the pane")
        guard !maximizedDuringImageTap else { return }
        XCTAssertEqual(stage.currentControlsSpec?.mediaKind, .video)
        _ = stage.perform(doubleTap)
        let deadline = ContinuousClock.now + .seconds(5)
        while !stage.isMaximized && ContinuousClock.now < deadline {
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTAssertEqual(host.workspaceSnapshot?.tabs[tabId]?.maximizedPaneId, paneId)
    }

    func testStillImagePhysicalZoomAndGestureContinuity() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: root, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: root) }
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let clock = QueryClock()
        try clock.start(scene)
        defer { clock.stop() }
        let host = try await openZoomHost(root)
        let stage = MediaStageViewController(host: host, tabId: "recent_imports", paneId: "zoom-pane")
        let window = UIWindow(windowScene: scene)
        window.rootViewController = stage
        window.makeKeyAndVisible()
        defer { window.isHidden = true; window.rootViewController = nil }
        do {
            try await checkStillZoom(stage, window, root, clock)
        } catch {
            host.unregisterMediaParticipant(paneId: "zoom-pane")
            try? await stage.imagePresentation?.close()
            _ = try? await stage.mediaSession?.close()
            _ = await host.closeAll()
            throw error
        }
        host.unregisterMediaParticipant(paneId: "zoom-pane")
        try await stage.imagePresentation?.close()
        try await stage.mediaSession?.close().requireSuccess()
        let result = await host.closeAll()
        XCTAssertTrue(result.clean, "\(result.errors)")
    }

    private func checkStillZoom(
        _ stage: MediaStageViewController, _ window: UIWindow, _ root: URL, _ clock: QueryClock
    ) async throws {
        func attach(_ size: CGSize) async throws -> ImagePresentation {
            let format = UIGraphicsImageRendererFormat()
            format.scale = 1
            let url = root.appendingPathComponent("\(UUID().uuidString).png")
            try UIGraphicsImageRenderer(size: size, format: format).pngData { context in
                UIColor.orange.setFill()
                context.fill(CGRect(origin: .zero, size: size))
            }.write(to: url)
            try await stage.attachLocalFileSession(url: url)
            window.layoutIfNeeded()
            let image = try XCTUnwrap(stage.imagePresentation)
            try await clock.until("current image") {
                let state = image.pipeline.snapshot()
                return state.phase == .submitted && state.submitted?.generation == state.generation
                    && image.pipeline.imageView.image != nil
            }
            return image
        }
        func find(_ id: String, in view: UIView) -> UIView? {
            if view.accessibilityIdentifier == id { return view }
            for child in view.subviews {
                if let hit = find(id, in: child) { return hit }
            }
            return nil
        }
        let image = try await attach(CGSize(width: 60, height: 41))
        let view = image.pipeline.imageView
        let surface = try XCTUnwrap(view.superview as? ImageStageView)
        let hud = try XCTUnwrap(find("trove.media.zoom.label", in: stage.view) as? UILabel)
        let plus = try XCTUnwrap(find("trove.media.zoom.in", in: stage.view) as? UIButton)
        func pixels() -> CGSize {
            window.layoutIfNeeded()
            let frame = view.convert(view.bounds, to: window)
            let raster = view.image!.size
            let fit = min(frame.width / raster.width, frame.height / raster.height) * window.screen.scale
            return CGSize(width: raster.width * fit, height: raster.height * fit)
        }
        let initial = pixels()
        XCTAssertGreaterThan(initial.width, 60)
        stage.performStillZoomAction(.actualSize100)
        XCTAssertEqual(pixels().width, 60, accuracy: 1)
        XCTAssertEqual(pixels().height, 41, accuracy: 1)
        XCTAssertEqual(hud.text, "100%")
        let pinch = try XCTUnwrap(surface.gestureRecognizers?.compactMap { $0 as? UIPinchGestureRecognizer }.first)
        pinch.scale = 1.625
        _ = surface.perform(NSSelectorFromString("pinch:"), with: pinch)
        XCTAssertEqual(image.pipeline.snapshot().viewport?.zoom, 1.625)
        plus.sendActions(for: .touchUpInside)
        XCTAssertEqual(image.pipeline.snapshot().viewport?.zoom, 2.03125)
        XCTAssertEqual(hud.text, "203%")
        image.zoom(1.625)
        stage.performStillZoomAction(.zoomIn)
        XCTAssertEqual(image.pipeline.snapshot().viewport?.zoom, 2.03125)
        let taps = [surface, surface.superview].compactMap { $0 }.flatMap { $0.gestureRecognizers ?? [] }
        XCTAssertEqual(taps.compactMap { $0 as? UITapGestureRecognizer }.filter { $0.numberOfTapsRequired == 2 }.count, 1)
        _ = stage.perform(NSSelectorFromString("handleStageDoubleTapped"))
        XCTAssertEqual(hud.text, "Fit")
        XCTAssertEqual(pixels().width, initial.width, accuracy: 1)
        _ = stage.perform(NSSelectorFromString("handleStageDoubleTapped"))
        XCTAssertEqual(hud.text, "100%")
        XCTAssertEqual(pixels().width, 60, accuracy: 1)
        stage.performStillZoomAction(.resetZoom)
        XCTAssertEqual(hud.text, "Fit")
        let viewport = try XCTUnwrap(image.pipeline.snapshot().viewport)
        let next = try await attach(CGSize(width: CGFloat(viewport.width) + 1, height: 80))
        XCTAssertEqual(hud.text, "Fit")
        stage.performStillZoomAction(.actualSize100)
        let current = try XCTUnwrap(next.pipeline.snapshot().viewport)
        XCTAssertEqual(current.zoom, Double(viewport.width + 1) / Double(current.width), accuracy: 0.00001)
    }

    func testE03ImageSwitchDemandBaseline() async throws {
        try await runSwitches(prefetch: false)
    }

    func testE03ImageSwitchPrefetch() async throws {
        try await runSwitches(prefetch: true)
    }

    private static func acceptsHitSample(count: Int, p95: Double?) -> Bool {
        count >= 100 && (p95 ?? .infinity) <= 150
    }

    func testPrefetchGateRequiresOneHundredMeasuredHits() {
        XCTAssertFalse(Self.acceptsHitSample(count: 1, p95: 1))
        XCTAssertFalse(Self.acceptsHitSample(count: 99, p95: 100))
        XCTAssertFalse(Self.acceptsHitSample(count: 100, p95: nil))
        XCTAssertFalse(Self.acceptsHitSample(count: 100, p95: 150.01))
        XCTAssertTrue(Self.acceptsHitSample(count: 100, p95: 150))
    }

    private func runSwitches(prefetch: Bool) async throws {
        guard ProcessInfo.processInfo.environment["TROVE_E03_IMAGES"] == (prefetch ? "prefetch" : "diagnostic") else {
            throw XCTSkip("Requires the isolated E03 image fixture")
        }
        try await InteractiveQueryContracts.withIsolatedHost { host, root, clock, epoch in
            host.disableImagePrefetchForTesting = !prefetch
            try await self.measure(host, root, clock, epoch, prefetch: prefetch)
        }
    }

    private func measure(
        _ host: UiHostController, _ root: WorkspaceRootViewController, _ clock: QueryClock, _ epoch: String, prefetch: Bool
    ) async throws {
        let tab = "recent_imports"
        _ = await host.dispatchWorkspace(.selectTab(tabId: tab))
        let tree = root.paneTreeController
        guard case let .leaf(leaf)? = host.workspaceSnapshot?.tabs[tab]?.root,
              let pane = tree.viewPaneController(for: leaf.paneId)
        else { throw Failure("Expected fresh recent imports pane") }
        try await clock.until("E03 image fixture", timeout: 30) {
            guard let page = pane.currentSnapshot, page.phase == .ready, page.readVersion?.epoch == epoch,
                  !page.hasPrevious, !page.search.isActive, page.layout == .list,
                  let first = page.rows.first, first.title == "E03 Image 000",
                  page.selection == nil || page.selection == first.rowId
            else { return false }
            return pane.compactListCollectionView.visibleCells.contains {
                $0.accessibilityIdentifier == "trove.view.list.row.\(first.rowId)"
            }
        }

        func activeStage() -> MediaStageViewController? {
            guard let tab = host.workspaceSnapshot?.activeTab, tab.isSplitTab,
                  let media = tab.root.collectPanes().first(where: { $0.mediaState != nil })
            else { return nil }
            return tree.mediaStageController(for: media.paneId)
        }

        // Use a fixed sequence, including every miss. Do not wait for prefetch readiness.
        let switchCount = 300
        let reverseCount = 25
        var reverseHits = 0
        var generations = Set<UInt64>()
        var originals = Set<String>()
        var switches = [Double]()
        var stage: MediaStageViewController?
        var hits = [Double]()
        var misses = [Double]()
        func p95(_ samples: [Double]) -> Double? {
            samples.isEmpty ? nil : samples.sorted()[(95 * samples.count + 99) / 100 - 1]
        }
        func metric(_ samples: [Double]) -> String {
            p95(samples).map { String($0) } ?? "unavailable"
        }
        defer {
            let unknown = switches.count - hits.count - misses.count
            let accepted = prefetch && reverseHits > 0 && generations.count == switchCount + reverseCount + 1
                && switches.count == switchCount && unknown == 0
                && Self.acceptsHitSample(count: hits.count, p95: p95(hits))
            print("E03 images switches=\(switches.count) missing=\(switchCount - switches.count) "
                + "demandP95Ms=\(metric(prefetch ? [] : switches)) prefetchHits=\(hits.count) "
                + "prefetchMisses=\(misses.count) unclassified=\(unknown) missP95Ms=\(metric(misses)) "
                + "reverseHits=\(reverseHits) hitP95Ms=\(metric(hits)) thresholdMs=150 accepted=\(accepted)")
        }
        for step in 0...(switchCount + reverseCount) {
            let reversing = step > switchCount
            let ordinal = reversing ? 2 * switchCount - step : step
            let start = CACurrentMediaTime()
            if let stage {
                if reversing { stage.performNavigatePrevItem() }
                else { stage.performNavigateNextItem() }
            } else {
                pane.openOrPreviewSelectedRow()
            }
            try await clock.until("image presentation \(ordinal)") {
                guard let current = activeStage(), stage == nil || current === stage,
                      let snapshot = current.currentSnapshot,
                      let generation = snapshot.activeMediaGeneration, generation == snapshot.mediaGeneration,
                      !generations.contains(generation), let target = snapshot.currentTarget,
                      target.mediaKind == .image, originals.contains(target.expectedHash) == reversing,
                      let info = current.libraryMedia?.info(), info.representation == .original,
                      info.itemId == target.fileId, let pipeline = current.imagePresentation?.pipeline,
                      self.presented(pipeline, target: target, ordinal: ordinal)
                else { return false }
                stage = current
                generations.insert(generation)
                originals.insert(target.expectedHash)
                return true
            }
            let elapsed = (CACurrentMediaTime() - start) * 1000
            if ordinal == 0 {
                print("E03 images firstPresentationMs=\(elapsed)")
            } else {
                // Keep the 300-switch forward benchmark independent of the return trip.
                if !reversing { switches.append(elapsed) }
                if prefetch {
                    guard let pipeline = stage?.imagePresentation?.pipeline,
                          let receipt = pipeline.inputReceipt,
                          let snapshot = stage?.currentSnapshot, receipt.mediaGeneration == snapshot.mediaGeneration,
                          let target = snapshot.currentTarget, receipt.itemId == target.fileId,
                          receipt.hash == target.expectedHash,
                          (receipt.prefetchedBytes > 0) == (pipeline.maximumRead == 0),
                          receipt.prefetchedBytes == 0 || receipt.prefetchedBytes == target.expectedSize
                    else { throw Failure("Missing or mismatched Rust input receipt at switch \(ordinal)") }
                    let hit = receipt.prefetchedBytes > 0
                    if reversing {
                        if hit { reverseHits += 1 }
                    } else if hit { hits.append(elapsed) } else { misses.append(elapsed) }
                    print("E03 images switch=\(step) reverse=\(reversing) elapsedMs=\(elapsed) hit=\(hit) prefetchedBytes=\(receipt.prefetchedBytes)")
                } else {
                    XCTAssertNil(stage?.imagePresentation?.pipeline.inputReceipt)
                    print("E03 images switch=\(step) reverse=\(reversing) demandMs=\(elapsed) prefetch=disabled")
                }
            }
        }
        XCTAssertEqual(switches.count, switchCount)
        XCTAssertEqual(originals.count, switchCount + 1)
        if prefetch {
            XCTAssertGreaterThan(reverseHits, 0, "No verified previous-image handoff in the return trip")
            XCTAssertEqual(hits.count + misses.count, switchCount)
            XCTAssertTrue(Self.acceptsHitSample(count: hits.count, p95: p95(hits)),
                          "Need at least 100 verified hits within the P95 limit, got \(hits.count) hits")
        }
    }

    // Sample the foreground presentation layer on a display callback. This
    // measures UIKit presentation, not physical scanout or hardware input.
    private func presented(_ pipeline: AppleImagePipeline, target: MediaOpenTarget, ordinal: Int) -> Bool {
        let state = pipeline.snapshot()
        let view = pipeline.imageView
        guard state.source.identity == .cas(hash: target.expectedHash), state.source.size == target.expectedSize,
              state.source.representation == .original, state.metadata?.width == UInt32(1024 + ordinal),
              state.metadata?.height == 768, state.phase == .submitted,
              let receipt = state.submitted, receipt.generation == state.generation,
              pipeline.realDecodes > 0,
              pipeline.maximumRead > 0 || pipeline.inputReceipt?.prefetchedBytes == target.expectedSize,
              let window = view.window, window.isKeyWindow, window.windowScene?.activationState == .foregroundActive,
              window.rootViewController?.presentedViewController == nil,
              let screen = window.layer.presentation(), let layer = view.layer.presentation(),
              let image = view.image?.cgImage, layer.contents as AnyObject? === image,
              image.width == Int(receipt.width), image.height == Int(receipt.height),
              let surface = view.superview as? ImageStageView
        else { return false }

        let point = layer.convert(CGPoint(x: layer.bounds.midX, y: layer.bounds.midY), to: screen)
        var node: UIView? = view
        while let current = node {
            guard !current.isHidden, current.alpha > 0.01, let rendered = current.layer.presentation(),
                  !rendered.isHidden, rendered.opacity > 0.01, !rendered.bounds.isEmpty,
                  !current.clipsToBounds || rendered.bounds.contains(rendered.convert(point, from: screen))
            else { return false }
            node = current.superview
        }
        guard window.hitTest(point, with: nil)?.isDescendant(of: surface) == true else { return false }

        // The fixture is a solid RGB PNG. Reject a stale image even if the
        // stage and the Rust session have already advanced to the new target.
        guard let space = CGColorSpace(name: CGColorSpace.sRGB),
              let context = CGContext(data: nil, width: 1, height: 1, bitsPerComponent: 8, bytesPerRow: 4,
                                      space: space, bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
                                          | CGBitmapInfo.byteOrder32Big.rawValue)
        else { return false }
        context.interpolationQuality = .none
        context.draw(image, in: CGRect(x: 0, y: 0, width: 1, height: 1))
        guard let pixel = context.data?.assumingMemoryBound(to: UInt8.self) else { return false }
        let expected = [ordinal % 10 * 24, ordinal / 10 % 10 * 24, ordinal / 100 * 64 + 32]
        return expected.indices.allSatisfy { abs(Int(pixel[$0]) - expected[$0]) <= 3 }
    }

    private struct Failure: Error, CustomStringConvertible {
        let description: String
        init(_ description: String) { self.description = description }
    }
}
#endif
