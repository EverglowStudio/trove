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
