#if targetEnvironment(macCatalyst)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Run alone after workspace_fixture seed-images NEW_ROOT, using the isolated
/// InteractiveQueryContracts launch arguments, TROVE_E03_PLATFORM_SOCK and the
/// printed TROVE_E03_EPOCH. TROVE_E03_IMAGES=diagnostic measures demand opens.
/// No E03 hit verdict is possible until the original-image path reports consumption.
@MainActor
final class ImageSwitchContracts: XCTestCase {
    func testE03ImageSwitchDemandBaseline() async throws {
        guard let mode = ProcessInfo.processInfo.environment["TROVE_E03_IMAGES"] else {
            throw XCTSkip("Requires the isolated E03 image fixture")
        }
        guard mode == "diagnostic" else {
            throw Failure("Only TROVE_E03_IMAGES=diagnostic is supported without prefetch receipts")
        }
        try await InteractiveQueryContracts.withIsolatedHost { host, root, clock, epoch in
            try await self.measure(host, root, clock, epoch)
        }
    }

    private func measure(
        _ host: UiHostController, _ root: WorkspaceRootViewController, _ clock: QueryClock, _ epoch: String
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

        var generations = Set<UInt64>()
        var originals = Set<String>()
        var switches = [Double]()
        var stage: MediaStageViewController?
        // ImageReceipt covers a submitted frame. BudgetUsage.prefetchInFlight is
        // neither target-specific nor a receipt that a prefetched original was used.
        defer {
            let sorted = switches.sorted()
            let p95 = sorted.isEmpty ? "unavailable" : String(sorted[(95 * sorted.count + 99) / 100 - 1])
            print("E03 images switches=\(sorted.count) missing=\(100 - sorted.count) demandP95Ms=\(p95) "
                + "prefetchHits=unavailable prefetchMisses=unavailable unclassified=\(sorted.count) "
                + "hitP95Ms=unavailable thresholdMs=150 accepted=false")
        }
        for ordinal in 0...100 {
            let start = CACurrentMediaTime()
            if let stage {
                stage.performNavigateNextItem()
            } else {
                pane.openOrPreviewSelectedRow()
            }
            try await clock.until("image presentation \(ordinal)") {
                guard let current = activeStage(), stage == nil || current === stage,
                      let snapshot = current.currentSnapshot,
                      let generation = snapshot.activeMediaGeneration, generation == snapshot.mediaGeneration,
                      !generations.contains(generation), let target = snapshot.currentTarget,
                      target.mediaKind == .image, !originals.contains(target.expectedHash),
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
                switches.append(elapsed)
                print("E03 images switch=\(ordinal) demandMs=\(elapsed) prefetch=unclassified")
            }
        }
        XCTAssertEqual(switches.count, 100)
        XCTAssertEqual(originals.count, 101)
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
              pipeline.maximumRead > 0, pipeline.realDecodes > 0,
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
        let expected = [ordinal * 2, 240 - ordinal * 2, ordinal.isMultiple(of: 2) ? 32 : 224]
        return expected.indices.allSatisfy { abs(Int(pixel[$0]) - expected[$0]) <= 3 }
    }

    private struct Failure: Error, CustomStringConvertible {
        let description: String
        init(_ description: String) { self.description = description }
    }
}
#endif
