import Combine
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// A supplied receipt, never a fixture provisioner or a source of invented IDs.
private struct LibraryImageFixture: Decodable {
    let root: String
    let workspaceId: String
    let mediaFolderId: String
    let imageItemId: String
    let imageWidth: UInt32
    let imageHeight: UInt32
    let pairingId: String?
    let storedWidth: UInt32?
    let storedHeight: UInt32?
    let exifOrientation: UInt32?
    let previewQuadrantRgba: [[Int]]?

    static func read(_ variable: String) throws -> Self {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment[variable],
            "Supply the coordinator's isolated Library manifest")
        return try JSONDecoder().decode(Self.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    func configuration(paired: Bool) throws -> LibraryConfiguration {
        let location: LibraryLocation
        if paired {
            let pairing = try XCTUnwrap(pairingId, "ROI positive tests require an actual Pair fixture")
            XCTAssertFalse(pairing.isEmpty)
            location = .pair(pairingId: pairing)
        } else { location = .local }
        return LibraryConfiguration(root: URL(fileURLWithPath: root, isDirectory: true),
            workspaceID: workspaceId, location: location)
    }
}

/// Mount the real pure-UIKit image controls in the test viewport.
@MainActor
private final class LibraryImageContractSurfaceViewController: UIViewController {
    private let model: MediaStageTestDriver
    private var cancellables: Set<AnyCancellable> = []
    private var mountedView: UIView?
    private var mountedLibraryImage: LibraryImagePresentation?
    private var mountedImage: ImagePresentation?

    init(model: MediaStageTestDriver) {
        self.model = model
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        model.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
        refresh()
    }

    private func refresh() {
        if let image = model.libraryImage {
            if mountedLibraryImage === image { return }
            clear()
            let reader = LibraryImageReaderView(presentation: image)
            install(reader)
            mountedLibraryImage = image
        } else if let image = model.image {
            if mountedImage === image { return }
            clear()
            let reader = ImageReaderView(presentation: image)
            install(reader)
            mountedImage = image
        } else {
            clear()
        }
    }

    var imageReader: LibraryImageReaderView? { mountedView as? LibraryImageReaderView }

    private func clear() {
        mountedView?.removeFromSuperview()
        mountedView = nil
        mountedLibraryImage = nil
        mountedImage = nil
    }

    private func install(_ child: UIView) {
        child.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(child)
        NSLayoutConstraint.activate([
            child.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            child.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            child.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            child.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
        mountedView = child
    }
}

private enum LibraryImageWaitStage: String {
    case libraryOpened, directoryLoaded, originalOpened, originalSubmitted
    case originalClosing, localUnsupportedClosed, previewVisible
    case operationSettled, detailVisible, currentDetailVisible, libraryClosed
}

@MainActor
final class LibraryImageContracts: XCTestCase {
    private var library: TroveLibrary?
    private var original: TroveLibraryMedia?
    private var renderer: ImagePresentation?
    private var image: LibraryImagePresentation?
    private var model: MediaStageTestDriver?
    private var window: UIWindow?
    private var expectedFailure: LibraryError?

    override func tearDown() async throws {
        var failure: Error?
        if let model {
            model.closeLibrary()
            do { try await eventually(.libraryClosed) { !model.transitioning && model.library == nil && !model.isOpen } }
            catch { failure = error }
            if let report = model.libraryCloseReport { assertLibraryClose(report, first: expectedFailure) }
            XCTAssertNil(model.libraryImageCloseError)
            XCTAssertTrue(model.libraryImagePlatformErrors.isEmpty)
        }
        image?.beginClose()
        library?.beginClose()
        if let renderer { do { try await renderer.close() } catch { failure = failure ?? error } }
        if let original { do { try await original.close() } catch { failure = failure ?? error } }
        if let image { do { _ = try await image.close() } catch { failure = failure ?? error } }
        if let library {
            do { assertLibraryClose(try await library.close(), first: expectedFailure) }
            catch { failure = failure ?? error }
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        model = nil
        renderer = nil
        image = nil
        original = nil
        library = nil
        if let failure { throw failure }
    }

    func testPhysicalViewportAndPlacementUseOneDprWithoutStretchingTheCap() throws {
        let two = try XCTUnwrap(LibraryImageLayout(size: CGSize(width: 320, height: 240), scale: 2))
        let three = try XCTUnwrap(LibraryImageLayout(size: CGSize(width: 320, height: 240), scale: 3))
        XCTAssertEqual(two.width, 640)
        XCTAssertEqual(two.height, 480)
        XCTAssertEqual(three.width, 960)
        XCTAssertEqual(three.height, 720)
        let placement = LibraryImagePlacement(viewEpoch: 1, x: -20, y: 40, width: 800, height: 400,
            clipWidth: 640, clipHeight: 480, resolutionLimited: false)
        // This is a geometry DTO test, not a fabricated media/Ready result.
        XCTAssertEqual(two.frame(placement), CGRect(x: -10, y: 20, width: 400, height: 200))
        let bounds = CGRect(x: 0, y: 0, width: 3000, height: 1000)
        let capped = try XCTUnwrap(LibraryImageLayout(size: bounds.size, scale: 2))
        XCTAssertEqual(capped.width, 4096)
        XCTAssertEqual(capped.height, 2000)
        XCTAssertEqual(capped.clip(in: bounds), CGRect(x: 476, y: 0, width: 2048, height: 1000))
        XCTAssertNil(LibraryImageLayout(size: .zero, scale: 2))
        XCTAssertNil(LibraryImageLayout(size: CGSize(width: CGFloat.infinity, height: 10), scale: 2))
        XCTAssertNil(LibraryImageLayout(size: CGSize(width: 10, height: 10), scale: .nan))
        XCTAssertNil(LibraryImageLayout(size: CGSize(width: 10, height: 10), scale: 0))
    }

    func testViewEpochAndEarlyDetailErrorsComeFromRealRust() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M12_LIBRARY_MANIFEST")
        let (_, original) = try await openOriginal(fixture)
        let selection = try XCTUnwrap(library).selectImage(original: original)
        let image = LibraryImagePresentation(selection: selection)
        self.image = image
        let view = ImageViewport(width: 640, height: 480, zoom: 1, centerX: 0.5, centerY: 0.5)
        let first = try selection.setView(viewport: view)
        XCTAssertGreaterThan(first.viewEpoch, 0)
        XCTAssertEqual(try selection.setView(viewport: view).viewEpoch, first.viewEpoch)
        let next = try selection.setView(viewport: ImageViewport(width: 640, height: 480,
            zoom: 2, centerX: 0.5, centerY: 0.5))
        XCTAssertGreaterThan(next.viewEpoch, first.viewEpoch)
        do {
            _ = try selection.setView(viewport: ImageViewport(width: 0, height: 480,
                zoom: 1, centerX: 0.5, centerY: 0.5))
            XCTFail("Rust must reject an invalid viewport")
        } catch { XCTAssertEqual(error as? LibraryError, .InvalidInput) }
        do {
            _ = try await selection.detail(viewEpoch: first.viewEpoch)
            XCTFail("An old epoch must not request detail")
        } catch { XCTAssertEqual(error as? LibraryError, .Cancelled) }
        do {
            _ = try await selection.detail(viewEpoch: next.viewEpoch)
            XCTFail("Metadata must come from real image facts before detail")
        } catch { XCTAssertEqual(error as? LibraryError, .NotReady) }
        assertImageClose(try await image.close())
        assertDrained(original.media())
    }

    func testLocalPreviewRemainsUnsupportedAndTheProductDrainsOriginal() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M12_LIBRARY_MANIFEST")
        let model = try await openModel(fixture, paired: false)
        let original = try XCTUnwrap(model.image)
        try await eventually(.originalSubmitted) { original.state.phase == .submitted }
        XCTAssertNotNil(original.pipeline.imageView.image)
        expectedFailure = .Unsupported
        model.requestLibraryPreview()
        try await eventually(.localUnsupportedClosed) { !model.transitioning && model.libraryImage == nil && !model.isOpen }
        let report = try XCTUnwrap(model.libraryImageCloseReport)
        XCTAssertEqual(report.firstError, .Unsupported)
        XCTAssertTrue(report.cleanupErrors.isEmpty)
        XCTAssertTrue(report.operationSettled)
        XCTAssertTrue(report.mediaDrained)
        XCTAssertTrue(model.libraryImagePlatformErrors.isEmpty)
        XCTAssertNil(model.libraryImageCloseError)
        XCTAssertNil(original.pipeline.imageView.image)
        XCTAssertEqual(original.state.phase, .closed)
        assertBudgetDrained(original.pipeline.budget())
        XCTAssertNotNil(model.library, "A failed image operation does not invent a new Library")
        XCTAssertNotNil(model.hostError)
    }

    func testCancelledCloseObserverKeepsOriginalPixelsOwnedUntilRealRendererDrain() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M12_LIBRARY_MANIFEST")
        let (_, original) = try await openOriginal(fixture)
        let renderer = try ImagePresentation(media: original.media(), clock: false) { error in
            XCTFail("Unexpected Original renderer failure: \(error)")
        }
        self.renderer = renderer
        try mount(ImageReaderViewController(presentation: renderer))
        try await eventually(.originalSubmitted) { renderer.state.phase == .submitted }
        let image = LibraryImagePresentation(selection: try XCTUnwrap(library).selectImage(original: original))
        self.image = image
        let observer = Task { try await image.close() }
        observer.cancel()
        try await eventually(.originalClosing) { original.media().snapshot().phase == .closing }
        XCTAssertNotNil(renderer.pipeline.imageView.image)
        XCTAssertGreaterThan(original.media().snapshot().budget.resources, 0)
        XCTAssertNil(original.media().snapshot().closeResult)
        XCTAssertNil(image.closeReport)
        // The owned close is already waiting; only the real decoder/surface
        // owner can release these leases. Observer cancellation is not a drain.
        try await renderer.close()
        try await original.close()
        let first = try await image.close()
        let repeated = try await image.close()
        _ = await observer.result
        XCTAssertEqual(first, repeated)
        assertImageClose(first)
        XCTAssertEqual(image.closeReport, first)
        XCTAssertTrue(image.platformCleanupErrors.isEmpty)
        XCTAssertNil(image.ownedCloseError)
        XCTAssertNil(renderer.pipeline.imageView.image)
        XCTAssertEqual(renderer.state.phase, .closed)
        assertDrained(original.media())
    }

    func testPairPreviewCanReopenTheOriginalAfterItsSourceDrained() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M13_ROI_PAIR_MANIFEST")
        let model = try await openModel(fixture, paired: true)
        let info = try XCTUnwrap(model.libraryInfo)
        let original = try XCTUnwrap(model.image)
        try await eventually(.originalSubmitted) { original.state.phase == .submitted }
        model.requestLibraryPreview()
        try await eventually(.previewVisible) { !model.transitioning && model.libraryImage?.preview?.prepared == true }
        let preview = try XCTUnwrap(model.libraryImage?.preview)
        try XCTUnwrap(model.sourceCloseResult).requireSuccess()
        XCTAssertEqual(original.state.phase, .closed)
        XCTAssertNil(model.image)
        XCTAssertTrue(model.isOpen && model.canOpenLibraryOriginal)

        model.openLibraryOriginal()
        try await eventually(.originalOpened) { !model.transitioning }
        let reopened = try XCTUnwrap(model.image)
        XCTAssertFalse(reopened === original)
        XCTAssertEqual(model.libraryInfo, info)
        XCTAssertNil(model.sourceCloseResult)
        XCTAssertNil(model.libraryImage)
        assertImageClose(try XCTUnwrap(model.libraryImageCloseReport))
        assertDrained(preview.media)
        XCTAssertNil(model.hostError)
        try await eventually(.originalSubmitted) { reopened.state.phase == .submitted }
    }

    /// Separate authenticated Pair fixture. A Local success cannot satisfy this test.
    func testPairPreviewDetailPixelsStaleFenceAndBackgroundDrain() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M13_ROI_PAIR_MANIFEST")
        let expected = try XCTUnwrap(fixture.previewQuadrantRgba, "Bind the pixel oracle to this exact Pair fixture")
        XCTAssertEqual(expected.count, 4)
        for pixel in expected {
            XCTAssertEqual(pixel.count, 4)
            XCTAssertTrue(pixel.allSatisfy { (0...255).contains($0) })
        }
        let storedWidth = try XCTUnwrap(fixture.storedWidth)
        let storedHeight = try XCTUnwrap(fixture.storedHeight)
        let orientation = try XCTUnwrap(fixture.exifOrientation)
        XCTAssertTrue((1...8).contains(orientation))
        let model = try await openModel(fixture, paired: true)
        let original = try XCTUnwrap(model.image)
        let originalFile = try XCTUnwrap(model.libraryInfo?.file)
        try await eventually(.originalSubmitted) { original.state.phase == .submitted }
        XCTAssertNotNil(original.pipeline.imageView.image)
        model.requestLibraryPreview()
        try await eventually(.previewVisible) {
            !model.transitioning && model.libraryImage?.preview?.prepared == true
                && model.libraryImage?.preview?.image.pipeline.imageView.isHidden == false
        }
        let image = try XCTUnwrap(model.libraryImage)
        let preview = try XCTUnwrap(image.preview)
        let metadata = try XCTUnwrap(image.selection.snapshot().originalMetadata)
        XCTAssertEqual(metadata.storedWidth, storedWidth)
        XCTAssertEqual(metadata.storedHeight, storedHeight)
        XCTAssertEqual(metadata.exifOrientation, orientation)
        XCTAssertEqual(metadata.orientedWidth, fixture.imageWidth)
        XCTAssertEqual(metadata.orientedHeight, fixture.imageHeight)
        XCTAssertEqual(preview.info.kind, .preview)
        XCTAssertEqual(preview.info.original, originalFile)
        XCTAssertEqual(preview.info.selectionId, image.selection.snapshot().selectionId)
        XCTAssertEqual(preview.info.selectedPageRevision, image.selection.snapshot().selectedPageRevision)
        XCTAssertNil(preview.info.detailEpoch)
        XCTAssertEqual(preview.info.sourceRegion.x, 0)
        XCTAssertEqual(preview.info.sourceRegion.y, 0)
        XCTAssertEqual(preview.info.sourceRegion.width, fixture.imageWidth)
        XCTAssertEqual(preview.info.sourceRegion.height, fixture.imageHeight)
        XCTAssertLessThanOrEqual(max(preview.info.outputPixels.width, preview.info.outputPixels.height), 1024)
        XCTAssertNil(original.pipeline.imageView.image)
        XCTAssertEqual(original.state.phase, .closed)
        assertBudgetDrained(original.pipeline.budget())
        let originalClose = try XCTUnwrap(model.sourceCloseResult?.media)
        try originalClose.requireSuccess()
        XCTAssertNil(model.image)
        XCTAssertTrue(model.isOpen && model.canCloseMedia)
        let evidence = try JSONSerialization.jsonObject(with: AppleImageEvidence.capture(preview.image.pipeline)) as? [String: Any]
        let pixels = try XCTUnwrap(evidence?["quadrantRgba"] as? [[Int]])
        XCTAssertEqual(pixels.count, 4)
        for (actual, oracle) in zip(pixels, expected) {
            XCTAssertEqual(actual.count, 4)
            for (value, expectedValue) in zip(actual.prefix(3), oracle.prefix(3)) {
                // Same JPEG/orientation tolerance as the original media UI contract.
                XCTAssertLessThanOrEqual(abs(value - expectedValue), 18)
            }
            if let alpha = actual.last, let expectedAlpha = oracle.last {
                XCTAssertLessThanOrEqual(abs(alpha - expectedAlpha), 1)
            }
        }
        // Explicit user demand after Rust's current operation settles. This is
        // not a retry loop or a claim that the preceding Preview was fresh.
        try await eventually(.operationSettled) {
            image.selection.snapshot().phase == .previewReady && !image.selection.snapshot().sourceValidationPending
        }
        image.requestDetail()
        try await eventually(.detailVisible) { image.detail?.prepared == true && image.detail?.image.pipeline.imageView.isHidden == false }
        let old = try XCTUnwrap(image.detail)
        let controller = try XCTUnwrap(window?.rootViewController as? LibraryImageContractSurfaceViewController)
        let reader = try XCTUnwrap(controller.imageReader)
        func flushReadout(file: StaticString = #filePath, line: UInt = #line) {
            let before = image.selection.snapshot()
            reader.refresh()
            reader.layoutIfNeeded()
            reader.stageView.layoutIfNeeded()
            let after = image.selection.snapshot()
            XCTAssertTrue(after.viewEpoch == before.viewEpoch, "Output labels changed the input epoch", file: file, line: line)
            XCTAssertEqual(after.viewport, before.viewport, "Output labels resized the stage", file: file, line: line)
        }
        let before = image.selection.snapshot()
        flushReadout()
        image.zoom(2)
        let zoomed = image.selection.snapshot()
        XCTAssertGreaterThan(zoomed.viewEpoch, before.viewEpoch)
        XCTAssertTrue(old.image.pipeline.imageView.isHidden)
        flushReadout()
        image.requestDetail()
        try await eventually(.currentDetailVisible, expectedEpoch: zoomed.viewEpoch) {
            image.detail?.info.detailEpoch == zoomed.viewEpoch
                && image.detail?.prepared == true && image.detail?.image.pipeline.imageView.isHidden == false
                && !image.selection.snapshot().sourceValidationPending
        }
        flushReadout()
        do {
            _ = try old.output.ensureCurrent(viewEpoch: zoomed.viewEpoch)
            XCTFail("The old Detail must not become current after decode")
        } catch { XCTAssertEqual(error as? LibraryError, .Cancelled) }
        let detail = try XCTUnwrap(image.detail)
        XCTAssertEqual(detail.info.kind, .detail)
        XCTAssertEqual(detail.info.original, originalFile)
        let stage = try XCTUnwrap(preview.image.pipeline.imageView.superview)
        XCTAssertTrue(detail.image.pipeline.imageView.superview === stage)
        XCTAssertTrue(stage.subviews.last === detail.image.pipeline.imageView)
        let placement = try detail.output.ensureCurrent(viewEpoch: zoomed.viewEpoch)
        let layout = try XCTUnwrap(image.layout)
        XCTAssertEqual(detail.image.pipeline.imageView.frame, layout.frame(placement))
        XCTAssertEqual(detail.image.pipeline.imageView.image?.cgImage?.width, Int(detail.info.outputPixels.width))
        XCTAssertEqual(detail.image.pipeline.imageView.image?.cgImage?.height, Int(detail.info.outputPixels.height))
        XCTAssertTrue(image.preview === preview)
        // Hold real decoded pixels offscreen, then change Rust's epoch before
        // attachment. With no suspension, the media observer has not retired
        // this surface: ensureCurrent must reject the visible commit itself.
        detail.hide()
        detail.image.pipeline.imageView.removeFromSuperview()
        let zoomedView = try XCTUnwrap(zoomed.viewport)
        let later = try image.selection.setView(viewport: ImageViewport(width: zoomedView.width,
            height: zoomedView.height, zoom: 3, centerX: zoomedView.centerX, centerY: zoomedView.centerY))
        XCTAssertFalse(detail.retiring)
        do {
            _ = try detail.attach(selection: image.selection, layout: layout, to: stage)
            XCTFail("A decoded stale Detail must never be reattached")
        } catch { XCTAssertEqual(error as? LibraryError, .Cancelled) }
        XCTAssertTrue(detail.image.pipeline.imageView.isHidden)
        XCTAssertNil(detail.image.pipeline.imageView.superview)
        let panPlacement = try preview.output.ensureCurrent(viewEpoch: later.viewEpoch)
        let view = try XCTUnwrap(later.viewport)
        image.pan(CGSize(width: 12, height: 8))
        let panned = try XCTUnwrap(image.selection.snapshot().viewport)
        XCTAssertEqual(panned.centerX, max(0, min(1, view.centerX - Double(12 * layout.scale) / panPlacement.width)), accuracy: 0.000001)
        XCTAssertEqual(panned.centerY, max(0, min(1, view.centerY - Double(8 * layout.scale) / panPlacement.height)), accuracy: 0.000001)
        // A late foreign caller must also settle under the product close path.
        // This does not claim that a remote derivation was observed in flight.
        image.requestDetail()
        model.setActive(false)
        try await eventually(.libraryClosed) { !model.transitioning && model.library == nil && !model.isOpen }
        XCTAssertNil(model.libraryImage)
        XCTAssertEqual(model.sourceCloseResult?.media, originalClose)
        assertLibraryClose(try XCTUnwrap(model.libraryCloseReport), first: nil)
        assertImageClose(try XCTUnwrap(model.libraryImageCloseReport))
        XCTAssertTrue(model.libraryImagePlatformErrors.isEmpty)
        XCTAssertNil(model.libraryImageCloseError)
        XCTAssertNil(model.hostError)
        for output in [preview, old, detail] {
            XCTAssertNil(output.image.pipeline.imageView.image)
            assertDrained(output.media)
        }
    }

    func testPairPreviewBeforeFirstLayoutKeepsPixelsHiddenUntilCurrentAttach() async throws {
        let fixture = try LibraryImageFixture.read("TROVE_M13_ROI_PAIR_MANIFEST")
        let (entry, firstOriginal) = try await openOriginal(fixture, paired: true)
        let library = try XCTUnwrap(library)
        XCTAssertNotNil(entry.file)
        // Both real outputs are decoded without a mounted stage. The second
        // one closes without ever receiving a viewport or becoming visible.
        for attach in [true, false] {
            let original: TroveLibraryMedia
            if attach { original = firstOriginal }
            else {
                original = try await library.openEntry(entry: entry)
                self.original = original
            }
            let image = LibraryImagePresentation(selection: try library.selectImage(original: original))
            self.image = image
            XCTAssertNil(image.layout)
            XCTAssertNil(image.selection.snapshot().viewport)
            XCTAssertEqual(image.selection.snapshot().viewEpoch, 0)
            try await image.preparePreview()
            let preview = try XCTUnwrap(image.preview)
            XCTAssertTrue(preview.prepared)
            XCTAssertFalse(preview.retiring)
            XCTAssertNil(image.layout)
            XCTAssertNil(image.selection.snapshot().viewport)
            XCTAssertEqual(image.selection.snapshot().viewEpoch, 0)
            XCTAssertTrue(preview.image.pipeline.imageView.isHidden)
            XCTAssertNil(preview.image.pipeline.imageView.superview)
            XCTAssertEqual(preview.image.pipeline.imageView.image?.cgImage?.width,
                Int(preview.info.outputPixels.width))
            XCTAssertEqual(preview.image.pipeline.imageView.image?.cgImage?.height,
                Int(preview.info.outputPixels.height))
            assertDrained(original.media())
            if attach {
                let layout = try XCTUnwrap(LibraryImageLayout(size: CGSize(width: 320, height: 240), scale: 2))
                let current = try image.selection.setView(viewport: ImageViewport(width: layout.width,
                    height: layout.height, zoom: 1, centerX: 0.5, centerY: 0.5))
                XCTAssertGreaterThan(current.viewEpoch, 0)
                let stage = UIView(frame: CGRect(x: 0, y: 0, width: 320, height: 240))
                let placement = try preview.attach(selection: image.selection, layout: layout, to: stage)
                XCTAssertEqual(placement.viewEpoch, current.viewEpoch)
                XCTAssertEqual(preview.image.pipeline.imageView.frame, layout.frame(placement))
                XCTAssertTrue(preview.image.pipeline.imageView.superview === stage)
                XCTAssertFalse(preview.image.pipeline.imageView.isHidden)
            }
            let first = try await image.close()
            let repeated = try await image.close()
            XCTAssertEqual(repeated, first)
            assertImageClose(first)
            XCTAssertTrue(image.platformCleanupErrors.isEmpty)
            XCTAssertNil(image.ownedCloseError)
            XCTAssertNil(preview.image.pipeline.imageView.image)
            assertDrained(preview.media)
            do {
                _ = try preview.output.ensureCurrent(viewEpoch: image.selection.snapshot().viewEpoch)
                XCTFail("A closed output must not regain a placement")
            } catch { XCTAssertEqual(error as? LibraryError, .Closed) }
        }
    }

    private func openOriginal(_ fixture: LibraryImageFixture, paired: Bool = false) async throws -> (LibraryEntry, TroveLibraryMedia) {
        let configuration = try fixture.configuration(paired: paired)
        let library = try await TroveLibrary.openExisting(root: configuration.root.path,
            workspaceId: configuration.workspaceID, location: configuration.location)
        self.library = library
        try await library.showDirectory(parentItemId: fixture.mediaFolderId)
        let entry = try XCTUnwrap(library.snapshot().entries.first { $0.itemId == fixture.imageItemId })
        XCTAssertNotNil(entry.file)
        let original = try await library.openEntry(entry: entry)
        self.original = original
        return (entry, original)
    }

    private func openModel(_ fixture: LibraryImageFixture, paired: Bool) async throws -> MediaStageTestDriver {
        let model = MediaStageTestDriver()
        self.model = model
        model.openLibrary(try fixture.configuration(paired: paired))
        try await eventually(.libraryOpened) { !model.transitioning && model.library != nil }
        let library = try XCTUnwrap(model.library)
        library.showDirectory(fixture.mediaFolderId)
        try await eventually(.directoryLoaded) { library.state.parentItemId == fixture.mediaFolderId && !library.state.loading }
        let entry = try XCTUnwrap(library.state.entries.first { $0.itemId == fixture.imageItemId })
        model.chooseLibraryEntry(entry)
        try await eventually(.originalOpened) { !model.transitioning && model.image != nil }
        try mount(LibraryImageContractSurfaceViewController(model: model))
        return model
    }

    private func assertImageClose(_ report: LibraryImageCloseReport, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(report.firstError, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty, file: file, line: line)
        XCTAssertTrue(report.operationSettled, file: file, line: line)
        XCTAssertTrue(report.mediaDrained, file: file, line: line)
    }

    private func assertLibraryClose(_ report: LibraryCloseReport, first: LibraryError?, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertEqual(report.firstError, first, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty, file: file, line: line)
        XCTAssertTrue(report.mediaDrained, file: file, line: line)
        XCTAssertTrue(report.cacheClosed, file: file, line: line)
        XCTAssertTrue(report.clientLocalDrained, file: file, line: line)
        // HTTP cleanup acknowledgement is retained in the report but is not
        // the local call/watch/task drain predicate.
        XCTAssertEqual(report.hostClosed, true, file: file, line: line)
    }

    private func assertDrained(_ media: TroveMediaSession, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertEqual(media.snapshot().phase, .closed, file: file, line: line)
        XCTAssertNotNil(media.snapshot().closeResult, file: file, line: line)
        XCTAssertNil(media.snapshot().closeResult?.firstError, file: file, line: line)
        XCTAssertEqual(media.snapshot().closeResult?.cleanupErrors.count, 0, file: file, line: line)
        XCTAssertEqual(media.snapshot().closeResult?.omittedCleanupErrors, 0, file: file, line: line)
        assertBudgetDrained(media.snapshot().budget, file: file, line: line)
    }

    private func assertBudgetDrained(_ budget: BudgetUsage, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertEqual(budget.resources, 0, file: file, line: line)
        XCTAssertEqual(budget.inFlight, 0, file: file, line: line)
        XCTAssertEqual(budget.compressedBytes, 0, file: file, line: line)
        XCTAssertEqual(budget.decodedBytes, 0, file: file, line: line)
    }

    private func mount(_ controller: UIViewController) throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.rootViewController = controller
        window.makeKeyAndVisible()
        self.window = window
    }

    private func eventually(_ stage: LibraryImageWaitStage, expectedEpoch: UInt64? = nil,
                            file: StaticString = #filePath, line: UInt = #line,
                            _ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(20)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                // One bounded failure record, never a per-poll log. No fixture
                // paths, identities, epochs, credentials or arbitrary errors.
                let original = model?.image ?? renderer
                let state = original?.pipeline.snapshot()
                let roi = model?.libraryImage ?? image
                let view = roi?.selection.snapshot()
                let detail = roi?.detail
                let epochChanged = expectedEpoch.map { $0 != view?.viewEpoch } ?? false
                XCTFail("ROI wait stage=\(stage.rawValue) originalViewport=\(state?.viewport != nil) "
                    + "originalMetadata=\(state?.metadata != nil) originalError=\(state?.error != nil) "
                    + "originalDerivative=\(state?.derivative != nil) originalPixels=\(original?.pipeline.imageView.image != nil) "
                    + "originalMounted=\(original?.pipeline.imageView.window != nil) roiViewport=\(view?.viewport != nil) "
                    + "roiValidating=\(view?.sourceValidationPending == true) roiPending=\(view?.pendingEpoch != nil) "
                    + "roiEpochChanged=\(epochChanged) roiLoading=\(view?.phase == .loadingDetail) "
                    + "roiBusy=\(roi?.operationError == String(describing: LibraryError.Busy)) "
                    + "roiNotReady=\(roi?.operationError == String(describing: LibraryError.NotReady)) "
                    + "roiError=\(view?.error != nil || roi?.operationError != nil) "
                    + "detailPrepared=\(detail?.prepared == true) detailRetiring=\(detail?.retiring == true) "
                    + "detailMounted=\(detail?.image.pipeline.imageView.window != nil) "
                    + "detailVisible=\(detail?.image.pipeline.imageView.isHidden == false)", file: file, line: line)
                throw NSError(domain: "LibraryImageContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
