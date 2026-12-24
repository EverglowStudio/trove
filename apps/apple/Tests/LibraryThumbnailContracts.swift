import Combine
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Supplied by the coordinator; these contracts do not provision or mutate a DB.
private struct LibraryThumbnailFixture: Decodable {
    let root: String
    let workspaceId: String
    let mediaFolderId: String
    let imageItemId: String
    let pairingId: String?
    let thumbnailEntryIds: [String]?
    let previewQuadrantRgba: [[Int]]?

    static func read(_ variable: String) throws -> Self {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment[variable],
            "Supply the coordinator's isolated Library manifest")
        return try JSONDecoder().decode(Self.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    func configuration(paired: Bool) throws -> LibraryConfiguration {
        let location: LibraryLocation
        if paired {
            let pairing = try XCTUnwrap(pairingId, "Thumbnail positives require an actual Pair fixture")
            XCTAssertFalse(pairing.isEmpty)
            location = .pair(pairingId: pairing)
        } else { location = .local }
        return LibraryConfiguration(root: URL(fileURLWithPath: root, isDirectory: true),
            workspaceID: workspaceId, location: location)
    }
}

@MainActor
private final class ThumbnailContractRowsViewController: UIViewController {
    let presentation: LibraryThumbnailPresentation
    let entries: [LibraryEntry]

    init(presentation: LibraryThumbnailPresentation, entries: [LibraryEntry]) {
        self.presentation = presentation
        self.entries = entries
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        let stack = UIStackView()
        stack.axis = .vertical
        stack.spacing = 4
        stack.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            stack.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            stack.trailingAnchor.constraint(equalTo: view.trailingAnchor),
        ])
        for entry in entries {
            stack.addArrangedSubview(LibraryThumbnailRowView(presentation: presentation, entry: entry))
        }
    }
}

@MainActor
private final class ThumbnailContractVisibility: ObservableObject {
    @Published var mounted = true
    @Published var measurements: [String: LibraryThumbnailMeasurement] = [:]
}

/// Pure UIKit product directory host matching the thumbnail viewport measurement contract.
@MainActor
private final class ThumbnailContractDirectoryViewController: UIViewController {
    let model: MediaModel
    let presentation: LibraryPresentation
    let visibility: ThumbnailContractVisibility
    private var directoryController: LibraryDirectoryViewController?
    private var cancellables: Set<AnyCancellable> = []

    init(model: MediaModel, presentation: LibraryPresentation, visibility: ThumbnailContractVisibility) {
        self.model = model
        self.presentation = presentation
        self.visibility = visibility
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        let dirVC = LibraryDirectoryViewController(model: model, presentation: presentation)
        dirVC.onMeasurementsChanged = { [weak self] measured in
            self?.visibility.measurements = measured
        }
        addChild(dirVC)
        dirVC.view.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(dirVC.view)
        NSLayoutConstraint.activate([
            dirVC.view.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            dirVC.view.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            dirVC.view.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            dirVC.view.bottomAnchor.constraint(equalTo: view.bottomAnchor),
        ])
        dirVC.didMove(toParent: self)
        directoryController = dirVC

        visibility.$mounted
            .receive(on: RunLoop.main)
            .sink { [weak self] isMounted in
                self?.directoryController?.isDirectoryMounted = isMounted
            }
            .store(in: &cancellables)
    }
}

@MainActor
final class LibraryThumbnailContracts: XCTestCase {
    private var presentation: LibraryPresentation?
    private var model: MediaModel?
    private var window: UIWindow?
    private var original: TroveLibraryMedia?
    private var selection: TroveLibraryImage?
    private var roiOutputs: [TroveLibraryImageOutput] = []
    private var requests: [Task<Void, Never>] = []
    private var held: TroveMediaBuffer?
    private var expectedFailure: LibraryError?

    override func tearDown() async throws {
        held = nil
        selection?.beginClose()
        presentation?.beginClose()
        for output in roiOutputs { output.beginClose() }
        var failure: Error?
        for request in requests { await request.value }
        for output in roiOutputs {
            do { try await output.close() } catch { failure = failure ?? error }
        }
        if let original { do { try await original.close() } catch { failure = failure ?? error } }
        if let selection {
            do {
                let report = try await selection.ownedCancelAndWait()
                XCTAssertNil(report.firstError)
                XCTAssertTrue(report.cleanupErrors.isEmpty && report.operationSettled && report.mediaDrained)
            } catch { failure = failure ?? error }
        }
        if let model {
            model.closeLibrary()
            do { try await eventually("product closed") { !model.transitioning && model.library == nil } }
            catch { failure = failure ?? error }
        }
        if let presentation {
            do { try await presentation.close() }
            catch {
                if let expectedFailure { XCTAssertEqual(error as? LibraryError, expectedFailure) }
                else { failure = failure ?? error }
            }
            if let report = presentation.closeReport {
                XCTAssertEqual(report.firstError, expectedFailure)
                XCTAssertTrue(report.cleanupErrors.isEmpty && report.mediaDrained && report.cacheClosed && report.clientLocalDrained)
                XCTAssertEqual(report.hostClosed, true)
            } else { XCTFail("Owned Library close must retain its report") }
            XCTAssertTrue(presentation.thumbnails.platformCleanupErrors.isEmpty)
            XCTAssertNil(presentation.thumbnails.ownedCloseError)
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        requests = []
        roiOutputs = []
        selection = nil
        original = nil
        model = nil
        presentation = nil
        if let failure { throw failure }
    }

    func testLocalDirectoryShowsImageRowWithoutRequestingUnsupportedThumbnails() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M12_LIBRARY_MANIFEST")
        let model = MediaModel()
        self.model = model
        model.openLibrary(try fixture.configuration(paired: false))
        try await eventually("local library opened") { !model.transitioning && model.library != nil }
        let presentation = try XCTUnwrap(model.library)
        self.presentation = presentation
        try await folder(fixture, in: presentation)
        let image = try XCTUnwrap(presentation.state.entries.first { $0.itemId == fixture.imageItemId })
        let visibility = ThumbnailContractVisibility()
        try mount(ThumbnailContractDirectoryViewController(model: model, presentation: presentation, visibility: visibility))
        try await eventually("local image row measured") {
            visibility.measurements[image.rowIdentity]?.frame.isEmpty == false
        }
        let thumbnails = presentation.library.snapshot().thumbnails
        XCTAssertFalse(thumbnails.validationPending)
        XCTAssertTrue(thumbnails.rows.isEmpty)
        model.closeLibrary()
        try await eventually("mixed local directory closed") { !model.transitioning && model.library == nil }
        XCTAssertNil(model.hostError)
        XCTAssertNil(try XCTUnwrap(model.libraryCloseReport).firstError)
    }

    func testLocalThumbnailKeepsUnsupportedAndOwnedCloseResult() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M12_LIBRARY_MANIFEST")
        let presentation = try await open(fixture, paired: false)
        let entry = try XCTUnwrap(presentation.library.snapshot().entries.first { $0.itemId == fixture.imageItemId })
        expectedFailure = .Unsupported
        admit([entry], in: presentation)
        try await eventually("local Unsupported") { presentation.thumbnails.state.rows.first?.phase == .failed }
        XCTAssertEqual(presentation.thumbnails.state.rows.map(\.source), [entry])
        XCTAssertEqual(presentation.thumbnails.state.rows.first?.error, .Unsupported)
        XCTAssertTrue(presentation.thumbnails.surfaces.isEmpty)
        for _ in 0..<2 {
            do { try await presentation.thumbnails.close(); XCTFail("Unsupported must remain the owned close result") }
            catch { XCTAssertEqual(error as? LibraryError, .Unsupported) }
        }
        let report = try XCTUnwrap(presentation.thumbnails.closeReport)
        XCTAssertEqual(report.firstError, .Unsupported)
        XCTAssertTrue(report.cleanupErrors.isEmpty && report.operationSettled && report.mediaDrained)
        let repeated = try await presentation.library.closeThumbnails()
        XCTAssertEqual(repeated, report)
    }

    func testPairPixelsReuseAliasSurfaceAndFenceDecodedVisibleCommit() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M13_THUMBNAIL_PAIR_MANIFEST")
        let presentation = try await open(fixture, paired: true)
        let entries = try aliasEntries(fixture, in: presentation)
        try mount(ThumbnailContractRowsViewController(presentation: presentation.thumbnails, entries: entries))
        admit([entries[0]], in: presentation)
        try await ready([entries[0]], in: presentation)
        let first = try surface(entries[0], in: presentation)
        let image = try XCTUnwrap(first.image.pipeline.imageView.image)
        let pixels = try XCTUnwrap(image.cgImage)
        let decodes = first.image.pipeline.realDecodes
        let submissions = first.image.pipeline.drawSubmissions
        XCTAssertGreaterThan(decodes, 0)
        XCTAssertGreaterThan(submissions, 0)
        XCTAssertGreaterThan(first.media.snapshot().budget.decodedBytes, 0)
        XCTAssertLessThanOrEqual(max(pixels.width, pixels.height), 1024)
        let source = try XCTUnwrap(entries[0].file)
        XCTAssertEqual(first.output.info().representation, .preview(original: .cas(hash: source.hash)))
        try assertPixels(first, fixture: fixture)

        // A delayed stream notification after a geometry refresh must keep the live output.
        admit([entries[0]], in: presentation)
        presentation.thumbnails.update()
        XCTAssertFalse(first.retiring)
        XCTAssertTrue(try surface(entries[0], in: presentation) === first)

        // Adding an actual second edge/publication must reuse the first live
        // output and CPU surface. A lifted FFI wrapper's Swift identity is not a key.
        admit(Array(entries.prefix(2)), in: presentation)
        try await ready(Array(entries.prefix(2)), in: presentation)
        XCTAssertTrue(try surface(entries[0], in: presentation) === first)
        XCTAssertTrue(first.image.pipeline.imageView.image === image)
        XCTAssertEqual(first.image.pipeline.realDecodes, decodes)
        XCTAssertEqual(first.image.pipeline.drawSubmissions, submissions)
        XCTAssertEqual(presentation.thumbnails.state.rows.map(\.source), Array(entries.prefix(2)))
        XCTAssertNotEqual(entries[0].entryId, entries[1].entryId)
        XCTAssertEqual(entries[0].itemId, entries[1].itemId)
        try first.output.ensureCurrent(visibleEpoch: presentation.thumbnails.state.visibleEpoch)

        let stage = try XCTUnwrap(first.image.pipeline.imageView.superview)
        first.hide()
        first.image.pipeline.imageView.removeFromSuperview()
        let view = presentation.library.snapshot()
        _ = try presentation.library.setVisibleThumbnails(expectedPageRevision: view.revision, entries: [])
        // No await: the media stream has not run a platform close yet.
        XCTAssertFalse(first.retiring)
        do { try first.attach(to: stage); XCTFail("The synchronous Rust guard must reject stale decoded pixels") }
        catch { XCTAssertEqual(error as? LibraryError, .Cancelled) }
        XCTAssertTrue(first.image.pipeline.imageView.isHidden)
        XCTAssertNil(first.image.pipeline.imageView.superview)
        assertClose(try await presentation.thumbnails.close())
        assertDrained(first)
    }

    func testPairCancelledCloseObserverWaitsForRealBufferAndRetainsOneReport() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M13_THUMBNAIL_PAIR_MANIFEST")
        let presentation = try await open(fixture, paired: true)
        let entry = try aliasEntries(fixture, in: presentation)[0]
        try mount(ThumbnailContractRowsViewController(presentation: presentation.thumbnails, entries: [entry]))
        admit([entry], in: presentation)
        try await ready([entry], in: presentation)
        let surface = try surface(entry, in: presentation)
        try await holdBuffer(surface)
        presentation.thumbnails.beginClose()
        let observer = Task { try await presentation.thumbnails.close() }
        observer.cancel()
        try await eventually("platform drained, buffer held") {
            surface.image.pipeline.imageView.image == nil && surface.media.snapshot().phase == .closing
        }
        XCTAssertNotNil(held)
        XCTAssertGreaterThan(surface.media.snapshot().budget.resources, 0)
        XCTAssertNil(surface.media.snapshot().closeResult)
        XCTAssertNil(presentation.thumbnails.closeReport)
        held = nil
        let first = try await presentation.thumbnails.close()
        let repeated = try await presentation.thumbnails.close()
        _ = await observer.result
        XCTAssertEqual(first, repeated)
        XCTAssertEqual(first, presentation.thumbnails.closeReport)
        assertClose(first)
        assertDrained(surface)
        XCTAssertFalse(presentation.library.snapshot().closed)
    }

    func testPairRoiDetailYieldsRealThumbnailPixelsBeforeReservingTheFifthSlot() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M13_THUMBNAIL_PAIR_MANIFEST")
        let presentation = try await open(fixture, paired: true)
        let entries = try aliasEntries(fixture, in: presentation)
        try mount(ThumbnailContractRowsViewController(presentation: presentation.thumbnails, entries: entries))
        admit(entries, in: presentation)
        try await ready(entries, in: presentation)
        let surfaces = try entries.map { try surface($0, in: presentation) }
        for surface in surfaces { XCTAssertGreaterThan(surface.media.snapshot().budget.decodedBytes, 0) }
        let file = try XCTUnwrap(entries[0].file)
        // The four live aliases share one file. Only the exact directory row
        // can select the intended original without guessing its identity.
        do {
            _ = try await presentation.library.openItem(itemId: entries[0].itemId,
                expectedHash: file.hash, expectedSize: file.size)
            XCTFail("An ambiguous file must not select a directory row")
        } catch { XCTAssertEqual(error as? LibraryError, .InvalidInput) }
        let original = try await presentation.library.openEntry(entry: entries[0])
        XCTAssertEqual(original.info().file, file)
        XCTAssertEqual(original.info().representation, .original)
        self.original = original
        let selection = try presentation.library.selectImage(original: original)
        self.selection = selection
        _ = try selection.setView(viewport: ImageViewport(width: 320, height: 240, zoom: 1, centerX: 0.5, centerY: 0.5))
        var previewResult: Result<TroveLibraryImageOutput, Error>?
        requests.append(Task { @MainActor in
            do {
                let output = try await selection.preparePreview()
                self.roiOutputs.append(output)
                previewResult = .success(output)
            } catch { previewResult = .failure(error) }
        })
        try await eventually("ROI Preview completed") { previewResult != nil }
        let preview = try XCTUnwrap(previewResult).get()
        XCTAssertEqual(preview.info().kind, .preview)
        // Preview first closes Original. Four thumbnails plus Preview now hold
        // all five real slots; Detail is the request that must yield a thumbnail.
        XCTAssertEqual(original.media().snapshot().phase, .closed)
        for surface in surfaces { XCTAssertNil(surface.media.snapshot().closeResult) }
        try await eventually("ROI source validated") {
            selection.snapshot().phase == .previewReady && !selection.snapshot().sourceValidationPending
        }
        let epoch = selection.snapshot().viewEpoch
        var detailResult: Result<TroveLibraryImageOutput, Error>?
        requests.append(Task { @MainActor in
            do {
                let output = try await selection.detail(viewEpoch: epoch)
                self.roiOutputs.append(output)
                detailResult = .success(output)
            } catch { detailResult = .failure(error) }
        })
        try await eventually("ROI Detail completed after yield") { detailResult != nil }
        let detail = try XCTUnwrap(detailResult).get()
        XCTAssertEqual(detail.info().kind, .detail)
        let retired = surfaces.filter { $0.retiring }
        XCTAssertFalse(retired.isEmpty)
        for surface in retired { assertDrained(surface) }
        XCTAssertLessThanOrEqual(presentation.thumbnails.surfaces.values.filter { !$0.retiring }.count, 3)
        XCTAssertNil(presentation.thumbnails.operationError)
        XCTAssertTrue(presentation.thumbnails.platformCleanupErrors.isEmpty)
    }

    func testProductDirectoryWithdrawalRemountAndBackgroundUseOwnedDrain() async throws {
        let fixture = try LibraryThumbnailFixture.read("TROVE_M13_THUMBNAIL_PAIR_MANIFEST")
        let model = MediaModel()
        self.model = model
        model.openLibrary(try fixture.configuration(paired: true))
        try await eventually("product Library opened") { !model.transitioning && model.library != nil }
        let presentation = try XCTUnwrap(model.library)
        self.presentation = presentation
        try await folder(fixture, in: presentation)
        _ = try aliasEntries(fixture, in: presentation)
        let visibility = ThumbnailContractVisibility()
        try mount(ThumbnailContractDirectoryViewController(model: model, presentation: presentation, visibility: visibility))
        try await eventually("measured directory pixels") { presentation.thumbnails.surfaces.values.contains { visible($0) } }
        let old = Array(presentation.thumbnails.surfaces.values)
        XCTAssertLessThanOrEqual(presentation.library.snapshot().thumbnails.rows.count, 4)
        let heldSurface = try XCTUnwrap(old.first(where: { visible($0) }))
        try await holdBuffer(heldSurface)
        visibility.mounted = false
        try await eventually("directory withdrawn") {
            visibility.measurements.isEmpty && presentation.library.snapshot().thumbnails.rows.isEmpty
                && heldSurface.media.snapshot().phase == .closing
        }
        XCTAssertNil(heldSurface.media.snapshot().closeResult)
        // Reinsert while Rust is still draining. The closing=false stream event,
        // not a Busy timer or new queue, admits the freshly measured geometry.
        visibility.mounted = true
        try await eventually("remount measured during drain") { !visibility.measurements.isEmpty }
        XCTAssertTrue(presentation.library.snapshot().thumbnails.closing)
        held = nil
        try await eventually("remounted directory pixels") {
            presentation.thumbnails.surfaces.values.contains { visible($0) }
        }
        for surface in old { assertDrained(surface) }
        let current = Array(presentation.thumbnails.surfaces.values)
        XCTAssertNil(presentation.thumbnails.operationError)
        model.setActive(false)
        try await eventually("background Library closed") { !model.transitioning && model.library == nil && !model.isOpen }
        assertClose(try XCTUnwrap(presentation.thumbnails.closeReport))
        for surface in current { assertDrained(surface) }
        XCTAssertNil(model.hostError)
    }

    private func open(_ fixture: LibraryThumbnailFixture, paired: Bool) async throws -> LibraryPresentation {
        let presentation = try await LibraryPresentation.open(fixture.configuration(paired: paired))
        self.presentation = presentation
        try await folder(fixture, in: presentation)
        return presentation
    }

    private func folder(_ fixture: LibraryThumbnailFixture, in presentation: LibraryPresentation) async throws {
        try await presentation.library.showDirectory(parentItemId: fixture.mediaFolderId)
        try await eventually("directory settled") {
            presentation.state.parentItemId == fixture.mediaFolderId && !presentation.state.loading
                && !presentation.library.snapshot().thumbnails.validationPending
        }
    }

    private func aliasEntries(_ fixture: LibraryThumbnailFixture, in presentation: LibraryPresentation) throws -> [LibraryEntry] {
        let ids = try XCTUnwrap(fixture.thumbnailEntryIds, "Supply four existing distinct edges of the real image Item")
        XCTAssertEqual(ids.count, 4)
        XCTAssertEqual(Set(ids).count, 4)
        let page = presentation.library.snapshot().entries
        // Use the real current page order, never a fixture-created LibraryEntry.
        let entries = page.filter { entry in entry.entryId.map { ids.contains($0) } ?? false }
        XCTAssertEqual(entries.count, 4)
        for entry in entries { XCTAssertEqual(entry.itemId, fixture.imageItemId); XCTAssertTrue(LibraryThumbnailPresentation.isImage(entry)) }
        guard entries.count == 4 else { throw NSError(domain: "LibraryThumbnailContracts.Fixture", code: 1) }
        return entries
    }

    private func admit(_ entries: [LibraryEntry], in presentation: LibraryPresentation) {
        let frames = Dictionary(uniqueKeysWithValues: entries.enumerated().map { index, entry in
            (entry.rowIdentity, CGRect(x: 0, y: CGFloat(index * 50), width: 100, height: 48))
        })
        presentation.thumbnails.show(pageRevision: presentation.library.snapshot().revision,
            viewport: CGRect(x: 0, y: 0, width: 100, height: 200), frames: frames)
    }

    private func surface(_ entry: LibraryEntry, in presentation: LibraryPresentation) throws -> LibraryThumbnailSurface {
        try XCTUnwrap(presentation.thumbnails.surfaces[entry.rowIdentity])
    }

    private func visible(_ surface: LibraryThumbnailSurface) -> Bool {
        surface.prepared && !surface.retiring && surface.image.pipeline.imageView.image != nil
            && !surface.image.pipeline.imageView.isHidden && surface.image.pipeline.imageView.window != nil
    }

    private func ready(_ entries: [LibraryEntry], in presentation: LibraryPresentation) async throws {
        try await eventually("real Ready surfaces") {
            entries.allSatisfy { entry in
                presentation.thumbnails.surfaces[entry.rowIdentity].map { visible($0) } ?? false
            } && !presentation.library.snapshot().thumbnails.validationPending
        }
    }

    private func holdBuffer(_ surface: LibraryThumbnailSurface) async throws {
        let state = surface.media.snapshot()
        let read = try surface.media.readAt(generation: state.generation, offset: 0,
            length: UInt32(min(state.source.size, 256 * 1024)), priority: .visible)
        held = try await read.wait()
    }

    private func assertPixels(_ surface: LibraryThumbnailSurface, fixture: LibraryThumbnailFixture) throws {
        let expected = try XCTUnwrap(fixture.previewQuadrantRgba, "Bind the oracle to this exact Pair source")
        let evidence = try JSONSerialization.jsonObject(with: AppleImageEvidence.capture(surface.image.pipeline)) as? [String: Any]
        let pixels = try XCTUnwrap(evidence?["quadrantRgba"] as? [[Int]])
        XCTAssertEqual(expected.count, 4)
        XCTAssertEqual(pixels.count, 4)
        for (actual, oracle) in zip(pixels, expected) {
            XCTAssertEqual(actual.count, 4)
            XCTAssertEqual(oracle.count, 4)
            XCTAssertTrue(oracle.allSatisfy { (0...255).contains($0) })
            for (value, expectedValue) in zip(actual.prefix(3), oracle.prefix(3)) {
                XCTAssertLessThanOrEqual(abs(value - expectedValue), 18)
            }
            if let alpha = actual.last, let expectedAlpha = oracle.last { XCTAssertLessThanOrEqual(abs(alpha - expectedAlpha), 1) }
        }
    }

    private func assertClose(_ report: LibraryThumbnailsCloseReport, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(report.firstError, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty && report.operationSettled && report.mediaDrained, file: file, line: line)
    }

    private func assertDrained(_ surface: LibraryThumbnailSurface, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(surface.image.pipeline.imageView.image, file: file, line: line)
        let state = surface.media.snapshot()
        XCTAssertEqual(state.phase, .closed, file: file, line: line)
        XCTAssertNotNil(state.closeResult, file: file, line: line)
        XCTAssertNil(state.closeResult?.firstError, file: file, line: line)
        XCTAssertEqual(state.closeResult?.cleanupErrors.count, 0, file: file, line: line)
        XCTAssertEqual(state.closeResult?.omittedCleanupErrors, 0, file: file, line: line)
        XCTAssertEqual(state.budget.resources, 0, file: file, line: line)
        XCTAssertEqual(state.budget.inFlight, 0, file: file, line: line)
        XCTAssertEqual(state.budget.compressedBytes, 0, file: file, line: line)
        XCTAssertEqual(state.budget.decodedBytes, 0, file: file, line: line)
    }

    private func mount(_ controller: UIViewController) throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.rootViewController = controller
        window.makeKeyAndVisible()
        self.window = window
    }

    private func eventually(_ stage: String, file: StaticString = #filePath, line: UInt = #line,
                            _ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(20)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Thumbnail wait stage=\(stage) rows=\(presentation?.thumbnails.state.rows.count ?? 0) "
                    + "platformOwners=\(presentation?.thumbnails.surfaces.count ?? 0) "
                    + "validating=\(presentation?.thumbnails.state.validationPending == true) "
                    + "closing=\(presentation?.thumbnails.state.closing == true)", file: file, line: line)
                throw NSError(domain: "LibraryThumbnailContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
