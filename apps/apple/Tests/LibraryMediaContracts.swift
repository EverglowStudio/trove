import CryptoKit
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Prepared consumer contracts, requiring a coordinator-provisioned isolated Library.
/// These use generated Rust objects, real CAS reads and the existing platform renderers.
@MainActor
final class LibraryMediaContracts: XCTestCase {
    private struct Fixture: Decodable {
        let root: String
        let workspaceId: String
        let pageFolderId: String
        let mediaFolderId: String
        let bytesItemId: String
        let imageItemId: String
        let comicItemId: String
        let videoItemId: String
        let prefixSha256: String
        let imageWidth: UInt32
        let imageHeight: UInt32

        var configuration: LibraryConfiguration {
            LibraryConfiguration(root: URL(fileURLWithPath: root, isDirectory: true),
                workspaceID: workspaceId, location: .local)
        }
    }

    private var presentation: LibraryPresentation?
    private var selections: [TroveLibraryMedia] = []
    private var held: TroveMediaBuffer?
    private var model: MediaStageTestDriver?
    private var window: UIWindow?

    override func tearDown() async throws {
        held = nil
        var failure: Error?
        if let model {
            model.closeLibrary()
            do { try await eventually { !model.transitioning && model.library == nil && !model.isOpen } }
            catch { failure = error }
            if let error = model.hostError { XCTFail(error) }
        }
        presentation?.beginClose()
        for selection in selections {
            do { try await selection.close() } catch { failure = failure ?? error }
        }
        if let presentation {
            do { _ = try await presentation.close() } catch { failure = failure ?? error }
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        model = nil
        presentation = nil
        selections = []
        if let failure { throw failure }
    }

    private func fixture() throws -> Fixture {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_M12_LIBRARY_MANIFEST"],
            "Provision an isolated Library and pass its manifest; see apps/apple/LIBRARY.md")
        return try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    private func open(_ fixture: Fixture) async throws -> LibraryPresentation {
        let presentation = try await LibraryPresentation.open(fixture.configuration)
        self.presentation = presentation
        return presentation
    }

    private func entry(_ id: String, in presentation: LibraryPresentation) throws -> LibraryEntry {
        try XCTUnwrap(presentation.state.entries.first { $0.itemId == id })
    }

    private func mediaFolder(_ fixture: Fixture, in presentation: LibraryPresentation) async throws {
        presentation.showDirectory(fixture.mediaFolderId)
        try await eventually {
            presentation.state.parentItemId == fixture.mediaFolderId && !presentation.state.loading
        }
        XCTAssertNil(presentation.state.error)
        XCTAssertNil(presentation.operationError)
    }

    private func select(_ entry: LibraryEntry, in presentation: LibraryPresentation) async throws -> TroveLibraryMedia {
        let file = try XCTUnwrap(entry.file)
        let selected = try await presentation.library.openItem(itemId: entry.itemId,
            expectedHash: file.hash, expectedSize: file.size)
        selections.append(selected)
        return selected
    }

    private func prefix(_ media: TroveMediaSession) async throws -> Data {
        let state = media.snapshot()
        let read = try media.readAt(generation: state.generation, offset: 0,
            length: UInt32(min(state.source.size, 256 * 1024)), priority: .visible)
        held = try await read.wait()
        let buffer = try XCTUnwrap(held)
        var data = Data(count: Int(buffer.length()))
        try buffer.copyInto(destination: &data)
        held = nil
        return data
    }

    private func assertDrained(_ report: LibraryCloseReport, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(report.firstError, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty, file: file, line: line)
        XCTAssertTrue(report.mediaDrained, file: file, line: line)
        XCTAssertTrue(report.cacheClosed, file: file, line: line)
        XCTAssertTrue(report.clientLocalDrained, file: file, line: line)
        XCTAssertEqual(report.hostClosed, true, file: file, line: line)
        // Client cleanup acknowledgement is reported separately by Rust.
    }

    func testRustPagesReplaceRatherThanAccumulateAndRefreshThroughStates() async throws {
        let fixture = try fixture()
        let presentation = try await open(fixture)
        XCTAssertNil(presentation.state.parentItemId)
        presentation.showDirectory(fixture.pageFolderId)
        try await eventually {
            presentation.state.parentItemId == fixture.pageFolderId && !presentation.state.loading
        }
        let first = presentation.state.entries.map(\.rowIdentity)
        XCTAssertEqual(first.count, 64)
        XCTAssertTrue(presentation.state.hasMore)
        presentation.nextPage()
        try await eventually { !presentation.state.loading && presentation.state.entries.count == 1 }
        XCTAssertFalse(presentation.state.hasMore)
        XCTAssertTrue(Set(first).isDisjoint(with: presentation.state.entries.map(\.rowIdentity)))
        presentation.refresh()
        try await eventually { !presentation.state.loading && presentation.state.entries.map(\.rowIdentity) == first }
        presentation.showDirectory(nil)
        try await eventually { presentation.state.parentItemId == nil && !presentation.state.loading }
        assertDrained(try await presentation.close())
        XCTAssertTrue(presentation.state.closed)
    }

    func testPinnedVersionAndSingleSelectionCloseLeaveSiblingUsable() async throws {
        let fixture = try fixture()
        let presentation = try await open(fixture)
        try await mediaFolder(fixture, in: presentation)
        let entry = try entry(fixture.bytesItemId, in: presentation)
        let file = try XCTUnwrap(entry.file)
        let first = try await select(entry, in: presentation)
        let sibling = try await select(entry, in: presentation)
        XCTAssertEqual(first.info().file, file)
        XCTAssertEqual(first.media().snapshot().source.identity, .cas(hash: file.hash))
        XCTAssertEqual(first.media().snapshot().source.size, file.size)
        XCTAssertEqual(first.info().representation, .original)
        do {
            _ = try await presentation.library.openItem(itemId: entry.itemId,
                expectedHash: file.hash, expectedSize: file.size + 1)
            XCTFail("A row's expected size must be checked by Rust")
        } catch { XCTAssertEqual(error as? LibraryError, .VersionChanged) }
        try await first.close()
        XCTAssertEqual(first.media().snapshot().phase, .closed)
        XCTAssertFalse(presentation.library.snapshot().closed)
        let data = try await prefix(sibling.media())
        XCTAssertEqual(data.count, 256 * 1024)
        XCTAssertEqual(SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined(), fixture.prefixSha256)
        try await sibling.close()
        assertDrained(try await presentation.close())
    }

    func testCancelledCloseObserverDoesNotReleaseHeldBufferOrClaimDrain() async throws {
        let fixture = try fixture()
        let presentation = try await open(fixture)
        try await mediaFolder(fixture, in: presentation)
        let selected = try await select(try entry(fixture.bytesItemId, in: presentation), in: presentation)
        let media = selected.media()
        let read = try media.readAt(generation: media.snapshot().generation, offset: 0,
            length: 256 * 1024, priority: .visible)
        held = try await read.wait()
        selected.beginClose()
        let observer = Task { try await selected.close() }
        observer.cancel()
        try await eventually { media.snapshot().phase == .closing }
        XCTAssertEqual(held?.length(), 256 * 1024)
        XCTAssertGreaterThan(media.snapshot().budget.resources, 0)
        XCTAssertNil(media.snapshot().closeResult)
        XCTAssertFalse(presentation.library.snapshot().closed)
        held = nil
        try await selected.close()
        try await observer.value
        XCTAssertEqual(media.snapshot().phase, .closed)
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        assertDrained(try await presentation.close())
    }

    func testRealStageSilentBackendTimeoutKeepsReaderOwnedUntilNativeDrain() async throws {
        let fixture = try fixture()
        let presentation = try await open(fixture)
        let library = presentation.library
        try await library.showDirectory(parentItemId: fixture.mediaFolderId)
        let entry = try XCTUnwrap(library.snapshot().entries.first { $0.itemId == fixture.videoItemId })
        let file = try XCTUnwrap(entry.file)
        let app = try TroveUiApp.fromLibrary(library: library, nodeId: "test-stage", commandStorePath: nil)
        let wsStoreDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-libmedia-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: wsStoreDir, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: wsStoreDir) }
        let coord = try await app.openCoordinator(
            persistedWorkspaceJson: nil,
            workspaceStorePath: wsStoreDir.appendingPathComponent("workspace.sqlite").path
        )
        _ = try await coord.reconcilePanesJson()
        let initialWs = try UiJson.decode(WorkspaceSnapshot.self, from: coord.workspaceSnapshotJson())
        let sourceTabId = initialWs.activeTabId
        let sourceViewPaneId = try XCTUnwrap(initialWs.tabs[sourceTabId]?.root.collectPanes().first?.paneId)
        let target = MediaOpenTarget(
            sessionId: "local-video", queryGeneration: 1, rowId: entry.rowIdentity,
            title: entry.displayName, workId: nil, artifactId: nil, bindingId: entry.entryId,
            fileId: entry.itemId, expectedHash: file.hash, expectedSize: file.size,
            aliasOccurrence: nil, mediaKind: .video
        )
        let mediaPaneIdOpt = try await coord.openMediaFromViewJson(
            tabId: sourceTabId,
            viewPaneId: sourceViewPaneId,
            targetJson: UiJson.encode(target)
        )
        let mediaPaneId = try XCTUnwrap(mediaPaneIdOpt)
        _ = try await coord.reconcilePanesJson()
        let obs = try coord.observeMediaStage(paneId: mediaPaneId)
        let initialStage = try UiJson.decode(MediaStageSnapshot.self, from: obs.initialEnvelope().json)
        let updates = try obs.updates()
        if !(initialStage.activeMediaGeneration == initialStage.mediaGeneration && initialStage.currentTarget == target) {
            for try await update in updates {
                let view = try UiJson.decode(MediaStageSnapshot.self, from: update.json)
                if case .error(let error) = view.playbackState {
                    throw UiError(code: .internal, message: "Stage failed to open: \(error)")
                }
                if view.activeMediaGeneration == view.mediaGeneration, view.currentTarget == target { break }
            }
        }
        try await updates.close()
        let selection = try XCTUnwrap(coord.activeMediaForPane(paneId: mediaPaneId))
        selections.append(selection)
        let media = selection.media()
        XCTAssertEqual(media.snapshot().source.identity, .cas(hash: file.hash))
        let length = UInt32(min(file.size, 256 * 1024))
        let read = try media.readAt(generation: media.snapshot().generation, offset: 0,
            length: length, priority: .visible)
        held = try await read.wait()
        let surface = VideoSurface.SurfaceView()
        let backend = try await NativeVideoBackend.open(session: media, surface: surface) { error in
            XCTFail("Backend error: \(error)")
        }

        // Keep the actual CAS buffer resident without mounting the presenter.
        let closeObs = try coord.observeMediaStage(paneId: mediaPaneId)
        let phases = try closeObs.updates()
        _ = try await coord.dispatchMediaStageJson(paneId: mediaPaneId, intentJson: UiJson.encode(MediaStageIntent.close))
        for try await update in phases {
            let view = try UiJson.decode(MediaStageSnapshot.self, from: update.json)
            if view.closePhase == .stoppingAudio, !view.pendingWork.isEmpty { break }
        }
        try await phases.close()
        for (phase, reply) in [(MediaStageClosePhase.stoppingAudio, MediaStageReply.audioStopped()),
                               (.releasingSurfaces, .surfacesReleased())] {
            let view = try UiJson.decode(MediaStageSnapshot.self, from: coord.mediaStageSnapshotJson(paneId: mediaPaneId))
            XCTAssertEqual(view.closePhase, phase)
            let task = try XCTUnwrap(view.pendingWork.first).identity.native
            _ = try await coord.completeMediaStageWorkTwoPhaseJson(paneId: mediaPaneId, task: task, replyJson: UiJson.encode(reply))
            XCTAssertTrue(try coord.acknowledgeMediaStageWork(paneId: mediaPaneId, task: task))
        }
        let waiting = try UiJson.decode(MediaStageSnapshot.self, from: coord.mediaStageSnapshotJson(paneId: mediaPaneId))
        XCTAssertEqual(waiting.closePhase, .awaitingBackendAck)
        XCTAssertEqual(waiting.pendingWork.count, 1)
        let pending = try XCTUnwrap(waiting.pendingWork.first)
        XCTAssertEqual(pending.work, .awaitBackendClose(paneId: mediaPaneId))
        XCTAssertEqual(try coord.mediaStageWorkDisposition(paneId: mediaPaneId, task: pending.identity.native), .outstanding)
        let nativeClose = Task { try await backend.close() }

        // Withhold BackendClosed entirely. The production deadline must return an honest
        // non-clean report without waiting on the live buffer or consuming the missing receipt.
        let report = try await coord.close()
        XCTAssertFalse(report.clean)
        XCTAssertTrue(
            report.errors.contains { $0.contains("close timed out awaiting host acknowledgements in phase AwaitingBackendAck") },
            "\(report.errors)"
        )
        XCTAssertTrue(
            report.errors.contains { $0.contains("await_backend_close") || $0.contains("outstanding=1") },
            "\(report.errors)"
        )
        XCTAssertNil(coord.activeMediaForPane(paneId: mediaPaneId))
        XCTAssertEqual(held?.length(), length)
        XCTAssertEqual(media.snapshot().phase, .closing)
        XCTAssertGreaterThan(media.snapshot().budget.resources, 0)
        XCTAssertNil(media.snapshot().closeResult)

        held = nil
        let native = try await nativeClose.value
        try native.requireSuccess()
        try await selection.close()
        let drained = media.snapshot()
        XCTAssertEqual(drained.phase, .closed)
        XCTAssertNotNil(drained.closeResult)
        XCTAssertNil(drained.closeResult?.firstError)
        XCTAssertEqual(drained.budget.compressedBytes, 0)
        XCTAssertEqual(drained.budget.decodedBytes, 0)
        let repeated = try await coord.close()
        XCTAssertFalse(repeated.clean)
        XCTAssertEqual(repeated.errors, report.errors)
        _ = try await app.close()
        assertDrained(try await presentation.close())
    }

    func testProductImageComicVideoAndBackgroundOwnerDrain() async throws {
        let fixture = try fixture()
        let model = MediaStageTestDriver()
        self.model = model
        model.openLibrary(fixture.configuration)
        try await eventually { !model.transitioning && model.library != nil }
        let library = try XCTUnwrap(model.library)
        try await mediaFolder(fixture, in: library)
        let sibling = try await select(try entry(fixture.bytesItemId, in: library), in: library)

        model.chooseLibraryEntry(try entry(fixture.imageItemId, in: library))
        try await eventually { !model.transitioning && model.image != nil }
        let image = try XCTUnwrap(model.image)
        try mount(ImageReaderViewController(presentation: image))
        try await eventually { image.state.phase == .submitted }
        XCTAssertEqual(image.state.metadata?.width, fixture.imageWidth)
        XCTAssertEqual(image.state.metadata?.height, fixture.imageHeight)
        XCTAssertNotNil(image.pipeline.imageView.image?.cgImage)
        XCTAssertNil(model.video)
        XCTAssertEqual(model.libraryInfo?.itemId, fixture.imageItemId)

        model.chooseLibraryEntry(try entry(fixture.comicItemId, in: library))
        try await eventually { !model.transitioning && model.comic != nil }
        let comic = try XCTUnwrap(model.comic)
        try mount(ComicReaderViewController(presentation: comic))
        try await eventually { comic.pages.first?.image.state.phase == .submitted }
        XCTAssertNil(image.pipeline.imageView.image)
        XCTAssertEqual(image.state.phase, .closed)
        comic.turn(.forward)
        try await eventually { comic.state?.first == 1 && comic.pages.first?.image.state.phase == .submitted }

        try mount(VideoControlsViewController(session: model))
        model.chooseLibraryEntry(try entry(fixture.videoItemId, in: library))
        try await eventually { !model.transitioning && model.canControlVideo }
        model.videoCommand(.play)
        try await eventually { model.state?.phase == .playing && (model.state?.presentedReports ?? 0) > 0 }
        XCTAssertTrue(comic.pages.isEmpty)
        XCTAssertEqual(comic.state?.closed, true)
        model.setOpen(false)
        try await eventually { !model.transitioning && !model.isOpen }
        XCTAssertTrue(model.library === library)
        XCTAssertNil(model.libraryCloseReport)
        XCTAssertEqual(model.state?.phase, .closed)
        XCTAssertEqual(model.state?.budget.resources, 0)
        let siblingBytes = try await prefix(sibling.media())
        XCTAssertEqual(siblingBytes.count, 256 * 1024)

        model.chooseLibraryEntry(try entry(fixture.bytesItemId, in: library))
        try await eventually { !model.transitioning && model.canRead }
        model.read()
        try await eventually { !model.reading && model.hasBytes }
        model.setActive(false)
        try await eventually { !model.transitioning && !model.isOpen && model.library == nil }
        XCTAssertFalse(model.hasBytes)
        XCTAssertEqual(model.state?.budget.resources, 0)
        XCTAssertEqual(model.state?.budget.compressedBytes, 0)
        assertDrained(try XCTUnwrap(model.libraryCloseReport))
        XCTAssertEqual(sibling.media().snapshot().phase, .closed)
        XCTAssertNil(model.hostError)

        model.setActive(true)
        try await eventually { !model.transitioning && model.library != nil }
        XCTAssertNil(model.library?.state.parentItemId)
        XCTAssertFalse(model.isOpen, "Reopening a Library returns to Rust's root page; it does not retarget an old row")
    }

    private func mount(_ controller: UIViewController) throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        if window == nil {
            let window = UIWindow(windowScene: scene)
            window.makeKeyAndVisible()
            self.window = window
        }
        window?.rootViewController = controller
    }

    private func eventually(_ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(20)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for the actual Library, renderer or resource drain")
                throw NSError(domain: "LibraryMediaContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
