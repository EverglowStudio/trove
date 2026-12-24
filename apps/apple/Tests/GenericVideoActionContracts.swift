import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Real product model, Rust sources and MPV; the coordinator supplies inputs and a scene.
/// These contracts do not provision media or establish screen paint or audible output.
@MainActor
final class GenericVideoActionContracts: XCTestCase {
    private struct LibraryInput: Decodable {
        let parentItemId: String?
        let pageIndex: Int
        let itemId: String
        let hash: String
        let size: UInt64
    }
    private struct URLInput: Decodable { let path: String; let size: UInt64 }
    private struct Fixture: Decodable {
        let root: String
        let workspaceId: String
        let video: LibraryInput
        let other: LibraryInput?
        let urlVideo: URLInput?
    }
    private var model: MediaStageTestDriver?
    private var window: UIWindow?

    override func tearDown() async throws {
        if let model {
            model.closeLibrary()
            try await libraryEventually { !model.transitioning && model.library == nil && !model.isOpen }
            if let report = model.sourceCloseResult { try report.requireSuccess() }
            if let report = model.libraryCloseReport {
                XCTAssertNil(report.firstError)
                XCTAssertTrue(report.cleanupErrors.isEmpty)
                XCTAssertTrue(report.mediaDrained && report.cacheClosed && report.clientLocalDrained)
                XCTAssertEqual(report.hostClosed, true)
            }
            XCTAssertNil(model.hostError)
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        model = nil
    }

    func testLibraryExplicitVideoKeepsOriginalAndCloseReopensSource() async throws {
        let fixture = try fixture()
        let model = try mount()
        let library = try await openLibrary(fixture, model: model)
        model.chooseLibraryEntry(try await entry(fixture.video, in: library))
        try await sourceOnly(model)
        let info = try XCTUnwrap(model.libraryInfo)
        let source = try XCTUnwrap(model.state).source
        try await promote(model)
        let backend = try XCTUnwrap(model.video)
        assertSameOriginal(info, source: source, model: model)
        XCTAssertTrue(model.library === library)

        model.setOpen(false)
        let observer = Task { await backend.waitUntilClosed() }
        observer.cancel()
        try await mediaEventually { !model.transitioning && !model.isOpen }
        try assertDrained(model, backend: true)
        let observed = await observer.value
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(observed, model.sourceCloseResult?.backend)
        XCTAssertEqual(repeated, model.sourceCloseResult?.backend)
        XCTAssertTrue(model.library === library)

        model.setOpen(true)
        try await sourceOnly(model)
        assertSameOriginal(info, source: source, model: model)
        // This cancellation contract also works with the same single M3 Item.
        model.playAsVideo()
        XCTAssertTrue(model.canCloseMedia)
        model.setOpen(false)
        try await mediaEventually { !model.transitioning && !model.isOpen }
        try assertDrained(model, backend: false)
    }

    func testLibrarySelectionAndPendingCloseClearVideoIntent() async throws {
        let fixture = try fixture()
        let other = try XCTUnwrap(fixture.other, "Supply a second generic Item for this lifecycle contract")
        XCTAssertTrue(fixture.video.itemId != other.itemId, "Supply distinct Library selections")
        let model = try mount()
        let library = try await openLibrary(fixture, model: model)
        let first = try await entry(fixture.video, in: library)
        model.chooseLibraryEntry(first)
        try await sourceOnly(model)
        let info = try XCTUnwrap(model.libraryInfo)
        let source = try XCTUnwrap(model.state).source
        try await promote(model)
        let backend = try XCTUnwrap(model.video)

        model.chooseLibraryEntry(try await entry(other, in: library))
        try await sourceOnly(model)
        XCTAssertTrue(model.libraryInfo?.itemId == other.itemId, "The selected Item must be exact")
        let retired = await backend.waitUntilClosed()
        XCTAssertTrue(retired.acknowledged && retired.result.drained)
        XCTAssertNil(retired.result.firstError)
        XCTAssertTrue(retired.result.cleanupErrors.isEmpty)
        XCTAssertEqual(retired.result.omittedCleanupErrors, 0)

        model.chooseLibraryEntry(try await entry(fixture.video, in: library))
        try await sourceOnly(model)
        assertSameOriginal(info, source: source, model: model)
        // No suspension: cancel the accepted conversion before its prepare can run.
        model.playAsVideo()
        XCTAssertTrue(model.transitioning)
        XCTAssertTrue(model.canCloseMedia)
        model.setOpen(false)
        try await mediaEventually { !model.transitioning && !model.isOpen }
        try assertDrained(model, backend: false)
        model.setOpen(true)
        try await sourceOnly(model)
        assertSameOriginal(info, source: source, model: model)
    }

    func testNativeURLIntentLifecycleOnly() async throws {
        let fixture = try fixture()
        let input = try XCTUnwrap(fixture.urlVideo, "Supply a native URL for lifecycle checks, not M3 playback evidence")
        let url = URL(fileURLWithPath: input.path)
        XCTAssertTrue(url.pathExtension.isEmpty, "Supply a file with no extension")
        let model = try mount()
        model.choose(url)
        try await sourceOnly(model)
        let source = try XCTUnwrap(model.state).source
        XCTAssertEqual(source.size, input.size)
        try await promote(model)
        XCTAssertTrue(model.state?.source == source, "The Rust source identity and size must not change")
        let firstBackend = try XCTUnwrap(model.video)
        // Even selecting the same URL again must clear its previous renderer intent.
        model.choose(url)
        try await sourceOnly(model)
        XCTAssertTrue(model.state?.source == source, "Reselection must preserve this fixture's source")
        let retired = await firstBackend.waitUntilClosed()
        XCTAssertTrue(retired.acknowledged && retired.result.drained)

        try await promote(model)
        let backend = try XCTUnwrap(model.video)
        model.setActive(false)
        try await mediaEventually { !model.transitioning && !model.isOpen }
        try assertDrained(model, backend: true)
        let report = await backend.waitUntilClosed()
        XCTAssertEqual(report, model.sourceCloseResult?.backend)
        model.setActive(true)
        try await sourceOnly(model)
        XCTAssertTrue(model.state?.source == source, "Foreground must reopen the same source without override")
    }

    private func fixture() throws -> Fixture {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_GENERIC_VIDEO_MANIFEST"],
            "The coordinator must supply a generic-video manifest; no fixture is generated")
        return try JSONDecoder().decode(Fixture.self, from: Data(contentsOf: URL(fileURLWithPath: path)))
    }

    private func mount() throws -> MediaStageTestDriver {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first,
            "The coordinator must provide an active UI scene")
        let model = MediaStageTestDriver()
        self.model = model
        let window = UIWindow(windowScene: scene)
        window.rootViewController = VideoControlsViewController(session: model)
        window.makeKeyAndVisible()
        self.window = window
        return model
    }

    private func openLibrary(_ fixture: Fixture, model: MediaStageTestDriver) async throws -> LibraryPresentation {
        model.openLibrary(LibraryConfiguration(root: URL(fileURLWithPath: fixture.root, isDirectory: true),
            workspaceID: fixture.workspaceId, location: .local))
        try await libraryEventually { !model.transitioning }
        XCTAssertNil(model.hostError)
        return try XCTUnwrap(model.library)
    }

    private func entry(_ input: LibraryInput, in library: LibraryPresentation) async throws -> LibraryEntry {
        guard input.pageIndex >= 0 else { throw LibraryError.InvalidInput }
        // Use exactly the coordinator's page, never search the Library for media.
        try await library.library.showDirectory(parentItemId: input.parentItemId)
        for _ in 0..<input.pageIndex { try await library.library.nextPage() }
        try await libraryEventually {
            library.canBrowse && library.state.parentItemId == input.parentItemId
                && library.state.entries.contains { $0.itemId == input.itemId }
        }
        XCTAssertNil(library.state.error)
        let entry = try XCTUnwrap(library.state.entries.first { $0.itemId == input.itemId })
        let file = try XCTUnwrap(entry.file)
        XCTAssertTrue(file.hash == input.hash && file.size == input.size, "The manifest must match the exact Ready file")
        XCTAssertEqual(file.mediaType, "application/octet-stream")
        XCTAssertTrue(URL(fileURLWithPath: entry.displayName).pathExtension.isEmpty, "Supply a generic name without extension")
        return entry
    }

    private func sourceOnly(_ model: MediaStageTestDriver) async throws {
        try await mediaEventually { !model.transitioning }
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.state?.error)
        XCTAssertTrue(model.isOpen)
        XCTAssertEqual(model.selectionKind, .source)
        XCTAssertNil(model.video)
        XCTAssertNil(model.image)
        XCTAssertNil(model.comic)
        XCTAssertNil(model.state?.capabilities)
        XCTAssertTrue(model.canPlayAsVideo)
    }

    private func promote(_ model: MediaStageTestDriver) async throws {
        XCTAssertTrue(model.canPlayAsVideo)
        model.playAsVideo()
        try await mediaEventually {
            !model.transitioning && (model.state?.capabilities?.backend == "libmpv"
                || model.hostError != nil || model.state?.error != nil || model.state?.phase == .unsupported)
        }
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.explicitVideoError)
        XCTAssertNil(model.state?.error)
        XCTAssertTrue(model.isOpen && model.canControlVideo)
        XCTAssertEqual(model.selectionKind, .video)
        XCTAssertNotNil(model.video)
        XCTAssertNil(model.image)
        XCTAssertNil(model.comic)
        XCTAssertEqual(model.state?.capabilities?.backend, "libmpv")
    }

    private func assertSameOriginal(_ info: LibraryMediaInfo, source: SourceDescriptor, model: MediaStageTestDriver) {
        XCTAssertTrue(model.libraryInfo?.itemId == info.itemId, "Item identity must not change")
        XCTAssertTrue(model.libraryInfo?.file == info.file, "Hash, size and media type must not change")
        XCTAssertTrue(model.libraryInfo?.displayName == info.displayName, "Item name must not change")
        XCTAssertEqual(info.representation, .original)
        XCTAssertEqual(model.libraryInfo?.representation, .original)
        XCTAssertTrue(model.state?.source == source, "Rust source identity and size must not change")
    }

    private func assertDrained(_ model: MediaStageTestDriver, backend: Bool) throws {
        let report = try XCTUnwrap(model.sourceCloseResult)
        try report.requireSuccess()
        XCTAssertTrue(report.complete)
        try XCTUnwrap(report.media).requireSuccess()
        if backend { XCTAssertTrue(try XCTUnwrap(report.backend).acknowledged) }
        else { XCTAssertNil(report.backend) }
        let state = try XCTUnwrap(model.state)
        XCTAssertEqual(state.phase, .closed)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
        XCTAssertFalse(model.hasBytes || model.reading || model.isOpen)
        XCTAssertNil(model.video)
        XCTAssertNil(model.image)
        XCTAssertNil(model.comic)
        XCTAssertNil(model.hostError)
    }

    private func libraryEventually(_ predicate: @MainActor () -> Bool) async throws {
        try await eventually(.seconds(20), predicate)
    }
    private func mediaEventually(_ predicate: @MainActor () -> Bool) async throws {
        try await eventually(.seconds(15), predicate)
    }
    private func eventually(_ duration: Duration, _ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + duration
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for the actual generic-video action or owned close")
                throw NSError(domain: "Trove.GenericVideoAction", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
