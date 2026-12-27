#if !os(tvOS)
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

@MainActor
final class OnlinePlaybackContracts: XCTestCase {
    func testRepositoryScrapeAndSwitchDuringSeek() async throws {
        guard let raw = ProcessInfo.processInfo.environment["TROVE_MEDIA_LOOPBACK_PORT"],
              let port = UInt16(raw), port != 0 else {
            throw XCTSkip("Run the hosted contract with the shared loopback fixture")
        }
        let base = "http://127.0.0.1:\(port)"
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        let browser = TroveMediaBrowser(library: library)
        do {
            try await exercise(base, browser)
        } catch {
            try? await browser.close()
            _ = try? await library.close()
            throw error
        }
        try await browser.close()
        let report = try await library.close()
        XCTAssertTrue(report.mediaDrained)
        XCTAssertNil(report.firstError)
    }

    private func exercise(_ base: String, _ browser: TroveMediaBrowser) async throws {
        let repo = try await TroveMediaIndex.fetch(url: base + "/index", allowLocal: true)
        XCTAssertEqual(repo.plugins(), ["series", "meta"])
        var keys = [String]()
        for index in 0..<2 {
            let preview = try await repo.inspect(index: UInt32(index))
            let grant = MediaPluginGrant(digest: preview.info().digest, instance: "test", base: base,
                                         allowLocal: true, allowPost: false, scraperId: nil, access: nil)
            let trial: MediaTrial = index == 0 ? .catalog(title: "A&B") : .metadata(query: .title(text: "A&B"))
            keys.append(try await browser.install(preview: preview, grant: grant, trial: trial))
        }
        try await browser.browse(id: keys[0], title: "")
        let page = browser.snapshot()
        XCTAssertEqual(page.entries.map(\.title), ["First", "Next"])
        let matches = try await browser.lookup(id: keys[1], query: .title(text: "A&B"))
        let match = try XCTUnwrap(matches.first { $0.title() == "First" })
        try await browser.setMetadataPriority(priority: .init(title: ["meta"], summary: ["meta"]))
        let device = UIDevice.current.identifierForVendor?.uuidString ?? "local"
        let first = try await browser.play(revision: page.revision, index: 0, device: device)
        _ = try await first.accept(candidates: [match])
        let before = try await first.authorCommands()
        XCTAssertTrue(before.isEmpty)
        XCTAssertEqual(match.authors().map(\.role), ["actor", "director"])
        let command = try await first.acceptAuthors(row: match)
        let batches = try await first.authorCommands()
        XCTAssertEqual(batches.count, 1)
        let batch = try XCTUnwrap(batches.first)
        XCTAssertEqual(batch.commandId, try XCTUnwrap(command))
        XCTAssertEqual(batch.authors.map { "\($0.name) · \($0.role)" }, ["Lee · actor", "Lee · director"])
        let undone = try await first.undoAuthors(commandId: batch.commandId)
        XCTAssertTrue(undone)
        let remaining = try await first.authorCommands()
        XCTAssertTrue(remaining.isEmpty)
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        let root = UIViewController()
        window.rootViewController = root
        window.isHidden = false
        defer { window.isHidden = true; window.rootViewController = nil }
        let url = try NativePlaybackFixture.episode()
        let file = try await TroveMediaSession.openFile(path: url.path)
        do {
            let route = try await file.selectReader(
                hint: MediaFileHint(name: url.lastPathComponent, mediaType: nil), explicitVideo: nil)
            XCTAssertEqual(route, .video)
            let surface = VideoSurface.SurfaceView()
            surface.frame = root.view.bounds
            root.view.addSubview(surface)
            let pane = try await NativeVideoBackend.open(session: file, surface: surface) {
                XCTFail("Unexpected pane error: \($0)")
            }
            await pane.setAudio(muted: false, volume: 0.25)
            XCTAssertEqual(pane.acknowledgedAudio?.muted, false)
            pane.mount()
            try pane.command(.play)
            try await NativePlaybackFixture.wait(file) { $0.presentedReports > 0 }
            try await switchEpisodes(first, browser, root, pane)
            let report = try await pane.close()
            NativePlaybackFixture.assertDrained(file, report)
        } catch {
            _ = try? await file.close()
            throw error
        }
    }

    private func switchEpisodes(_ first: TroveOnlinePlayback, _ browser: TroveMediaBrowser,
                                _ root: UIViewController, _ pane: NativeVideoBackend) async throws {
        let player = OnlinePlayerController(playback: first, browser: browser)
        player.modalPresentationStyle = .fullScreen
        root.present(player, animated: false)
        try await verify(player)
        XCTAssertEqual(pane.acknowledgedAudio?.muted, true)
        await pane.setAudio(muted: false, volume: 0.5)
        XCTAssertEqual(pane.acknowledgedAudio?.muted, true)
        let original = try XCTUnwrap(player.backend)
        try original.command(.seek(positionUs: 6_000_000))
        try press("Next", on: player)
        try await NativePlaybackFixture.wait(first.media()) { $0.phase == .closed }
        let deadline = ContinuousClock.now + .seconds(15)
        while root.presentedViewController == nil || root.presentedViewController === player {
            guard ContinuousClock.now < deadline else { throw MediaError.Backend }
            try await Task.sleep(for: .milliseconds(20))
        }
        let next = try XCTUnwrap(root.presentedViewController as? OnlinePlayerController)
        XCTAssertEqual(next.playback.title(), "Next")
        XCTAssertNotEqual(next.playback.clipId(), first.clipId())
        XCTAssertNil(original.layer.superlayer)
        XCTAssertThrowsError(try original.command(.play))
        try await verify(next)
        XCTAssertEqual(pane.acknowledgedAudio?.muted, true)
        try press("Close", on: next)
        try await NativePlaybackFixture.wait(next.playback.media()) { $0.phase == .closed }
        try await NativePlaybackFixture.wait(next.playback.media()) { _ in
            pane.acknowledgedAudio?.muted == false
        }
        XCTAssertEqual(pane.acknowledgedAudio?.volume, 0.5)
        for item in [first, next.playback] {
            let result = try XCTUnwrap(item.media().snapshot().closeResult)
            NativePlaybackFixture.assertDrained(item.media(), result)
            XCTAssertNil(item.media().snapshot().error)
        }
    }

    private func verify(_ player: OnlinePlayerController) async throws {
        let playback = player.playback
        XCTAssertTrue(playback.hasSubtitle())
        let count = try await playback.commentCount()
        XCTAssertEqual(count, 4)
        try await NativePlaybackFixture.wait(playback.media()) { state in
            guard state.presentedReports > 0, let report = player.backend?.renderReport() else { return false }
            return report.danmakuFrames > 0 && report.subtitleFrames > 0
        }
        let backend = try XCTUnwrap(player.backend)
        XCTAssertNotNil(backend.layer.superlayer)
        XCTAssertEqual(backend.acknowledgedAudio?.muted, false)
        try await playback.filterComments(blockedWords: [], hidden: true)
        try await backend.refreshComments()
        try await playback.filterComments(blockedWords: [], hidden: false)
        try await backend.refreshComments()
        try backend.command(.selectTrack(kind: .subtitle, id: nil))
        XCTAssertEqual(playback.media().snapshot().capabilities?.backend, "liberika")
    }

    private func press(_ name: String, on player: OnlinePlayerController) throws {
        let buttons = player.view.subviews.compactMap { $0 as? UIStackView }.flatMap(\.arrangedSubviews)
        let button = try XCTUnwrap(buttons.first { $0.accessibilityLabel == name } as? UIButton)
        button.sendActions(for: .primaryActionTriggered)
    }
}
#endif
