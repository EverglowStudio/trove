#if TROVE_LIBERIKA && !os(tvOS)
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
            keys.append(try await browser.install(preview: preview, grant: grant, trialTitle: "A&B"))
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
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        let root = UIViewController()
        window.rootViewController = root
        window.isHidden = false
        defer { window.isHidden = true; window.rootViewController = nil }
        let player = OnlinePlayerController(playback: first, browser: browser)
        player.modalPresentationStyle = .fullScreen
        root.present(player, animated: false)
        try await verify(first)
        _ = try first.media().command(command: .seek(positionUs: 6_000_000))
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
        try await verify(next.playback)
        try press("Close", on: next)
        try await NativePlaybackFixture.wait(next.playback.media()) { $0.phase == .closed }
        for item in [first, next.playback] {
            let final = item.media().snapshot()
            XCTAssertEqual(final.budget.resources, 0)
            XCTAssertEqual(final.budget.inFlight, 0)
            XCTAssertNil(final.error)
        }
    }

    private func verify(_ playback: TroveOnlinePlayback) async throws {
        XCTAssertTrue(playback.hasSubtitle())
        let count = try await playback.commentCount()
        XCTAssertEqual(count, 4)
        try await NativePlaybackFixture.wait(playback.media()) { $0.presentedReports > 0 }
        XCTAssertEqual(playback.media().snapshot().capabilities?.backend, "liberika")
    }

    private func press(_ name: String, on player: OnlinePlayerController) throws {
        let buttons = player.view.subviews.compactMap { $0 as? UIStackView }.flatMap(\.arrangedSubviews)
        let button = try XCTUnwrap(buttons.first { $0.accessibilityLabel == name } as? UIButton)
        button.sendActions(for: .primaryActionTriggered)
    }
}
#endif
