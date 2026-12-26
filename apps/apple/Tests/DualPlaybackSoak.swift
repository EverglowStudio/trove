#if targetEnvironment(macCatalyst)
@preconcurrency import AVFoundation
import Darwin
import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Run alone in an isolated Catalyst test host. Set TROVE_DUAL_SOAK=smoke or 30m
/// and TROVE_DUAL_A and TROVE_DUAL_B to separate absolute 1920x1080 MP4 paths with audio.
/// Correlate E04 start/end Unix timestamps with the independent import run.
@MainActor
final class DualPlaybackSoak: XCTestCase {
    private let tab = "dual"
    private let panes = ["left", "right"]
    private let volume: Float = 0.15

    private func record(_ event: String, _ fields: [String: Any] = [:]) throws {
        var row = fields
        row["event"] = event
        row["unix_ms"] = Int64(Date().timeIntervalSince1970 * 1_000)
        let data = try JSONSerialization.data(withJSONObject: row, options: [.sortedKeys])
        print("E04 \(String(decoding: data, as: UTF8.self))")
    }

    private func require(_ condition: Bool, _ reason: String) throws {
        guard condition else { throw UiError(code: .failedPrecondition, message: reason) }
    }

    private func waitFor(_ reason: String, until ready: @MainActor () async throws -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !(try await ready()) {
            try require(ContinuousClock.now < deadline, reason)
            try await Task.sleep(for: .milliseconds(25))
        }
    }

    func testDualPlayback() async throws {
        let env = ProcessInfo.processInfo.environment
        guard let mode = env["TROVE_DUAL_SOAK"] else { throw XCTSkip("Opt-in E04 Catalyst soak") }
        try require(["smoke", "30m"].contains(mode), "Expected TROVE_DUAL_SOAK=smoke or 30m")
        let seconds = mode == "30m" ? 1800 : 12
        try record("plan", [
            "mode": mode, "seconds": seconds, "pid": ProcessInfo.processInfo.processIdentifier,
            "external": ["continuous_import"],
            "window": "same_scene_sidebar_uiwindow",
            "receipt": "discard_save_as_result_and_replay_original_id_in_private_local_library",
            "uncovered": ["transport_loss", "reconnect", "daemon_write_recovery", "automatic_ledger_recovery",
                          "separate_scenes",
                          "compositor_pixels", "physical_audio", "global_observer_and_decoder_counts"]
                + (mode == "smoke" ? ["30m", "200_switches", "rss_growth"] : [])
        ])
        var urls: [URL] = []
        for key in ["TROVE_DUAL_A", "TROVE_DUAL_B"] {
            let path = try XCTUnwrap(env[key], "Missing \(key)")
            try require(path.hasPrefix("/"), "Expected absolute path for \(key)")
            let url = URL(fileURLWithPath: path)
            let asset = AVURLAsset(url: url)
            let tracks = try await asset.loadTracks(withMediaType: .video)
            let track = try XCTUnwrap(tracks.first)
            let size = try await track.load(.naturalSize)
            let duration = try await asset.load(.duration).seconds
            let audio = try await asset.loadTracks(withMediaType: .audio)
            try require(tracks.count == 1 && size == CGSize(width: 1920, height: 1080)
                        && !audio.isEmpty && duration.isFinite && duration >= Double(seconds + 10),
                        "\(key) must have one 1080p video, audio and at least \(seconds + 10)s")
            try record("input", ["slot": key, "width": size.width, "height": size.height,
                                 "seconds": duration, "audio_tracks": audio.count])
            urls.append(url)
        }

        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent("dual-\(UUID().uuidString)")
        let library: TroveLibrary
        let workspaceId: String
        if let socket = env["TROVE_DUAL_PLATFORM_SOCK"] {
            let args = ProcessInfo.processInfo.arguments
            func argument(_ flag: String) -> String? {
                guard let i = args.firstIndex(of: flag), i + 1 < args.count else { return nil }
                return args[i + 1]
            }
            let management = URL(fileURLWithPath: socket).deletingLastPathComponent()
                .appendingPathComponent("management.sock").path
            workspaceId = "macgui22-p5"
            try require(socket.hasSuffix("/platform.sock") && socket.hasPrefix("/")
                && argument("-trove-platform-sock") == socket && argument("-trove-management-sock") == management
                && argument("-trove-workspace") == workspaceId && args.contains("-trove-management-token=")
                && args.contains("-trove-read-only"), "Unexpected import service")
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
            library = try await TroveLibrary.connectDaemon(
                platformSock: socket, managementSock: management, workspaceId: workspaceId,
                fileGrantToken: nil, mediaCacheRoot: directory.path, location: .local)
        } else {
            try require(mode == "smoke", "The long run requires a live import service")
            workspaceId = "default"
            library = try await TroveLibrary.initializeLocal(root: directory.path, workspaceId: workspaceId)
        }
        let host: UiHostController
        do {
            let app = try TroveUiApp.fromLibrary(library: library, nodeId: "apple-dual", commandStorePath: nil)
            do {
                host = try UiHostController(appDriver: app, library: library, uiApp: app,
                                            persistedWorkspaceJson: UiJson.encode(workspace(workspaceId)))
            } catch {
                _ = try await app.close()
                throw error
            }
        } catch {
            _ = try await library.close()
            try FileManager.default.removeItem(at: directory)
            throw error
        }

        let window = UIWindow(windowScene: scene)
        let tree = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        window.frame = CGRect(x: 0, y: 0, width: 1280, height: 720)
        window.rootViewController = tree
        window.makeKeyAndVisible()
        tree.view.frame = window.bounds
        tree.view.layoutIfNeeded()
        let stages = panes.compactMap { tree.mediaStageController(for: $0) }
        var failure: Error?
        do {
            try require(stages.count == 2 && !tree.isStackedDegradationBarVisible, "Need two visible panes")
            try record("idle", ["sessions": stages.compactMap(\.mediaSession).count,
                                "backends": stages.compactMap(\.videoBackend).count, "rss": try rss()])
            for (stage, url) in zip(stages, urls) {
                try require(stage.mediaSession == nil && stage.videoBackend == nil
                            && host.hasMediaStageDriver(paneId: stage.paneId), "Unexpected initial stage")
                try await stage.attachLocalFileSession(url: url, autoPlay: true)
                try await bind(stage, host: host)
            }
            try await runPlayback(host, stages, scene, seconds)
        } catch {
            failure = error
        }

        let sessions = stages.compactMap(\.mediaSession)
        weak var left = stages.first?.videoBackend
        weak var right = stages.last?.videoBackend
        try? record("closing", ["playback_completed": failure == nil])
        let closing = ProcessInfo.processInfo.systemUptime
        let report = await host.closeAll()
        window.isHidden = true
        window.rootViewController = nil
        while (left != nil || right != nil) && ProcessInfo.processInfo.systemUptime - closing < 5 {
            try await Task.sleep(for: .milliseconds(20))
        }
        let elapsed = ProcessInfo.processInfo.systemUptime - closing
        let released = stages.allSatisfy {
            $0.videoBackend == nil && $0.mediaSession == nil
                && $0.videoSurfaceView.videoLayer == nil && $0.unacknowledgedRetainedResources.isEmpty
                && host.pendingMediaStageWork(paneId: $0.paneId).isEmpty && !host.hasMediaStageDriver(paneId: $0.paneId)
        } && left == nil && right == nil
        try record("close", ["seconds": elapsed, "clean": report.clean, "errors": report.errors.count,
                             "released": released, "sessions_checked": sessions.count, "rss": try rss()])
        for (index, session) in sessions.enumerated() {
            let state = session.snapshot()
            let budget = state.budget
            try record("drain", ["session_index": index, "closed": state.phase == .closed, "resources": budget.resources,
                                 "in_flight": budget.inFlight, "compressed": budget.compressedBytes,
                                 "decoded": budget.decodedBytes])
            XCTAssertEqual(state.phase, .closed)
            XCTAssertNil(state.closeResult?.firstError)
            XCTAssertEqual(state.closeResult?.cleanupErrors.count, 0)
            XCTAssertEqual(state.closeResult?.omittedCleanupErrors, 0)
            XCTAssertEqual(budget.resources, 0)
            XCTAssertEqual(budget.inFlight, 0)
            XCTAssertEqual(budget.compressedBytes, 0)
            XCTAssertEqual(budget.decodedBytes, 0)
        }
        XCTAssertTrue(released && report.clean && report.errors.isEmpty)
        XCTAssertLessThanOrEqual(elapsed, 5)
        if report.clean { try FileManager.default.removeItem(at: directory) }
        if let failure { throw failure }
        XCTAssertEqual(sessions.count, 2)
    }

    private func workspace(_ workspaceId: String) -> WorkspaceSnapshot {
        func leaf(_ id: String) -> PaneNode {
            .leaf(Pane(paneId: id, kind: .media(MediaPaneState(
                binding: nil, positionMs: 0, isPlaying: false, wasPlayingBeforeLeave: false,
                playerPinned: false, volume: volume, userMuted: false
            ))))
        }
        let split = WorkspaceTab(
            tabId: tab, title: "Dual", pinState: .unpinned,
            kind: .split(sourceTabId: "recent_imports", sourceViewId: "recent_imports"),
            root: .split(id: "split", axis: .horizontal, ratio: 0.5, first: leaf(panes[0]), second: leaf(panes[1]))
        )
        return WorkspaceSnapshot(
            workspaceId: workspaceId, activeTabId: tab, activeFixedEntry: nil, focusedPaneId: panes[0],
            activeAudioPaneId: nil, iconOnlyTabs: [], normalTabs: [], unpinnedTabs: [tab],
            fixedBottom: [], tabs: [tab: split], closed: false
        )
    }

    private func bind(_ stage: MediaStageViewController, host: UiHostController) async throws {
        let session = try XCTUnwrap(stage.mediaSession)
        try await waitFor("Missing real liberika playback or selected audio in \(stage.paneId)") {
            let state = session.snapshot()
            guard let audio = state.observedAudioTrack, let caps = state.capabilities else { return false }
            return state.phase == .playing && state.presentedReports > 0 && (state.observedPositionUs ?? 0) > 0
                && caps.backend == "liberika" && caps.output == "Metal"
                && caps.tracks.contains { $0.kind == .audio && $0.id == audio }
        }
        let state = session.snapshot()
        guard case let .versioned(id, version) = state.source.identity else {
            throw UiError(code: .failedPrecondition, message: "Expected versioned Rust file")
        }
        // The local open already owns the reader. Register it before publishing the binding
        // so the stage does not try to restore this non-CAS identity from the empty library.
        let target = MediaOpenTarget(
            sessionId: stage.paneId, queryGeneration: state.generation, rowId: stage.paneId, title: stage.paneId,
            workId: nil, artifactId: nil, bindingId: version, fileId: id, expectedHash: "",
            expectedSize: state.source.size, aliasOccurrence: nil, mediaKind: .video
        )
        host.registerPendingMediaOpenSource(sessionId: target.sessionId, queryGeneration: target.queryGeneration, target: target)
        try record("attached", ["pane": stage.paneId, "backend": state.capabilities?.backend ?? "",
                                "output": state.capabilities?.output ?? "", "size": state.source.size,
                                "duration_us": state.capabilities?.durationUs ?? 0,
                                "track": state.observedAudioTrack ?? "", "reports": state.presentedReports])
        host.clearAudioEventLog()
        await host.dispatchWorkspace(.updateMediaStageState(
            tabId: tab, paneId: stage.paneId, binding: target.asPaneBinding, mediaKind: .video,
            positionMs: (state.observedPositionUs ?? 0) / 1000, isPlaying: true, activateAudio: true
        ))
        try await waitFor("Missing initial audio directive for \(stage.paneId)") {
            host.audioEventLog.last == .applyAudioState(paneId: stage.paneId, volume: volume, effectiveMuted: false)
        }
    }

    private func runPlayback(_ host: UiHostController, _ stages: [MediaStageViewController],
                             _ scene: UIWindowScene, _ seconds: Int) async throws {
        let sessions = try stages.map { try XCTUnwrap($0.mediaSession) }
        let backends = try stages.map { try XCTUnwrap($0.videoBackend) }
        let initial = sessions.map { $0.snapshot() }
        try require(initial[0].source.identity != initial[1].source.identity && backends[0] !== backends[1],
                    "Expected separate local sources and backends")
        try require(initial.allSatisfy { $0.observedAudioTrack != nil && $0.phase == .playing },
                    "Both audio tracks must be selected before starting")
        let full = seconds == 1800
        let start = ProcessInfo.processInfo.systemUptime
        var previous = initial
        let samplePeriod = 2
        var baseline: [UInt64] = []
        var tail: [UInt64] = []
        var switches = 0
        var cycles = 0
        var receiptChecks = 0
        var owner = 1
        try record("start", ["positions_us": initial.map { $0.observedPositionUs ?? 0 },
                             "reports": initial.map { $0.presentedReports }])

        for tick in stride(from: samplePeriod, through: seconds, by: samplePeriod) {
            let delay = start + Double(tick) - ProcessInfo.processInfo.systemUptime
            if delay > 0 { try await Task.sleep(for: .seconds(delay)) }
            let switched = tick.isMultiple(of: full ? 8 : 2)
            if switched {
                let next = 1 - owner
                try require(host.workspaceSnapshot?.activeAudioPaneId == panes[owner], "Unexpected previous owner")
                host.clearAudioEventLog()
                await host.dispatchWorkspace(.focusPane(tabId: tab, paneId: panes[next]))
                await host.dispatchWorkspace(.activateAudioPane(tabId: tab, paneId: panes[next]))
                try await waitFor("Audio transfer timed out at \(tick)s") {
                    host.audioEventLog.count >= 2 && backends[owner].acknowledgedAudio?.muted == true
                        && backends[next].acknowledgedAudio?.muted == false
                }
                let expected: [AudioDirectiveEvent] = [
                    .muteAudioPane(paneId: panes[owner]),
                    .applyAudioState(paneId: panes[next], volume: volume, effectiveMuted: false)
                ]
                try require(host.audioEventLog == expected && host.workspaceSnapshot?.focusedPaneId == panes[next],
                            "Incorrect focus or mute/apply order at \(tick)s")
                owner = next
            }
            let a = try XCTUnwrap(backends[0].acknowledgedAudio)
            let b = try XCTUnwrap(backends[1].acknowledgedAudio)
            let states = sessions.map { $0.snapshot() }
            let resident = try rss()
            let elapsed = ProcessInfo.processInfo.systemUptime - start
            let validAudio = host.workspaceSnapshot?.activeAudioPaneId == panes[owner]
                && a.muted == (owner != 0) && b.muted == (owner != 1)
                && stages[0].effectiveMuted == a.muted && stages[1].effectiveMuted == b.muted
                && abs((owner == 0 ? a.volume : b.volume) - Double(volume)) <= 0.02
            if switched && validAudio { switches += 1 }
            try record("sample", [
                "seconds": elapsed, "rss": resident, "positions_us": states.map { $0.observedPositionUs ?? 0 },
                "reports": states.map { $0.presentedReports }, "phases": states.map { String(describing: $0.phase) },
                "tracks": states.map { $0.observedAudioTrack ?? "" }, "muted": [a.muted, b.muted],
                "volume": [a.volume, b.volume], "owner": host.workspaceSnapshot?.activeAudioPaneId ?? "",
                "ordered_transfer": switched, "switches": switches, "cycles": cycles,
                "resources": states.map { $0.budget.resources }, "in_flight": states.map { $0.budget.inFlight }
            ])
            try require(validAudio, "Native mute or volume disagrees with Rust at \(tick)s")
            try require(elapsed < Double(tick + samplePeriod), "Missed sampling interval at \(tick)s")
            for i in stages.indices {
                let state = states[i]
                let stage = stages[i]
                let position = state.observedPositionUs ?? 0
                try require(stage.videoBackend === backends[i] && stage.mediaSession === sessions[i]
                            && state.source.identity == initial[i].source.identity,
                            "Lost or replaced \(panes[i]) backend or reader at \(tick)s")
                try require(stage.videoSurfaceView.videoLayer === backends[i].layer
                            && stage.backendOpenCount == 1 && stage.videoSurfaceView.window != nil
                            && !stage.videoSurfaceView.isHidden && stage.view.superview?.isHidden == false
                            && !stage.videoSurfaceView.bounds.isEmpty,
                            "Lost or replaced \(panes[i]) surface at \(tick)s")
                try require(state.phase == .playing && state.error == nil
                            && state.observedAudioTrack == initial[i].observedAudioTrack
                            && position > (previous[i].observedPositionUs ?? 0)
                            && state.presentedReports > previous[i].presentedReports,
                            "No continuous playback in \(panes[i]) at \(tick)s")
            }
            previous = states
            if elapsed >= 300 && elapsed < 600 { baseline.append(resident) }
            if elapsed >= 1500 && elapsed < 1800 { tail.append(resident) }
            if tick < seconds && tick.isMultiple(of: full ? 60 : 4) {
                let checkReceipt = cycles == 0
                try await cycleTabAndWindow(host, scene, tick, checkReceipt: checkReceipt)
                cycles += 1
                if checkReceipt { receiptChecks += 1 }
            }
        }

        let elapsed = ProcessInfo.processInfo.systemUptime - start
        let advances = previous.indices.map { i in
            (previous[i].observedPositionUs ?? 0) - (initial[i].observedPositionUs ?? 0)
        }
        try record("end", ["seconds": elapsed, "advances_us": advances, "switches": switches,
                           "cycles": cycles, "window_cycles": cycles, "receipt_checks": receiptChecks])
        try require(elapsed >= Double(seconds) && switches >= (full ? 200 : 6)
                    && cycles == (full ? 29 : 2) && receiptChecks == 1,
                    "Insufficient playback, switches, lifecycle cycles or receipt checks")
        if full {
            try require(baseline.count == 150 && tail.count == 150, "Incomplete RSS windows")
            let first = median(baseline)
            let last = median(tail)
            let growth = (last / first - 1) * 100
            try record("rss_windows", ["baseline_n": baseline.count, "tail_n": tail.count,
                                      "baseline_bytes": first, "tail_bytes": last, "growth_pct": growth])
            XCTAssertLessThanOrEqual(last, first * 1.10)
        }
    }

    private func cycleTabAndWindow(_ host: UiHostController, _ scene: UIWindowScene, _ tick: Int,
                                   checkReceipt: Bool) async throws {
        weak var window: UIWindow?
        weak var sidebar: SidebarViewController?
        do {
            let auxiliary = UIWindow(windowScene: scene)
            let controller = SidebarViewController(host: host)
            window = auxiliary
            sidebar = controller
            auxiliary.rootViewController = controller
            auxiliary.frame = CGRect(x: 0, y: 0, width: 300, height: 540)
            auxiliary.isHidden = false
            defer {
                auxiliary.isHidden = true
                auxiliary.rootViewController = nil
                auxiliary.windowScene = nil
            }
            controller.view.layoutIfNeeded()
            try require(!auxiliary.isHidden && scene.windows.contains { $0 === auxiliary }
                        && controller.view.window === auxiliary && !controller.view.bounds.isEmpty,
                        "Auxiliary window did not attach at \(tick)s")
            try record("window_open", ["tick": tick])
            try await cycleTab(host, tick, checkReceipt: checkReceipt)
        }
        try await waitFor("Auxiliary window or sidebar retained at \(tick)s") { window == nil && sidebar == nil }
        try record("window_released", ["tick": tick])
    }

    private func cycleTab(_ host: UiHostController, _ tick: Int, checkReceipt: Bool) async throws {
        // Catalyst uses one scene. Exercise a second UIKit window and an unselected
        // Rust tab without pausing playback by navigating away from the split.
        let id = "aux-\(tick)"
        let opened = await host.dispatchWorkspace(.addViewTab(
            tabId: id, viewId: "recent_imports", title: "Recent", layout: .list, select: false
        ))
        try require(opened?.tabs[id] != nil && opened?.activeTabId == tab, "Missing auxiliary or playback tab")
        let sessionID = try XCTUnwrap(opened?.tabs[id]?.root.collectPanes().first?.viewState?.sessionId)
        // Unselected tabs defer opening until selected; open the auxiliary session explicitly
        // so this soak still exercises live auxiliary view open + close drain without leaving playback.
        _ = try await host.ensureViewSession(sessionId: sessionID, viewId: "recent_imports")
        try await waitFor("Auxiliary view did not open") { host.viewSnapshot(for: sessionID) != nil }
        if checkReceipt { try await checkLostReceipt() }
        let closed = await host.dispatchWorkspace(.closeTab(tabId: id))
        try require(closed?.tabs[id] == nil && closed?.activeTabId == tab, "Auxiliary tab did not close")
        try await waitFor("Auxiliary view did not drain") { host.viewSnapshot(for: sessionID) == nil }
    }

    // The import daemon is read-only. Run the write in a separate disposable Rust
    // library while the two players, auxiliary window and background tab are live.
    private func checkLostReceipt() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent("receipt-\(UUID().uuidString)")
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "default")
        var failure: Error?
        do {
            let app = try TroveUiApp.fromLibrary(library: library, nodeId: "apple-receipt", commandStorePath: nil)
            do {
                try await replaySaveAs(app)
            } catch {
                failure = error
            }
            let report = try await app.close()
            try require(report.clean && report.errors.isEmpty, "Receipt app did not drain")
        } catch {
            failure = error
        }
        let report = try await library.close()
        try require(report.firstError == nil && report.cleanupErrors.isEmpty, "Receipt library did not drain")
        try FileManager.default.removeItem(at: root)
        if let failure { throw failure }
    }

    private func replaySaveAs(_ app: TroveUiApp) async throws {
        let name = "E04-\(UUIDv7.generate())"
        func copies() async throws -> [ViewRecord] {
            let json = try await app.listViewsJson()
            return try UiJson.decode(ViewListEnvelope.self, from: json).persisted.filter { $0.spec.name == name }
        }
        func confirmCheckpoint(_ editor: TroveUiViewEditor) throws {
            let checkpoint = try XCTUnwrap(editor.saveAsCheckpoint(), "Save-As waits for durable checkpoint")
            try require(checkpoint.libraryIdentity == app.saveAsLibraryIdentity(), "Mismatched Save-As library identity")
            let ledger = try app.exportPendingSaveAsLedgerJson()
            let confirmed = try editor.confirmSaveAsCheckpoint(token: checkpoint.token, committedLedgerJson: ledger)
            try require(confirmed, "Failed to confirm prepared Save-As checkpoint")
        }
        let editor = try await app.openViewEditor(existingViewId: nil, canPublishMounts: false)
        let accepted = try await editor.dispatchJson(intentJson: UiJson.encode(ViewEditorIntent.saveAs(newName: name)))
        try confirmCheckpoint(editor)
        let pending = try XCTUnwrap(UiJson.decode(ViewEditorSnapshot.self, from: accepted.json).pendingSaveAs)
        try require(!pending.commandId.isEmpty && pending.newName == name, "Missing accepted Save-As identity")
        // Keep only the submitted identity. Never consume the first SavedAs fact.
        // Independently observe persistence before retrying, so a failed first write cannot pass.
        try await waitFor("Save-As was not committed before retry") { !(try await copies()).isEmpty }
        let first = try await copies()
        try require(first.count == 1 && !first[0].itemId.isEmpty, "Expected one committed view before retry")
        let closed = try await editor.close()
        try require(closed.clean, "First editor did not drain")
        try record("receipt_discarded", ["command_id": pending.commandId, "view_id": first[0].itemId])

        // The Swift intent normally lets Rust assign an ID. The Rust wire intent
        // also accepts the original command_id for idempotent replay after reopen.
        let reopened = try await app.openViewEditor(existingViewId: nil, canPublishMounts: false)
        let facts = reopened.facts()
        let replay = try UiJson.encode(["kind": "save_as", "new_name": name, "command_id": pending.commandId])
        let retry = try await reopened.dispatchJson(intentJson: replay)
        try confirmCheckpoint(reopened)
        let snapshot = try UiJson.decode(ViewEditorSnapshot.self, from: retry.json)
        try require(snapshot.pendingSaveAs?.commandId == pending.commandId
                    && snapshot.pendingSaveAs?.spec == pending.spec, "Retry changed the accepted command")
        try await waitFor("Save-As replay did not settle") {
            let state = try UiJson.decode(ViewEditorSnapshot.self, from: reopened.snapshot().json)
            if case let .error(error) = state.phase { throw error }
            return state.phase == .saved && state.pendingSaveAs == nil
        }
        let drained = try await reopened.close()
        try require(drained.clean, "Reopened editor did not drain")
        // The Rust fact stream drains buffered events on close.
        var replies = 0
        for try await fact in facts {
            let event = try UiJson.decode(ViewEditorFactEvent.self, from: fact.json)
            if case let .savedAsNewView(commandId, itemId, record, _) = event {
                try require(commandId == pending.commandId && itemId == first[0].itemId && record.itemId == itemId,
                            "Retry returned a different view")
                replies += 1
            }
        }
        try require(replies == 1, "Expected exactly one Save-As result on replay")
        let final = try await copies()
        try require(final == first, "Replay changed or duplicated the saved view")
        try record("receipt_reconciled", ["command_id": pending.commandId, "view_id": final[0].itemId,
                                          "copies": final.count, "retry_results": replies])
    }

    private func median(_ samples: [UInt64]) -> Double {
        let sorted = samples.sorted()
        let mid = sorted.count / 2
        return (Double(sorted[mid - 1]) + Double(sorted[mid])) / 2
    }

    private func rss() throws -> UInt64 {
        var info = mach_task_basic_info()
        let capacity = MemoryLayout.size(ofValue: info) / MemoryLayout<integer_t>.size
        var count = mach_msg_type_number_t(capacity)
        let status = withUnsafeMutablePointer(to: &info) { pointer in
            pointer.withMemoryRebound(to: integer_t.self, capacity: capacity) {
                task_info(mach_task_self_, task_flavor_t(MACH_TASK_BASIC_INFO), $0, &count)
            }
        }
        try require(status == KERN_SUCCESS && info.resident_size > 0, "Missing process RSS")
        return UInt64(info.resident_size)
    }
}
#endif
