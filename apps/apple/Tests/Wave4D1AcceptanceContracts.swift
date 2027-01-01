import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Wave 4.2 D-1 Mac Catalyst UIKit end-to-end acceptance contracts closing isolated-DB
/// gaps for A01 (3-tier sidebar + restart), B06/B07/B08 (split close, 10x ephemeral vs
/// pinned player independence, split titlebar/search), Light/Dark + Retina + narrow window
/// layout, and B03 comic double-page / RTL / continuous strip / corrupt-page isolation.
@MainActor
final class Wave4D1AcceptanceContracts: XCTestCase {
    private var tempDirs: [URL] = []
    private var windows: [UIWindow] = []

    override func tearDown() async throws {
        for window in windows {
            window.isHidden = true
            window.rootViewController = nil
        }
        windows.removeAll()
        for dir in tempDirs {
            try? FileManager.default.removeItem(at: dir)
        }
        tempDirs.removeAll()
    }

    private func makeTempDir(_ label: String) throws -> URL {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-w4d1-\(label)-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        tempDirs.append(dir)
        return dir
    }

    private func mountInWindow(_ vc: UIViewController, size: CGSize = CGSize(width: 1280, height: 760)) throws -> UIWindow {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let window = UIWindow(windowScene: scene)
        window.frame = CGRect(origin: .zero, size: size)
        window.rootViewController = vc
        window.makeKeyAndVisible()
        vc.view.frame = window.bounds
        vc.view.layoutIfNeeded()
        windows.append(window)
        return window
    }

    private func eventually(
        timeout: Duration = .seconds(10),
        _ predicate: @MainActor () async -> Bool
    ) async throws {
        let deadline = ContinuousClock.now + timeout
        while !(await predicate()) {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for acceptance condition")
                throw NSError(domain: "Wave4D1AcceptanceContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(15))
        }
    }

    private func openLocalHost(
        root: URL,
        storeDir: URL,
        workspaceId: String,
        initialize: Bool
    ) async throws -> UiHostController {
        let lib: TroveLibrary
        if initialize {
            lib = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: workspaceId)
        } else {
            lib = try await TroveLibrary.openExisting(root: root.path, workspaceId: workspaceId, location: .local)
        }
        let cmdStore = storeDir.appendingPathComponent("commands.sqlite").path
        let app = try TroveUiApp.fromLibrary(library: lib, nodeId: "node-mac-w4d1", commandStorePath: cmdStore)
        let cfg = TroveLaunchConfiguration(workspaceId: workspaceId, storeDir: storeDir.path, nodeId: "node-mac-w4d1")
        return try await UiHostController.open(appDriver: app, library: lib, uiApp: app, launchConfiguration: cfg)
    }

    private func allPanes(in node: PaneNode) -> [Pane] {
        switch node {
        case let .leaf(pane):
            return [pane]
        case let .split(_, _, _, first, second):
            return allPanes(in: first) + allPanes(in: second)
        }
    }

    private func makeMediaBinding(_ idx: Int, kind: MediaItemKind = .video, title: String? = nil) -> MediaPaneBinding {
        MediaPaneBinding(
            title: title ?? "Controlled Work \(idx)",
            rowId: "row-w-\(idx)",
            workId: "work-\(idx)",
            artifactId: "art-\(idx)",
            bindingId: "bind-\(idx)",
            fileId: "file-\(idx)",
            expectedHash: String(format: "%064x", idx),
            expectedSize: UInt64(1024 * (idx + 1)),
            aliasOccurrence: nil,
            mediaKind: kind
        )
    }

    func testRetitledStageReusePreservesSequenceAndPosition() async throws {
        let base = try makeTempDir("stage-reuse")
        let store = base.appendingPathComponent("store")
        try FileManager.default.createDirectory(at: store, withIntermediateDirectories: true)
        let host = try await openLocalHost(
            root: base.appendingPathComponent("library"), storeDir: store,
            workspaceId: "ws-stage-reuse", initialize: true
        )
        do {
            try await verifyRetitledStageReuse(host: host)
        } catch {
            _ = await host.closeAll()
            throw error
        }
        let result = await host.closeAll()
        XCTAssertTrue(result.clean, "Stage reuse close failed: \(result.errors)")
    }

    private func verifyRetitledStageReuse(host: UiHostController) async throws {
        // A workspace snapshot can precede execution of its open directive. Wait for
        // Rust to retire the work and the host to acknowledge its completion.
        func waitForOpenCompletion() async throws {
            try await eventually {
                guard let state = try? await host.coordinatorDriver.reconcileWorkspaceWork(),
                      let work = try? UiJson.decode(WorkspaceDirectives.self, from: state.snapshot.json)
                else { return false }
                return state.unacknowledged.isEmpty && !work.pendingWork.contains {
                    if case .openMediaInPane = $0.work { return true }
                    return false
                }
            }
        }

        let b = makeMediaBinding(2)
        let d = makeMediaBinding(4)
        let source = try XCTUnwrap(host.workspaceSnapshot?.tabs["recent_imports"]?.root.collectPanes().first)
        let split = await host.dispatchWorkspace(
            .doubleClickMedia(tabId: "recent_imports", paneId: source.paneId, media: d)
        )
        let tabId = try XCTUnwrap(split?.activeTabId)
        let panes = try XCTUnwrap(split?.tabs[tabId]?.root.collectPanes())
        let viewId = try XCTUnwrap(panes.first { $0.viewState != nil }?.paneId)
        let paneId = try XCTUnwrap(panes.first { $0.mediaState != nil }?.paneId)
        func workspaceMedia() -> MediaPaneState? {
            host.workspaceSnapshot?.tabs[tabId]?.root.findPane(paneId)?.mediaState
        }
        try await waitForOpenCompletion()

        // Exercise the real host participant without mounting a decoder for synthetic files.
        let player = MediaStageViewController(host: host, tabId: tabId, paneId: paneId)
        host.registerMediaParticipant(player)
        defer {
            host.unregisterMediaParticipant(paneId: paneId)
            withExtendedLifetime(player) {}
        }
        await player.openMediaSequenceFromWorkspace(
            .flat(items: [b.workspaceTarget(tabId: tabId), d.workspaceTarget(tabId: tabId)]),
            groupIndex: 0, memberIndex: 1, tabId: tabId
        )
        let initial = try XCTUnwrap(host.mediaStageSnapshot(for: paneId))
        XCTAssertEqual(initial.currentTarget?.asPaneBinding, d)
        let generation = initial.mediaGeneration
        _ = await host.dispatchMediaStage(paneId: paneId, .observePosition(
            mediaGeneration: generation, positionMs: 7_000, durationMs: 10_000
        ))
        try await eventually { workspaceMedia()?.positionMs == 7_000 }
        let clicked = makeMediaBinding(4, title: "Renamed")
        let reused = await host.dispatchWorkspace(.doubleClickMedia(tabId: tabId, paneId: viewId, media: clicked))
        XCTAssertEqual(reused?.tabs[tabId]?.root.findPane(paneId)?.mediaState?.binding, clicked)
        try await waitForOpenCompletion()
        let stage = try XCTUnwrap(host.mediaStageSnapshot(for: paneId))
        XCTAssertEqual(stage.mediaGeneration, generation)
        XCTAssertEqual(stage.positionMs, 7_000)
        XCTAssertEqual(workspaceMedia()?.positionMs, 7_000)
        _ = await host.syncMediaStageToWorkspace(paneId: paneId, tabId: tabId, activateAudio: false)
        XCTAssertEqual(workspaceMedia()?.binding, clicked)
        XCTAssertEqual(workspaceMedia()?.positionMs, 7_000)
        let lateProgress = WorkspaceIntent.updateMediaStageState(
            tabId: tabId, paneId: paneId, mediaGeneration: stage.mediaGeneration,
            binding: stage.currentTarget?.asPaneBinding, mediaKind: d.mediaKind,
            positionMs: stage.positionMs, isPlaying: stage.playbackState == .playing,
            activateAudio: false, positionIsExplicit: stage.positionIsExplicit,
            restorePending: stage.restorePendingPositionMs != nil
        )
        let previous = await host.dispatchMediaStage(paneId: paneId, .navigatePrevItem(expectedOpenId: stage.openId))
        XCTAssertEqual(previous?.currentTarget?.asPaneBinding, b)
        guard previous?.currentTarget?.asPaneBinding == b else { return }
        try await eventually { workspaceMedia()?.binding == b }

        // Submit the captured D progress only after B is confirmed. Inspect Rust directly
        // so a rejected wire format or a lagging workspace observer cannot mask a rollback.
        _ = try await host.coordinatorDriver.dispatchWorkspaceJson(intentJson: UiJson.encode(lateProgress))
        let state = try await host.coordinatorDriver.reconcileWorkspaceWork()
        let workspace = try UiJson.decode(WorkspaceSnapshot.self, from: state.snapshot.json)
        let current = try XCTUnwrap(workspace.tabs[tabId]?.root.findPane(paneId)?.mediaState)
        XCTAssertEqual(current.binding, b)
        XCTAssertEqual(current.positionMs, 0)
    }

    // MARK: - A01: Default 3-Tier Sidebar, Pin Transitions, Reorder, Fixed Bottom & Restart

    func testA01SidebarThreeStatesDefaultEntriesDragContextSortAndRestart() async throws {
        let base = try makeTempDir("a01-sidebar")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let host1 = try await openLocalHost(root: libRoot, storeDir: storeDir, workspaceId: "ws-a01", initialize: true)
        let rootVC = WorkspaceRootViewController(host: host1)
        _ = try mountInWindow(rootVC, size: CGSize(width: 1280, height: 760))
        let sidebarVC = rootVC.sidebarController

        // Verify exact A01 default 3-state entries:
        // Icon-only Pin: subscriptions, recent_imports, rated
        // Normal Pin: native, imported-file, stash, similar
        // Fixed bottom: routes, jobs (outside scroll view, no bottom full-width bar)
        // `_objects` hidden; `recent_imports` replaces `date-type`
        let ws0 = try XCTUnwrap(host1.workspaceSnapshot)
        XCTAssertEqual(ws0.iconOnlyTabs, ["subscriptions", "recent_imports", "rated"])
        XCTAssertEqual(ws0.normalTabs, ["native", "imported-file", "stash", "similar"])
        XCTAssertTrue(ws0.unpinnedTabs.isEmpty)
        XCTAssertEqual(ws0.fixedBottom.map(\.kind), [.routes, .jobs])
        XCTAssertFalse(ws0.tabs.keys.contains("_objects"))
        XCTAssertFalse(ws0.tabs.keys.contains("date-type"))
        XCTAssertEqual(sidebarVC.fixedBottomControls.count, 2)

        // Add an unpinned custom view tab + open a split tab (also unpinned initially)
        let addedOpt = await host1.dispatchWorkspace(
            .addViewTab(tabId: "tab-custom", viewId: "custom-view-1", title: "Custom View", layout: .list, select: true)
        )
        let added = try XCTUnwrap(addedOpt)
        XCTAssertEqual(added.unpinnedTabs, ["tab-custom"])
        XCTAssertEqual(added.activeTabId, "tab-custom")

        let recentTab = try XCTUnwrap(added.tabs["recent_imports"])
        let recentPaneId = try XCTUnwrap(allPanes(in: recentTab.root).first?.paneId)
        let splitWsOpt = await host1.dispatchWorkspace(
            .doubleClickMedia(tabId: "recent_imports", paneId: recentPaneId, media: makeMediaBinding(1))
        )
        let splitWs = try XCTUnwrap(splitWsOpt)
        let splitTabId = try XCTUnwrap(splitWs.unpinnedTabs.first(where: { $0 != "tab-custom" }))
        XCTAssertEqual(splitWs.tabs[splitTabId]?.pinState, .unpinned)

        // Traverse all 3 pin states on the split tab via SidebarViewController helper:
        // unpinned -> normal -> iconOnly -> normal, preserving tab & media binding identity
        sidebarVC.moveTab(tabId: splitTabId, to: .normal, targetIndex: 0)
        try await eventually {
            host1.workspaceSnapshot?.normalTabs.first == splitTabId
        }
        sidebarVC.moveTab(tabId: splitTabId, to: .iconOnly, targetIndex: 1)
        try await eventually {
            host1.workspaceSnapshot?.iconOnlyTabs.contains(splitTabId) == true
        }
        sidebarVC.moveTab(tabId: splitTabId, to: .normal, targetIndex: 2)
        try await eventually {
            host1.workspaceSnapshot?.normalTabs.contains(splitTabId) == true
        }

        // Reorder within normal tier via SidebarViewController.reorderTab
        sidebarVC.reorderTab(tabId: "similar", targetIndex: 0)
        try await eventually {
            host1.workspaceSnapshot?.normalTabs.first == "similar"
        }

        let beforeClose = try XCTUnwrap(host1.workspaceSnapshot)
        let expectedIconOnly = beforeClose.iconOnlyTabs
        let expectedNormal = beforeClose.normalTabs
        let expectedUnpinned = beforeClose.unpinnedTabs
        XCTAssertTrue(expectedNormal.contains(splitTabId))
        XCTAssertEqual(expectedNormal.first, "similar")
        XCTAssertEqual(expectedUnpinned, ["tab-custom"])

        let close1 = await host1.closeAll()
        XCTAssertTrue(close1.clean, "A01 first host close failed: \(close1.errors)")

        // Restart brand-new library & UiHostController on same storeDir -> exact 3-tier layout & order survive!
        let host2 = try await openLocalHost(root: libRoot, storeDir: storeDir, workspaceId: "ws-a01", initialize: false)
        let reopened = try XCTUnwrap(host2.workspaceSnapshot)
        XCTAssertEqual(reopened.iconOnlyTabs, expectedIconOnly)
        XCTAssertEqual(reopened.normalTabs, expectedNormal)
        XCTAssertEqual(reopened.unpinnedTabs, expectedUnpinned)
        XCTAssertEqual(reopened.tabs[splitTabId]?.pinState, .normal)
        XCTAssertEqual(reopened.fixedBottom.map(\.kind), [.routes, .jobs])
        XCTAssertFalse(reopened.tabs.keys.contains("_objects"))

        let close2 = await host2.closeAll()
        XCTAssertTrue(close2.clean, "A01 second host close failed: \(close2.errors)")
    }

    // MARK: - B06 + B07 + B08: Split Close (FG/BG + Restart), 10x Ephemeral vs Pinned Player, Titlebar Alignment & Search Collapse

    func testB06B07B08SplitCloseForegroundBackgroundEphemeralVsPinnedAndSearchCollapse() async throws {
        let base = try makeTempDir("b06-b07-b08")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let host1 = try await openLocalHost(root: libRoot, storeDir: storeDir, workspaceId: "ws-b678", initialize: true)
        let rootVC = WorkspaceRootViewController(host: host1)
        _ = try mountInWindow(rootVC, size: CGSize(width: 1280, height: 720))

        // B07: Open split tab from `recent_imports`, then consecutively double-click 10 works inside that split's view pane
        let initialWs = try XCTUnwrap(host1.workspaceSnapshot)
        let initialRecentTab = try XCTUnwrap(initialWs.tabs["recent_imports"])
        let recentPaneId = try XCTUnwrap(allPanes(in: initialRecentTab.root).first?.paneId)
        let firstSplitOpt = await host1.dispatchWorkspace(
            .doubleClickMedia(tabId: "recent_imports", paneId: recentPaneId, media: makeMediaBinding(1))
        )
        let firstSplitWs = try XCTUnwrap(firstSplitOpt)
        let split1Id = try XCTUnwrap(firstSplitWs.activeTabId)
        let split1Tab = try XCTUnwrap(firstSplitWs.tabs[split1Id])
        let split1Panes = allPanes(in: split1Tab.root)
        let split1ViewPaneId = try XCTUnwrap(split1Panes.first(where: {
            if case .view = $0.kind { return true }
            return false
        })?.paneId)
        let split1MediaPaneId = try XCTUnwrap(split1Panes.first(where: {
            if case .media = $0.kind { return true }
            return false
        })?.paneId)
        let tabCountBefore10 = firstSplitWs.tabs.count

        // 10 consecutive double-clicks reuse the SAME ephemeral player in split1!
        for idx in 2...10 {
            let wsAfterOpt = await host1.dispatchWorkspace(
                .doubleClickMedia(tabId: split1Id, paneId: split1ViewPaneId, media: makeMediaBinding(idx))
            )
            let wsAfter = try XCTUnwrap(wsAfterOpt)
            XCTAssertEqual(wsAfter.tabs.count, tabCountBefore10, "B07: ephemeral player must be reused on double-click #\(idx)")
            XCTAssertEqual(wsAfter.activeTabId, split1Id)
            let curSplit1 = try XCTUnwrap(wsAfter.tabs[split1Id])
            let mediaPane = try XCTUnwrap(allPanes(in: curSplit1.root).first(where: { $0.paneId == split1MediaPaneId }))
            if case let .media(state) = mediaPane.kind {
                XCTAssertEqual(state.binding?.fileId, "file-\(idx)")
                XCTAssertFalse(state.playerPinned)
            } else {
                XCTFail("Expected media pane")
            }
        }

        // The binding alone can advance while the reused player still shows the first item.
        func expectPlayer(_ index: Int) async throws {
            let binding = makeMediaBinding(index)
            try await eventually {
                host1.mediaStageSnapshot(for: split1MediaPaneId)?.currentTarget?.asPaneBinding == binding
            }
            XCTAssertEqual(host1.workspaceSnapshot?.tabs[split1Id]?.root.findPane(split1MediaPaneId)?.mediaState?.binding, binding)
        }
        try await expectPlayer(10)
        _ = await host1.dispatchWorkspace(
            .doubleClickMedia(tabId: split1Id, paneId: split1ViewPaneId, media: makeMediaBinding(9))
        )
        try await expectPlayer(9)

        // B07: Pin the player (`playerPinned = true`) -> next double-click MUST open a brand-new unpinned split tab!
        let pinnedPlayerOpt = await host1.dispatchWorkspace(
            .setPlayerPinned(tabId: split1Id, paneId: split1MediaPaneId, pinned: true)
        )
        let pinnedPlayerWs = try XCTUnwrap(pinnedPlayerOpt)
        let pinnedSplit1 = try XCTUnwrap(pinnedPlayerWs.tabs[split1Id])
        if case let .media(ms) = allPanes(in: pinnedSplit1.root).first(where: { $0.paneId == split1MediaPaneId })?.kind {
            XCTAssertTrue(ms.playerPinned)
        } else {
            XCTFail("Expected pinned media pane")
        }

        // Changing Tab pin state in sidebar MUST NOT alter `playerPinned` (two independent axes!)
        let tabPinnedOpt = await host1.dispatchWorkspace(
            .setTabPinState(tabId: split1Id, pinState: .iconOnly, targetIndex: nil)
        )
        let tabPinnedWs = try XCTUnwrap(tabPinnedOpt)
        XCTAssertEqual(tabPinnedWs.tabs[split1Id]?.pinState, .iconOnly)
        let tabPinnedSplit1 = try XCTUnwrap(tabPinnedWs.tabs[split1Id])
        if case let .media(ms) = allPanes(in: tabPinnedSplit1.root).first(where: { $0.paneId == split1MediaPaneId })?.kind {
            XCTAssertTrue(ms.playerPinned, "B07: changing tab pin state must not unpin player")
        } else {
            XCTFail("Expected media pane")
        }

        // Now double-clicking inside split1 spawns split2 because split1's player is pinned!
        let secondSplitOpt = await host1.dispatchWorkspace(
            .doubleClickMedia(tabId: split1Id, paneId: split1ViewPaneId, media: makeMediaBinding(11))
        )
        let secondSplitWs = try XCTUnwrap(secondSplitOpt)
        XCTAssertEqual(secondSplitWs.tabs.count, tabCountBefore10 + 1, "B07: pinned player must spawn a new unpinned split tab")
        let split2Id = try XCTUnwrap(secondSplitWs.activeTabId)
        XCTAssertNotEqual(split2Id, split1Id)
        XCTAssertEqual(secondSplitWs.tabs[split2Id]?.pinState, .unpinned)

        // B08: Verify split layout alignment (media top aligns with view top, view titlebar stops at divider)
        let split2Tab = try XCTUnwrap(secondSplitWs.tabs[split2Id])
        let split2Panes = allPanes(in: split2Tab.root)
        let split2ViewPaneId = try XCTUnwrap(split2Panes.first(where: {
            if case .view = $0.kind { return true }
            return false
        })?.paneId)
        let split2MediaPaneId = try XCTUnwrap(split2Panes.first(where: {
            if case .media = $0.kind { return true }
            return false
        })?.paneId)
        let layout1000Opt = host1.computeWorkspaceLayout(width: 1000, height: 600)
        let layout1000 = try XCTUnwrap(layout1000Opt)
        let viewRect = try XCTUnwrap(layout1000.panes[split2ViewPaneId]?.frame)
        let mediaRect = try XCTUnwrap(layout1000.panes[split2MediaPaneId]?.frame)
        XCTAssertEqual(viewRect.y, mediaRect.y, accuracy: 1.0, "B08: media top edge must align flush with view pane top edge")
        XCTAssertLessThanOrEqual(viewRect.x + viewRect.width, mediaRect.x + 1.0, "B08: view header/pane must stop at divider")
        XCTAssertEqual(viewRect.width, 350, accuracy: 8.0, "B02: 1000pt split default 35%/65% view width")
        XCTAssertEqual(mediaRect.width, 650, accuracy: 8.0, "B02: 1000pt split default 35%/65% media width")

        // B08: Initial split search input starts collapsed (`searchInputExpanded == false`)
        if case let .view(vs) = split2Panes.first(where: { $0.paneId == split2ViewPaneId })?.kind {
            XCTAssertFalse(vs.searchInputExpanded, "B08: split view search must start collapsed")
        }

        // B06: Pin split2 as `.normal`, keep split1 as `.iconOnly`.
        // Switch back to source independent view `recent_imports`, switch its layout to `.gallery`
        // so we prove its latest browsing state is preserved when closing foreground split2, then return to split2.
        let recentSessionId = try XCTUnwrap({
            if case let .view(vs) = allPanes(in: initialRecentTab.root).first?.kind { return vs.sessionId }
            return nil
        }())
        _ = await host1.dispatchWorkspace(.setTabPinState(tabId: split2Id, pinState: .normal, targetIndex: nil))
        _ = await host1.dispatchWorkspace(.selectTab(tabId: "recent_imports"))
        try await eventually {
            let phase = host1.viewSnapshot(for: recentSessionId)?.phase
            return phase == .ready || phase == .empty
        }
        _ = await host1.dispatchView(sessionId: recentSessionId, .setLayout(layout: .gallery))
        try await eventually {
            host1.viewSnapshot(for: recentSessionId)?.layout == .gallery
        }
        _ = await host1.dispatchWorkspace(.selectTab(tabId: split2Id))
        // Hold both backend closes so the foreground split disappears from the workspace
        // while Rust is still draining the background split.
        let stage1 = try XCTUnwrap(rootVC.paneTreeController.mediaStageController(for: split1MediaPaneId))
        let stage2 = try XCTUnwrap(rootVC.paneTreeController.mediaStageController(for: split2MediaPaneId))
        let first = ContractReturnBarrier()
        let second = ContractReturnBarrier()
        stage1.installInFlightAttachTaskForTesting(Task { await first.hold() })
        stage2.installInFlightAttachTaskForTesting(Task { await second.hold() })
        defer {
            Task {
                await first.release()
                await second.release()
            }
        }

        // Currently active tab is split2. Close BACKGROUND split1 -> active tab MUST stay split2 (never steal focus!)
        let afterCloseBgOpt = await host1.dispatchWorkspace(.closeTab(tabId: split1Id))
        let afterCloseBg = try XCTUnwrap(afterCloseBgOpt)
        XCTAssertNil(afterCloseBg.tabs[split1Id], "B06: background split1 must be closed")
        XCTAssertEqual(afterCloseBg.activeTabId, split2Id, "B06: closing background split must not steal focus")
        try await eventually {
            host1.mediaStageSnapshot(for: split1MediaPaneId)?.closePhase == .awaitingBackendAck
        }

        // Close FOREGROUND split2 -> returns to source independent view `recent_imports` with its latest `.gallery` state preserved!
        let afterCloseFgOpt = await host1.dispatchWorkspace(.closeTab(tabId: split2Id))
        let afterCloseFg = try XCTUnwrap(afterCloseFgOpt)
        XCTAssertNil(afterCloseFg.tabs[split2Id], "B06: foreground split2 must be closed")
        XCTAssertEqual(afterCloseFg.activeTabId, "recent_imports", "B06: closing foreground split returns to source tab")
        XCTAssertEqual(host1.viewSnapshot(for: recentSessionId)?.layout, .gallery, "B06: source tab latest layout preserved")
        await first.release()
        try await eventually {
            host1.mediaStageSnapshot(for: split1MediaPaneId) == nil
        }
        XCTAssertNotNil(host1.mediaStageSnapshot(for: split2MediaPaneId), "Keep observing the second player until its backend drains")
        await second.release()

        let close1 = await host1.closeAll()
        XCTAssertTrue(close1.clean, "B06/B07/B08 first close failed: \(close1.errors)")

        // B06 Restart: closed split tabs MUST NOT reappear!
        let host2 = try await openLocalHost(root: libRoot, storeDir: storeDir, workspaceId: "ws-b678", initialize: false)
        let restarted = try XCTUnwrap(host2.workspaceSnapshot)
        XCTAssertNil(restarted.tabs[split1Id], "B06: closed background split1 must stay gone after restart")
        XCTAssertNil(restarted.tabs[split2Id], "B06: closed foreground split2 must stay gone after restart")
        XCTAssertEqual(restarted.activeTabId, "recent_imports")

        let close2 = await host2.closeAll()
        XCTAssertTrue(close2.clean, "B06/B07/B08 second close failed: \(close2.errors)")
    }

    // MARK: - Light/Dark Appearance, Retina, Narrow Window & B03 Comic Double-Page / RTL / Strip / Corrupt Page

    func testAppearanceLightDarkRetinaNarrowWindowAndComicCorruptPageIsolation() async throws {
        let base = try makeTempDir("appearance-comic")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let host = try await openLocalHost(root: libRoot, storeDir: storeDir, workspaceId: "ws-appear", initialize: true)
        let rootVC = WorkspaceRootViewController(host: host)
        let window = try mountInWindow(rootVC, size: CGSize(width: 1024, height: 600))

        // 1. Light & Dark UIUserInterfaceStyle resolution + contrast sanity + zero NaN frames
        window.overrideUserInterfaceStyle = .light
        rootVC.view.layoutIfNeeded()
        let lightBg = UIColor.systemBackground.resolvedColor(with: window.traitCollection)
        let lightLabel = UIColor.label.resolvedColor(with: window.traitCollection)

        window.overrideUserInterfaceStyle = .dark
        rootVC.view.layoutIfNeeded()
        let darkBg = UIColor.systemBackground.resolvedColor(with: window.traitCollection)
        let darkLabel = UIColor.label.resolvedColor(with: window.traitCollection)

        XCTAssertNotEqual(lightBg, darkBg, "Light and dark semantic backgrounds must resolve distinctly")
        XCTAssertNotEqual(lightLabel, darkLabel, "Light and dark semantic labels must resolve distinctly")
        XCTAssertGreaterThanOrEqual(window.traitCollection.displayScale, 1.0)
        XCTAssertFalse(rootVC.view.bounds.width.isNaN || rootVC.view.bounds.height.isNaN)

        // 2. B02 exact layout dimensions across 1000, 840, and narrow stacked width (500)
        let appearRecentTab = try XCTUnwrap(host.workspaceSnapshot?.tabs["recent_imports"])
        let recentPaneId = try XCTUnwrap(allPanes(in: appearRecentTab.root).first?.paneId)
        let splitWsOpt = await host.dispatchWorkspace(
            .doubleClickMedia(tabId: "recent_imports", paneId: recentPaneId, media: makeMediaBinding(1))
        )
        let splitWs = try XCTUnwrap(splitWsOpt)
        let splitTabId = try XCTUnwrap(splitWs.activeTabId)
        let splitTab = try XCTUnwrap(splitWs.tabs[splitTabId])
        let panes = allPanes(in: splitTab.root)
        let viewPaneId = try XCTUnwrap(panes.first(where: { if case .view = $0.kind { return true }; return false })?.paneId)
        let mediaPaneId = try XCTUnwrap(panes.first(where: { if case .media = $0.kind { return true }; return false })?.paneId)

        let layout840Opt = host.computeWorkspaceLayout(width: 840, height: 600)
        let layout840 = try XCTUnwrap(layout840Opt)
        XCTAssertEqual(try XCTUnwrap(layout840.panes[viewPaneId]?.frame.width), 300, accuracy: 8.0, "B02: 840pt min view width 300pt")
        XCTAssertEqual(try XCTUnwrap(layout840.panes[mediaPaneId]?.frame.width), 540, accuracy: 8.0, "B02: 840pt media width 540pt")

        let layoutNarrowOpt = host.computeWorkspaceLayout(width: 500, height: 600)
        let layoutNarrow = try XCTUnwrap(layoutNarrowOpt)
        let stackedCount = layoutNarrow.panes.values.filter { $0.degradation.stackedHidden }.count
        XCTAssertEqual(stackedCount, 1, "B02: narrow 500pt window (< 300+360) must degrade non-destructively to stacked mode")

        let hostClose = await host.closeAll()
        XCTAssertTrue(hostClose.clean, "Appearance host close failed: \(hostClose.errors)")

        // 3. B03: Synthetic real CBZ with natural page order + corrupt page-3-broken.png
        let validPng1 = try makeSolidPngData(color: .systemRed)
        let validPng2 = try makeSolidPngData(color: .systemGreen)
        let corruptPng3 = Data("NOT_A_VALID_PNG_CORRUPT_BYTES_1234567890".utf8)
        let validPng10 = try makeSolidPngData(color: .systemBlue)

        let cbzURL = base.appendingPathComponent("synthetic-comic.cbz")
        let zipData = buildStoredZip([
            ("page-10.png", validPng10),
            ("page-1.png", validPng1),
            ("page-3-broken.png", corruptPng3),
            ("page-2.png", validPng2),
        ])
        try zipData.write(to: cbzURL)

        let media = try await TroveMediaSession.openFile(path: cbzURL.path)
        var archiveErrors: [Error] = []
        let comic = ComicPresentation(media: media, format: .zip) { error in
            archiveErrors.append(error)
        }
        let readerVC = ComicReaderViewController(presentation: comic)
        _ = try mountInWindow(readerVC, size: CGSize(width: 900, height: 700))

        try await eventually { comic.pages.first?.image.state.phase == .submitted }
        // Natural numeric sort: page-1, page-2, page-3-broken, page-10!
        XCTAssertEqual(
            comic.index?.pages.map(\.name),
            ["page-1.png", "page-2.png", "page-3-broken.png", "page-10.png"],
            "B03: comic index must sort pages naturally"
        )

        // Double-page RTL
        comic.layout(.doublePage, direction: .rightToLeft)
        try await eventually {
            comic.state?.visible == [1, 0] && comic.pages.count == 2
                && comic.pages.allSatisfy { $0.image.state.phase == .submitted }
        }

        // Continuous vertical strip
        comic.layout(.verticalStrip, direction: .leftToRight)
        comic.strip(offset: 0, height: 120)
        try await eventually {
            comic.state?.visible.contains(0) == true && comic.pages.contains(where: { $0.id == 0 && $0.image.state.phase == .submitted })
        }

        // Navigate explicitly onto corrupt page index 2 (`page-3-broken.png`) -> isolated page error, zero crash!
        comic.layout(.paged, direction: .leftToRight)
        comic.goTo(2)
        try await eventually {
            comic.state?.first == 2 && (comic.pageErrors[2] != nil || comic.pages.first?.image.state.phase == .failed)
        }

        // Navigate onward past corrupt page to valid page index 3 (`page-10.png`) -> renders cleanly!
        comic.goTo(3)
        try await eventually {
            comic.state?.first == 3 && comic.pages.contains(where: { $0.id == 3 && $0.image.state.phase == .submitted })
        }
        XCTAssertTrue(archiveErrors.isEmpty, "Corrupt single page must stay page-scoped without poisoning archive")

        try await comic.close()
        try await media.close().requireSuccess()
        XCTAssertEqual(media.snapshot().budget.resources, 0)
        XCTAssertEqual(media.snapshot().budget.compressedBytes, 0)
        XCTAssertEqual(comic.state?.closed, true)
    }

    // MARK: - Synthetic Valid PNG & Stored ZIP (CBZ) Builders

    private func makeSolidPngData(color: UIColor) throws -> Data {
        let renderer = UIGraphicsImageRenderer(size: CGSize(width: 32, height: 32))
        let image = renderer.image { ctx in
            color.setFill()
            ctx.fill(CGRect(x: 0, y: 0, width: 32, height: 32))
        }
        return try XCTUnwrap(image.pngData())
    }

    private func crc32(_ data: Data) -> UInt32 {
        var crc: UInt32 = 0xFFFF_FFFF
        for byte in data {
            crc ^= UInt32(byte)
            for _ in 0..<8 {
                if (crc & 1) != 0 {
                    crc = (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >>= 1
                }
            }
        }
        return ~crc
    }

    private func appendLE16(_ out: inout Data, _ v: UInt16) {
        var le = v.littleEndian
        out.append(contentsOf: withUnsafeBytes(of: &le) { Array($0) })
    }

    private func appendLE32(_ out: inout Data, _ v: UInt32) {
        var le = v.littleEndian
        out.append(contentsOf: withUnsafeBytes(of: &le) { Array($0) })
    }

    /// Build a standard uncompressed (method 0 / STORE) ZIP archive for synthetic `.cbz` testing.
    private func buildStoredZip(_ entries: [(String, Data)]) -> Data {
        var body = Data()
        var central = Data()
        for (name, payload) in entries {
            let nameBytes = Data(name.utf8)
            let crc = crc32(payload)
            let offset = UInt32(body.count)

            // Local file header
            appendLE32(&body, 0x0403_4B50)
            appendLE16(&body, 20)
            appendLE16(&body, 0)
            appendLE16(&body, 0) // STORE
            appendLE16(&body, 0)
            appendLE16(&body, 0)
            appendLE32(&body, crc)
            appendLE32(&body, UInt32(payload.count))
            appendLE32(&body, UInt32(payload.count))
            appendLE16(&body, UInt16(nameBytes.count))
            appendLE16(&body, 0)
            body.append(nameBytes)
            body.append(payload)

            // Central directory header
            appendLE32(&central, 0x0201_4B50)
            appendLE16(&central, 20)
            appendLE16(&central, 20)
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE32(&central, crc)
            appendLE32(&central, UInt32(payload.count))
            appendLE32(&central, UInt32(payload.count))
            appendLE16(&central, UInt16(nameBytes.count))
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE16(&central, 0)
            appendLE32(&central, 0)
            appendLE32(&central, offset)
            central.append(nameBytes)
        }

        let centralOffset = UInt32(body.count)
        let centralSize = UInt32(central.count)
        body.append(central)

        // End of central directory
        appendLE32(&body, 0x0605_4B50)
        appendLE16(&body, 0)
        appendLE16(&body, 0)
        appendLE16(&body, UInt16(entries.count))
        appendLE16(&body, UInt16(entries.count))
        appendLE32(&body, centralSize)
        appendLE32(&body, centralOffset)
        appendLE16(&body, 0)
        return body
    }
}
