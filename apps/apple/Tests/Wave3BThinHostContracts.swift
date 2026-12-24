import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Wave 3B Mac Catalyst thin-host regression contracts exercising real Rust FFI handles
/// (`TroveUiApp`, `TroveUiCoordinatorHandle`, `TroveUiCommandJournal`, `TroveUiPortableManagement`,
/// `TroveUiView`, `TroveUiInspector`, `TroveUiMediaStage`, `TroveUiThumbnails`) end-to-end.
@MainActor
final class Wave3BThinHostContracts: XCTestCase {
    private var tempDirs: [URL] = []

    override func tearDown() async throws {
        for dir in tempDirs {
            try? FileManager.default.removeItem(at: dir)
        }
        tempDirs.removeAll()
    }

    private func makeTempDir(_ label: String) throws -> URL {
        let dir = FileManager.default.temporaryDirectory
            .appendingPathComponent("trove-w3b-\(label)-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        tempDirs.append(dir)
        return dir
    }

    private func openLocalApp(root: URL, storeDir: URL, workspaceId: String = "ws-w3b") async throws -> (TroveLibrary, TroveUiApp) {
        let lib = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: workspaceId)
        let cmdStore = storeDir.appendingPathComponent("commands.json").path
        let app = try TroveUiApp.fromLibrary(library: lib, nodeId: "node-mac-w3b", commandStorePath: cmdStore)
        return (lib, app)
    }

    // MARK: - Sink 9b: Rust Column Preferences Persistence Without UserDefaults

    func testRustColumnPreferencesPersistAcrossReopenWithoutUserDefaults() async throws {
        let base = try makeTempDir("col-prefs")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let beforeKeys = Set(UserDefaults.standard.dictionaryRepresentation().keys.filter { $0.contains("listColumnPrefs") })

        let (lib1, app1) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-col-prefs")
        let cfg = TroveLaunchConfiguration(workspaceId: "ws-col-prefs", storeDir: storeDir.path, nodeId: "node-mac-w3b")
        let host1 = try UiHostController(appDriver: app1, library: lib1, uiApp: app1, launchConfiguration: cfg)

        let customCols = [
            ListColumnSpec(fieldKey: "title", label: "Title", width: 280, minWidth: 120, sortable: true, compactPriority: 1),
            ListColumnSpec(fieldKey: "rating", label: "Rating", width: 110, minWidth: 80, sortable: true, compactPriority: 2),
        ]
        let snap = ViewSnapshot(
            sessionId: "sess-col-1",
            viewId: "recent_imports",
            title: "Recent Imports",
            listColumns: ListColumnsLayoutSnapshot(
                isCompact: false,
                showStickyHeader: true,
                availableWidth: 960,
                visibleColumns: customCols
            )
        )
        host1.saveListColumnPreferences(from: snap, forViewId: "recent_imports")

        let loadedSame = try XCTUnwrap(host1.loadListColumnPreferences(forViewId: "recent_imports"))
        XCTAssertEqual(loadedSame.columns.map(\.fieldKey), ["title", "rating"])
        XCTAssertEqual(loadedSame.columns.map(\.width), [280, 110])

        // Sink 9b: ZERO UserDefaults keys written for list column preferences!
        let afterKeys = Set(UserDefaults.standard.dictionaryRepresentation().keys.filter { $0.contains("listColumnPrefs") })
        XCTAssertEqual(afterKeys, beforeKeys, "Column preferences MUST persist in Rust storage port, NEVER UserDefaults")

        let close1 = await host1.closeAll()
        XCTAssertTrue(close1.clean, "First host close failed: \(close1.errors)")

        // Reopen brand-new library & UiHostController against same storeDir -> column prefs survive!
        let lib2 = try await TroveLibrary.openExisting(root: libRoot.path, workspaceId: "ws-col-prefs", location: .local)
        let cmdStore = storeDir.appendingPathComponent("commands.json").path
        let app2 = try TroveUiApp.fromLibrary(library: lib2, nodeId: "node-mac-w3b", commandStorePath: cmdStore)
        let host2 = try UiHostController(appDriver: app2, library: lib2, uiApp: app2, launchConfiguration: cfg)

        let loadedReopen = try XCTUnwrap(host2.loadListColumnPreferences(forViewId: "recent_imports"))
        XCTAssertEqual(loadedReopen.columns.map(\.fieldKey), ["title", "rating"])
        XCTAssertEqual(loadedReopen.columns.map(\.width), [280, 110])

        let close2 = await host2.closeAll()
        XCTAssertTrue(close2.clean, "Second host close failed: \(close2.errors)")
    }

    // MARK: - Sink 10a: Dual-Class Command Journal (Save-As CAS + Ordinary Recovery)

    func testDualClassCommandJournalPersistsOrdinaryAndSaveAsAcrossReopen() async throws {
        let base = try makeTempDir("journal")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        let journalDir = base.appendingPathComponent("journal", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir)
        let journal = try app.openCommandJournal(storageDir: journalDir.path)

        // 1. Class B ordinary command recovery
        let entry = OrdinaryJournalEntry(
            commandId: "cmd-ord-1",
            workspaceId: "ws-w3b",
            category: .workWrite,
            actionKey: "work.rate",
            targetEntityId: "work-1",
            frozen: FrozenActionTarget(
                targetEntityId: "work-1",
                bindingId: nil,
                expectedVersion: [ItemPeerVersion(peerId: "1", counter: 2)],
                params: .object(["stars": .uint(4)]),
                previousRating100: 60,
                activeFilterMayExclude: false
            ),
            idempotentReconcilable: true,
            createdAtMs: 1_700_000_000_000,
            status: .pending,
            replayIntent: nil
        )
        try journal.recordOrdinaryPendingJson(entryJson: try UiJson.encode(entry))
        let unknownJson = try journal.markAllOrdinaryUnknownJson(workspaceId: "ws-w3b")
        let unknownEntries = try UiJson.decode([OrdinaryJournalEntry].self, from: unknownJson)
        XCTAssertEqual(unknownEntries.count, 1)
        XCTAssertEqual(unknownEntries[0].status, .unknownAwaitingReconcile)

        // Reopen journal on same directory -> persisted entry survives!
        let journal2 = try app.openCommandJournal(storageDir: journalDir.path)
        let reloaded = try UiJson.decode([OrdinaryJournalEntry].self, from: try journal2.loadOrdinaryJson(workspaceId: "ws-w3b"))
        XCTAssertEqual(reloaded.count, 1)
        XCTAssertEqual(reloaded[0].commandId, "cmd-ord-1")
        let removed = try journal2.removeOrdinaryCommands(workspaceId: "ws-w3b", commandIds: ["cmd-ord-1"])
        XCTAssertEqual(removed, 1)

        // 2. Class A Save-As CAS checkpoint
        let saveKey = PendingSaveAsKey(workspaceId: "ws-w3b", sourceItemId: "view-src-1")
        let saveSpec = ViewSpec(
            name: "Copy View",
            source: .works,
            query: AppViewQuery(),
            presentation: ViewPresentation(layout: .list)
        )
        let saveCmd = PendingSaveAsCommand(
            commandId: "cmd-saveas-1",
            sourceItemId: "view-src-1",
            newName: "Copy View",
            spec: saveSpec,
            awaitingReconcile: false,
            reason: nil
        )
        let ticketJson = try journal2.prepareSaveAsCheckpointJson(
            libraryIdentity: "lib-w3b",
            token: "tok-1",
            keyJson: try UiJson.encode(saveKey),
            commandJson: try UiJson.encode(saveCmd)
        )
        try journal2.commitSaveAsCheckpointJson(ticketJson: ticketJson)
        let foundJson = try XCTUnwrap(try journal2.findSaveAsByCommandIdJson(libraryIdentity: "lib-w3b", commandId: "cmd-saveas-1"))
        XCTAssertTrue(foundJson.contains("cmd-saveas-1"))
        let settled = try journal2.settleSaveAsCommand(
            libraryIdentity: "lib-w3b",
            workspaceId: "ws-w3b",
            sourceItemId: "view-src-1",
            commandId: "cmd-saveas-1"
        )
        XCTAssertTrue(settled)
        XCTAssertNil(try journal2.findSaveAsByCommandIdJson(libraryIdentity: "lib-w3b", commandId: "cmd-saveas-1"))

        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }

    // MARK: - Sink 10b: Portable Management (R3 Host-Claim + Transport Executor)

    func testPortableManagementHostClaimAndTransportExecutor() async throws {
        let base = try makeTempDir("portable-mgmt")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir)
        _ = try await app.setManagementAuthorization(
            localManagement: true,
            remoteManagement: true,
            managementNodeId: "node-mac-w3b"
        )

        // 1. R3 Host-Claim mode: sensitive vault redaction + one-shot claim + completion + revocation + CloseBarrier
        let claimDriver = try XCTUnwrap(try app.openPortableManagementDriver(managementNodeId: "node-mac-w3b") as? PortableManagementSessionDriver)
        XCTAssertEqual(claimDriver.transportKind, ManagementTransportKind.hostClaim.rawValue)

        let secretToken = "w3b-apple-secret-token-999"
        let subscribeIntent = RouteOpsIntent.subscribeRouteFeed(
            subscriptionId: "feed-w3b",
            url: "https://routes.example.invalid/sub?token=\(secretToken)",
            firstPort: 12000,
            fetchRoute: .direct
        )
        _ = try await claimDriver.dispatchRouteJson(intentJson: try UiJson.encode(subscribeIntent))

        // Redacted R3 pending_meta MUST NOT expose secret token!
        let metaJson = try claimDriver.pendingMetaJson(domain: "routes")
        XCTAssertFalse(metaJson.contains(secretToken), "R3 pending_meta leaked sensitive secret!")
        let meta = try UiJson.decode(PendingWorkSnapshot.self, from: metaJson)
        XCTAssertEqual(meta.entries.count, 1)
        XCTAssertTrue(meta.entries[0].sensitive)
        XCTAssertTrue(meta.entries[0].privileged)

        // One-shot authorized claim moves payload out of vault; second claim is empty!
        let firstClaimJson = try claimDriver.claimReadyJson(domain: "routes")
        XCTAssertTrue(firstClaimJson.contains(secretToken))
        let secondClaimJson = try claimDriver.claimReadyJson(domain: "routes")
        XCTAssertEqual(secondClaimJson, "[]")

        let claimArr = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(firstClaimJson.utf8)) as? [[String: Any]])
        let taskId = try XCTUnwrap((claimArr.first?["task_id"] as? NSNumber)?.uint64Value)
        _ = try await claimDriver.completeWorkJson(
            domain: "routes",
            taskId: taskId,
            replyJson: #"{"kind":"mutation_succeeded","subscription_id":"feed-w3b"}"#
        )

        // Capability revocation blocks subsequent writes!
        try claimDriver.updateCapabilitiesJson(capabilitiesJson: try UiJson.encode(Capabilities(
            localLibrary: true, localManagement: false, remoteMedia: false, remoteManagement: false, searchReady: true
        )))
        do {
            _ = try await claimDriver.dispatchRouteJson(
                intentJson: try UiJson.encode(RouteOpsIntent.enableRouteNode(nodeId: "n1", enabled: false))
            )
            XCTFail("Expected permissionDenied after revoking management capabilities")
        } catch {
            // Expected fail-closed rejection
        }

        let claimClose = try await claimDriver.close()
        XCTAssertTrue(claimClose.clean, "Host-claim close failed: \(claimClose.errors)")

        // 2. Transport-Executor mode with `AppleManagementTransportAdapter` (`UiManagementTransportCallback`)
        let invokedMethods = LockedCounter()
        let adapter = AppleManagementTransportAdapter.custom(kind: .httpsConnect) { reqJson, _ in
            invokedMethods.increment()
            let req = try UiJson.decode(ManagementTransportRequest.self, from: reqJson)
            switch req {
            case .route:
                return #"{"domain":"route","reply":{"kind":"routes_loaded","catalog":{"subscriptions":[],"nodes":[],"pools":[]}}}"#
            case .subscription:
                return #"{"domain":"subscription","reply":{"kind":"provider_groups_loaded","groups":[]}}"#
            case .activity:
                return #"{"domain":"activity","reply":{"kind":"jobs_loaded","jobs":[],"append":false}}"#
            }
        }
        let transportDriver = try XCTUnwrap(
            try app.openPortableManagementWithTransportDriver(managementNodeId: "node-mac-w3b", transport: adapter)
                as? PortableManagementSessionDriver
        )
        XCTAssertEqual(transportDriver.transportKind, ManagementTransportKind.httpsConnect.rawValue)
        let routeEnv = try await transportDriver.dispatchRouteJson(intentJson: try UiJson.encode(RouteOpsIntent.loadRoutes))
        let mgmtSnap = try UiJson.decode(ManagementSnapshot.self, from: routeEnv.json)
        XCTAssertEqual(mgmtSnap.nodeId, "node-mac-w3b")
        XCTAssertGreaterThanOrEqual(invokedMethods.value, 1)

        let transportClose = try await transportDriver.close()
        XCTAssertTrue(transportClose.clean, "Transport portable management close failed: \(transportClose.errors)")

        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }

    // MARK: - Sinks 1–5: Coordinator Pane Reconcile, Rating Context & R3 Thumbnail Batching

    func testCoordinatorPaneReconcileAndThumbnailBatching() async throws {
        let base = try makeTempDir("coord")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir)
        let cfg = TroveLaunchConfiguration(workspaceId: "ws-w3b", storeDir: storeDir.path, nodeId: "node-mac-w3b")
        let host = try UiHostController(appDriver: app, library: lib, uiApp: app, launchConfiguration: cfg)

        let coordinator = try XCTUnwrap(host.coordinatorDriver, "Live TroveUiApp must initialize TroveUiCoordinatorHandle")
        let reconciled = await host.reconcileCoordinatorPanes()
        let summary = try XCTUnwrap(reconciled)
        XCTAssertFalse(summary.spawnedViewPanes.isEmpty, "Coordinator must spawn active workspace view panes")

        let coordSnap = try UiJson.decode(CoordinatorSnapshot.self, from: try coordinator.snapshotJson())
        XCTAssertFalse(coordSnap.closed)
        XCTAssertEqual(Set(coordSnap.activeViewPaneIds), Set(summary.spawnedViewPanes))

        // Sink 3: resolveWorkRatingContext returns nil cleanly for unknown work IDs
        XCTAssertNil(host.resolveWorkRatingContext(workId: "nonexistent-work"))

        // Sink 5: multi-pane thumbnail viewport via SetPaneViewport + RemovePaneViewport + R3 batch ack
        let keyA = ThumbnailKey(fileHash: "hash-a", derivationKind: .imagePreview, pixelTier: .medium)
        let keyB = ThumbnailKey(fileHash: "hash-b", derivationKind: .imagePreview, pixelTier: .medium)
        let reqA = ThumbnailRequest(key: keyA, fileId: "f-a", expectedSize: 1024)
        let reqB = ThumbnailRequest(key: keyB, fileId: "f-b", expectedSize: 2048)

        await host.updateGalleryThumbnailViewport(paneId: "pane-g1", visible: [reqA], prefetch: [])
        await host.updateGalleryThumbnailViewport(paneId: "pane-g2", visible: [reqB], prefetch: [])
        let mergedSnap = try XCTUnwrap(host.thumbnailSnapshot)
        XCTAssertEqual(Set(mergedSnap.visibleKeys), Set([keyA, keyB]), "Rust ThumbnailWindowSession must aggregate both panes")
        XCTAssertEqual(Set(mergedSnap.activePaneIds), Set(["pane-g1", "pane-g2"]))

        await host.clearGalleryThumbnailViewport(paneId: "pane-g1")
        let afterClear = try XCTUnwrap(host.thumbnailSnapshot)
        XCTAssertEqual(afterClear.visibleKeys, [keyB], "Removing pane-g1 must preserve pane-g2 in Rust")
        XCTAssertEqual(afterClear.activePaneIds, ["pane-g2"])

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "Coordinator host close failed: \(closeReport.errors)")
    }

    // MARK: - Sinks 6, 8, 9a: RenderedGroups, MediaStage Sink 8, Inspector Consumed Undo

    func testRenderedGroupsVerbatimWithoutSwiftGroupSplitting() {
        let band = SectionSnapshot(sectionId: "exact", level: 0, groupField: "band", groupKey: "exact", label: "Exact Matches", path: ["exact"], continuedFromPrevious: false, totalItems: 2)
        let cluster = SectionSnapshot(sectionId: "exact/c1", level: 1, groupField: "cluster", groupKey: "c1", label: "Cluster 1", path: ["exact", "c1"], continuedFromPrevious: false, totalItems: 2)
        let rows = [
            ViewRow(rowId: "r1", title: "Row 1"),
            ViewRow(rowId: "r2", title: "Row 2"),
        ]
        let rustGroup = RenderedRowGroup(
            id: "exact/c1#0",
            groupPath: ["exact", "c1"],
            ancestorHeaders: [band],
            header: cluster,
            flatRowOffset: 0,
            rowCount: 2
        )
        let snap = ViewSnapshot(
            sessionId: "sess-g",
            viewId: "similar",
            title: "Similar",
            sections: [band, cluster],
            renderedGroups: [rustGroup],
            rows: rows
        )
        let rendered = ViewPaneViewController.buildRenderedSections(from: snap)
        XCTAssertEqual(rendered.count, 1)
        XCTAssertEqual(rendered[0].id, "exact/c1#0")
        XCTAssertEqual(rendered[0].ancestorHeaders, [band])
        XCTAssertEqual(rendered[0].header, cluster)
        XCTAssertEqual(rendered[0].rows.map(\.rowId), ["r1", "r2"])
    }

    func testRealRustInspectorConsumedUndoAndMediaStageSink8() async throws {
        let base = try makeTempDir("sinks89")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir)

        // Sink 9a: Real Rust TroveUiInspector tracks activeUndoToken + consumedUndoCommandIds
        let inspector = try app.openInspector()
        let token = UndoToken(
            workId: "w-1",
            restoreRating100: 40,
            confirmedVersion: [ItemPeerVersion(peerId: "1", counter: 3)],
            originalCommandId: "cmd-rate-9a",
            retainPlayback: true
        )
        let offeredEnv = try await inspector.dispatchJson(intentJson: try UiJson.encode(InspectorIntent.offerUndoToken(token: token)))
        let offeredSnap = try UiJson.decode(InspectorSnapshot.self, from: offeredEnv.json)
        XCTAssertEqual(offeredSnap.activeUndoToken, token)

        let consumedEnv = try await inspector.dispatchJson(
            intentJson: try UiJson.encode(InspectorIntent.markUndoConsumed(originalCommandId: "cmd-rate-9a"))
        )
        let consumedSnap = try UiJson.decode(InspectorSnapshot.self, from: consumedEnv.json)
        XCTAssertNil(consumedSnap.activeUndoToken)
        XCTAssertTrue(consumedSnap.consumedUndoCommandIds.contains("cmd-rate-9a"))

        // Re-offering the already consumed undo token is ignored by Rust!
        let reofferedEnv = try await inspector.dispatchJson(intentJson: try UiJson.encode(InspectorIntent.offerUndoToken(token: token)))
        let reofferedSnap = try UiJson.decode(InspectorSnapshot.self, from: reofferedEnv.json)
        XCTAssertNil(reofferedSnap.activeUndoToken)

        // Sink 8: Real Rust TroveUiCoordinatorHandle spawns real MediaStageSession and owns
        // targetPositionMs, restorePendingPositionMs, firstFrameRendered, explicitSeekEpoch,
        // audioOwner, and effectiveMuted across wire JSON + CloseBarrier teardown.
        let target = MediaOpenTarget(
            sessionId: "sess-s8",
            queryGeneration: 1,
            rowId: "row-s8",
            title: "Clip",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-s8",
            expectedHash: "hash-s8",
            expectedSize: 1024,
            aliasOccurrence: nil,
            mediaKind: .video
        )
        let mediaPaneId = "pane-s8"
        let persistedWs = WorkspaceSnapshot(
            workspaceId: "ws-w3b",
            activeTabId: "tab-s8",
            activeFixedEntry: nil,
            focusedPaneId: mediaPaneId,
            activeAudioPaneId: mediaPaneId,
            iconOnlyTabs: [],
            normalTabs: ["tab-s8"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: [
                "tab-s8": WorkspaceTab(
                    tabId: "tab-s8",
                    title: "Media",
                    pinState: .normal,
                    kind: .independent(viewId: "recent_imports"),
                    root: .leaf(Pane(
                        paneId: mediaPaneId,
                        kind: .media(MediaPaneState(
                            binding: target.asPaneBinding,
                            positionMs: 42_000,
                            isPlaying: false,
                            wasPlayingBeforeLeave: false,
                            playerPinned: false,
                            volume: 1.0,
                            userMuted: false
                        ))
                    ))
                ),
            ],
            closed: false
        )
        let coordinator = try app.openCoordinator(
            persistedWorkspaceJson: try UiJson.encode(persistedWs),
            workspaceStorePath: nil
        )
        let summaryJson = try await coordinator.reconcilePanesJson()
        let summary = try UiJson.decode(PaneReconcileSummary.self, from: summaryJson)
        XCTAssertTrue(summary.spawnedMediaPanes.contains(mediaPaneId))

        let restoredJson = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.restoreTarget(target: target, positionMs: 42_000))
        )
        let restored = try UiJson.decode(MediaStageSnapshot.self, from: restoredJson)
        XCTAssertEqual(restored.targetPositionMs, 42_000)
        XCTAssertEqual(restored.restorePendingPositionMs, 42_000)
        XCTAssertFalse(restored.firstFrameRendered)

        let ffJson = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.firstFrameRendered(mediaGeneration: restored.mediaGeneration))
        )
        let ffSnap = try UiJson.decode(MediaStageSnapshot.self, from: ffJson)
        XCTAssertTrue(ffSnap.firstFrameRendered)

        let mutedJson = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.setAudioOwnership(isOwner: false, mutedByCoordinator: true))
        )
        let mutedSnap = try UiJson.decode(MediaStageSnapshot.self, from: mutedJson)
        XCTAssertFalse(mutedSnap.audioOwner)
        XCTAssertTrue(mutedSnap.effectiveMuted)

        let seekJson = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.seek(targetMs: 0))
        )
        let seekSnap = try UiJson.decode(MediaStageSnapshot.self, from: seekJson)
        XCTAssertEqual(seekSnap.targetPositionMs, 0)
        XCTAssertNil(seekSnap.restorePendingPositionMs)
        XCTAssertGreaterThanOrEqual(seekSnap.explicitSeekEpoch, 1)

        let coordClose = try await coordinator.close()
        XCTAssertTrue(coordClose.clean, "coordinator close: \(coordClose.errors)")
        _ = try await inspector.close()
        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }

    // MARK: - Wave 3Z FFI Regressions: Standalone MediaStage Sink 8 + Coordinator OpenMediaInPane

    func testStandaloneMediaStageEmitsSink8FieldsAndCoordinatorOpenMediaKeepsWorkspaceAlive() async throws {
        let base = try makeTempDir("w3z-regressions")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-w3z")

        // 1. Standalone `TroveUiMediaStage` must emit all 5 Sink 8 fields accurately!
        let stage = try app.openMediaStage(paneId: "pane-standalone-w3z")
        let target = MediaOpenTarget(
            sessionId: "sess-w3z",
            queryGeneration: 1,
            rowId: "row-w3z",
            title: "Standalone Clip",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-w3z",
            expectedHash: String(repeating: "a", count: 64),
            expectedSize: 4096,
            aliasOccurrence: nil,
            mediaKind: .video
        )
        let restoredEnv = try await stage.dispatchJson(
            intentJson: try UiJson.encode(MediaStageIntent.restoreTarget(target: target, positionMs: 42_000))
        )
        let restoredSnap = try UiJson.decode(MediaStageSnapshot.self, from: restoredEnv.json)
        XCTAssertEqual(restoredSnap.targetPositionMs, 42_000)
        XCTAssertEqual(restoredSnap.restorePendingPositionMs, 42_000)
        XCTAssertEqual(restoredSnap.explicitSeekEpoch, 0)
        XCTAssertFalse(restoredSnap.firstFrameRendered)
        XCTAssertTrue(restoredSnap.audioOwner)
        XCTAssertFalse(restoredSnap.effectiveMuted)

        let ffEnv = try await stage.dispatchJson(
            intentJson: try UiJson.encode(MediaStageIntent.firstFrameRendered(mediaGeneration: restoredSnap.mediaGeneration))
        )
        let ffSnap = try UiJson.decode(MediaStageSnapshot.self, from: ffEnv.json)
        XCTAssertTrue(ffSnap.firstFrameRendered)

        let mutedEnv = try await stage.dispatchJson(
            intentJson: try UiJson.encode(MediaStageIntent.setAudioOwnership(isOwner: false, mutedByCoordinator: true))
        )
        let mutedSnap = try UiJson.decode(MediaStageSnapshot.self, from: mutedEnv.json)
        XCTAssertFalse(mutedSnap.audioOwner)
        XCTAssertTrue(mutedSnap.effectiveMuted)

        let seekEnv = try await stage.dispatchJson(
            intentJson: try UiJson.encode(MediaStageIntent.seek(targetMs: 0))
        )
        let seekSnap = try UiJson.decode(MediaStageSnapshot.self, from: seekEnv.json)
        XCTAssertEqual(seekSnap.targetPositionMs, 0)
        XCTAssertNil(seekSnap.restorePendingPositionMs)
        XCTAssertGreaterThanOrEqual(seekSnap.explicitSeekEpoch, 1)

        // Drive host close acks for standalone `stage` so `stage.close()` & `app.close()` report clean!
        let ackTask = Task {
            for _ in 0..<80 {
                guard let env = try? stage.snapshot(),
                      let data = env.json.data(using: .utf8),
                      let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
                else { break }
                var acked = false
                if let pending = obj["pending_work"] as? [[String: Any]] {
                    for item in pending {
                        guard let sid = item["session_id"] as? String,
                              let gen = (item["generation"] as? NSNumber)?.uint64Value,
                              let tid = (item["task_id"] as? NSNumber)?.uint64Value,
                              let work = item["work"] as? [String: Any],
                              let kind = work["kind"] as? String
                        else { continue }
                        let taskRef = UiTaskRef(sessionId: sid, generation: gen, taskId: tid)
                        let replyJson: String? = switch kind {
                        case "stop_audio": #"{"kind":"audio_stopped","error":null}"#
                        case "release_surfaces": #"{"kind":"surfaces_released","error":null}"#
                        case "await_backend_close": #"{"kind":"backend_closed","acknowledged":true,"error":null}"#
                        default: nil
                        }
                        if let replyJson {
                            _ = try? await stage.completeWorkJson(task: taskRef, replyJson: replyJson)
                            _ = try? stage.acknowledgeWork(task: taskRef)
                            acked = true
                        }
                    }
                }
                if (obj["close_phase"] as? String) == "closed" { break }
                if !acked {
                    try? await Task.sleep(nanoseconds: 10_000_000)
                }
            }
        }
        let stageClose = try await stage.close()
        _ = await ackTask.value
        XCTAssertTrue(stageClose.clean, "standalone stage close: \(stageClose.errors)")

        // 2. `TroveUiCoordinatorHandle.openMediaFromViewJson` (`DoubleClickMedia` -> `OpenMediaInPane`)
        //    MUST return `DirectiveCompleted` so workspace engine stays alive and routes into MediaStage!
        let coordinator = try app.openCoordinator(persistedWorkspaceJson: nil, workspaceStorePath: nil)
        _ = try await coordinator.reconcilePanesJson()
        let wsInit = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotJson())
        let activeTab = try XCTUnwrap(wsInit.tabs[wsInit.activeTabId])
        var viewPaneId: String?
        func findViewPane(_ node: PaneNode) {
            switch node {
            case let .leaf(pane):
                if case .view = pane.kind { viewPaneId = pane.paneId }
            case let .split(_, _, _, first, second):
                findViewPane(first)
                findViewPane(second)
            }
        }
        findViewPane(activeTab.root)
        let sourceViewPane = try XCTUnwrap(viewPaneId)

        let spawnedPaneOpt = try await coordinator.openMediaFromViewJson(
            tabId: wsInit.activeTabId,
            viewPaneId: sourceViewPane,
            targetJson: try UiJson.encode(target)
        )
        let spawnedPane = try XCTUnwrap(spawnedPaneOpt)
        try await Task.sleep(nanoseconds: 25_000_000)

        // Workspace engine MUST remain alive (NOT closed)!
        let wsAfterFirst = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotJson())
        XCTAssertFalse(wsAfterFirst.closed)

        let recSummary = try UiJson.decode(PaneReconcileSummary.self, from: try await coordinator.reconcilePanesJson())
        XCTAssertTrue(recSummary.spawnedMediaPanes.contains(spawnedPane))

        // Second double-click reuses the spawned media pane and routes directly into MediaStage!
        viewPaneId = nil
        if let splitTab = wsAfterFirst.tabs[wsAfterFirst.activeTabId] {
            findViewPane(splitTab.root)
        }
        let splitViewPane = try XCTUnwrap(viewPaneId)
        let target2 = MediaOpenTarget(
            sessionId: "sess-w3z",
            queryGeneration: 1,
            rowId: "row-w3z-2",
            title: "Second Clip",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-w3z-2",
            expectedHash: String(repeating: "b", count: 64),
            expectedSize: 8192,
            aliasOccurrence: nil,
            mediaKind: .video
        )
        let reusedPaneOpt = try await coordinator.openMediaFromViewJson(
            tabId: wsAfterFirst.activeTabId,
            viewPaneId: splitViewPane,
            targetJson: try UiJson.encode(target2)
        )
        let reusedPane = try XCTUnwrap(reusedPaneOpt)
        XCTAssertEqual(reusedPane, spawnedPane)
        try await Task.sleep(nanoseconds: 25_000_000)

        let wsAfterSecond = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotJson())
        XCTAssertFalse(wsAfterSecond.closed)
        let stageAfterRoute = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotJson(paneId: spawnedPane)
        )
        XCTAssertEqual(stageAfterRoute.currentTarget?.fileId, "file-w3z-2")

        let coordClose = try await coordinator.close()
        XCTAssertTrue(coordClose.clean, "coordinator close: \(coordClose.errors)")
        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }
}

private final class LockedCounter: @unchecked Sendable {
    private let lock = NSLock()
    private var count = 0
    var value: Int {
        lock.lock()
        defer { lock.unlock() }
        return count
    }
    func increment() {
        lock.lock()
        count += 1
        lock.unlock()
    }
}
