import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Wave 3B Mac Catalyst thin-host regression contracts exercising real Rust FFI handles
/// (`TroveUiApp`, `TroveUiCoordinatorHandle`, `TroveUiCommandJournal`, `TroveUiPortableManagement`)
/// end-to-end.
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
        let cmdStore = storeDir.appendingPathComponent("commands.sqlite").path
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
        let host1 = try await UiHostController.open(appDriver: app1, library: lib1, uiApp: app1, launchConfiguration: cfg)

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
        await host1.saveListColumnPreferences(from: snap, forViewId: "recent_imports")

        let loadedSameOpt = await host1.loadListColumnPreferences(forViewId: "recent_imports")
        let loadedSame = try XCTUnwrap(loadedSameOpt)
        XCTAssertEqual(loadedSame.columns.map(\.fieldKey), ["title", "rating"])
        XCTAssertEqual(loadedSame.columns.map(\.width), [280, 110])

        // Sink 9b: ZERO UserDefaults keys written for list column preferences!
        let afterKeys = Set(UserDefaults.standard.dictionaryRepresentation().keys.filter { $0.contains("listColumnPrefs") })
        XCTAssertEqual(afterKeys, beforeKeys, "Column preferences MUST persist in Rust storage port, NEVER UserDefaults")

        let close1 = await host1.closeAll()
        XCTAssertTrue(close1.clean, "First host close failed: \(close1.errors)")

        // Reopen brand-new library & UiHostController against same storeDir -> column prefs survive!
        let lib2 = try await TroveLibrary.openExisting(root: libRoot.path, workspaceId: "ws-col-prefs", location: .local)
        let cmdStore = storeDir.appendingPathComponent("commands.sqlite").path
        let app2 = try TroveUiApp.fromLibrary(library: lib2, nodeId: "node-mac-w3b", commandStorePath: cmdStore)
        let host2 = try await UiHostController.open(appDriver: app2, library: lib2, uiApp: app2, launchConfiguration: cfg)

        let loadedReopenOpt = await host2.loadListColumnPreferences(forViewId: "recent_imports")
        let loadedReopen = try XCTUnwrap(loadedReopenOpt)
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
            status: .pending
        )
        try await journal.recordOrdinaryPendingJson(entryJson: try UiJson.encode(entry))
        let unknownJson = try await journal.markAllOrdinaryUnknownJson(workspaceId: "ws-w3b")
        let unknownEntries = try UiJson.decode([OrdinaryJournalEntry].self, from: unknownJson)
        XCTAssertEqual(unknownEntries.count, 1)
        XCTAssertEqual(unknownEntries[0].status, .unknownAwaitingReconcile)

        // Reopen journal on same directory -> persisted entry survives!
        let journal2 = try app.openCommandJournal(storageDir: journalDir.path)
        let reloadedJson = try await journal2.loadOrdinaryJson(workspaceId: "ws-w3b")
        let reloaded = try UiJson.decode([OrdinaryJournalEntry].self, from: reloadedJson)
        XCTAssertEqual(reloaded.count, 1)
        XCTAssertEqual(reloaded[0].commandId, "cmd-ord-1")
        let removed = try await journal2.removeOrdinaryCommands(workspaceId: "ws-w3b", commandIds: ["cmd-ord-1"])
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
        let ticketJson = try await journal2.prepareSaveAsCheckpointJson(
            libraryIdentity: "lib-w3b",
            token: "tok-1",
            keyJson: try UiJson.encode(saveKey),
            commandJson: try UiJson.encode(saveCmd)
        )
        try await journal2.commitSaveAsCheckpointJson(ticketJson: ticketJson)
        let foundOpt = try await journal2.findSaveAsByCommandIdJson(libraryIdentity: "lib-w3b", commandId: "cmd-saveas-1")
        let foundJson = try XCTUnwrap(foundOpt)
        XCTAssertTrue(foundJson.contains("cmd-saveas-1"))
        let settled = try await journal2.settleSaveAsCommand(
            libraryIdentity: "lib-w3b",
            workspaceId: "ws-w3b",
            sourceItemId: "view-src-1",
            commandId: "cmd-saveas-1"
        )
        XCTAssertTrue(settled)
        let afterSettle = try await journal2.findSaveAsByCommandIdJson(libraryIdentity: "lib-w3b", commandId: "cmd-saveas-1")
        XCTAssertNil(afterSettle)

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

        let claimedTasks = try UiJson.decode([ClaimedManagementTask].self, from: firstClaimJson)
        let claimed = try XCTUnwrap(claimedTasks.first)
        XCTAssertEqual(claimed.task.instanceId, claimDriver.managementInstanceId)
        XCTAssertEqual(claimed.task.sessionId, "routes")
        _ = try await claimDriver.completeWorkJson(
            task: claimed.task.native,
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
        //    + P0-2 / P1-10: verify async RPC state delivery via `portable.statesJson()` -> `rowUpdates()`,
        //    complete `RouteCatalogSnapshot` wire JSON, `refreshSubscriptionClock()`, `viewThisBatchContextJson()`,
        //    and clean pump teardown in `close()`.
        let invokedMethods = LockedCounter()
        let adapter = AppleManagementTransportAdapter.custom(kind: .httpsConnect) { reqJson, _ in
            invokedMethods.increment()
            let req = try UiJson.decode(ManagementTransportRequest.self, from: reqJson)
            switch req {
            case .route:
                return #"{"domain":"route","reply":{"kind":"routes_loaded","catalog":{"generation":"1","direct_enabled":true,"active_leases":0,"queued_leases":0,"closed":false,"candidate_pending":false,"subscriptions":[],"nodes":[],"pools":[]}}}"#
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

        // Subscribe to `rowUpdates()` BEFORE dispatching so `portable.statesJson()` captures
        // the async transport completion frame deterministically without polling/sleep!
        let updates = transportDriver.rowUpdates()
        let asyncLoadedTask = Task<ManagementSnapshot?, Error> {
            for try await frame in updates {
                let snap = try UiJson.decode(ManagementSnapshot.self, from: frame.snapshot.json)
                if !snap.routes.loading && snap.routes.catalog.generation == 1 {
                    return snap
                }
            }
            return nil
        }

        _ = try await transportDriver.dispatchRouteJson(intentJson: try UiJson.encode(RouteOpsIntent.loadRoutes))
        let streamedSnapOpt = try await asyncLoadedTask.value
        let streamedSnap = try XCTUnwrap(
            streamedSnapOpt,
            "P0-2: PortableManagementSessionDriver.rowUpdates() must stream async RPC updates from portable.statesJson()"
        )
        XCTAssertEqual(streamedSnap.nodeId, "node-mac-w3b")
        XCTAssertNil(streamedSnap.routes.lastError, "P1-10: valid RouteCatalogSnapshot reply must clear routes.lastError")
        XCTAssertEqual(streamedSnap.routes.catalog.generation, 1)
        XCTAssertTrue(streamedSnap.routes.catalog.directEnabled)
        XCTAssertGreaterThanOrEqual(invokedMethods.value, 1)

        // P0-2: `refreshSubscriptionClock()` and `viewThisBatchContextJson()` forward to Rust portable handle.
        let clockEnv = try await transportDriver.refreshSubscriptionClock()
        let clockSnap = try UiJson.decode(ManagementSnapshot.self, from: clockEnv.json)
        XCTAssertEqual(clockSnap.nodeId, "node-mac-w3b")
        XCTAssertNil(try transportDriver.viewThisBatchContextJson())

        let transportClose = try await transportDriver.close()
        XCTAssertTrue(transportClose.clean, "Transport portable management close failed: \(transportClose.errors)")

        // P0-1: Verify `attachManagementUnixDriver` and `attachManagementPairedDriver` delegate
        // directly to Rust's native `openPortableManagementUnix` / `openPortableManagementPaired`
        // (honoring `workspace_id`, `explicit_local_mgmt`, and `explicit_remote_mgmt`!).
        _ = try await app.setManagementAuthorization(
            localManagement: false,
            remoteManagement: false,
            managementNodeId: nil
        )
        XCTAssertThrowsError(
            try app.attachManagementUnixDriver(managementSock: "/tmp/nonexistent-trove.sock", workspaceId: "ws-w3b"),
            "P0-1: Rust openPortableManagementUnix must reject when localManagement == false"
        )
        XCTAssertThrowsError(
            try app.attachManagementPairedDriver(managementToken: "tok-test", workspaceId: "ws-w3b"),
            "P0-1: Rust openPortableManagementPaired must reject when remoteManagement == false"
        )
        XCTAssertThrowsError(
            try app.attachManagementUnixDriver(managementSock: "/tmp/nonexistent-trove.sock", workspaceId: "wrong-ws"),
            "P0-1: Rust openPortableManagementUnix must reject mismatched workspaceId"
        )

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
        let host = try await UiHostController.open(appDriver: app, library: lib, uiApp: app, launchConfiguration: cfg)

        let coordinator = host.coordinatorDriver
        _ = await host.reconcileCoordinatorPanes()

        let coordSnap = try UiJson.decode(CoordinatorSnapshot.self, from: try coordinator.snapshotEnvelope().json)
        XCTAssertFalse(coordSnap.closed)
        XCTAssertFalse(coordSnap.activeViewPaneIds.isEmpty, "Coordinator must spawn active workspace view panes")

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

        // Single required TroveUiCoordinatorHandle owns both View/Inspector and MediaStage panes.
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
        let viewPaneId = "pane-insp-9a"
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
                    root: .split(
                        id: "split-s8",
                        axis: .horizontal,
                        ratio: 0.5,
                        first: .leaf(Pane(
                            paneId: viewPaneId,
                            kind: .view(ViewPaneState(
                                sessionId: "sess-insp-9a",
                                context: ViewPaneContext(viewId: "recent_imports", layout: .list)
                            ))
                        )),
                        second: .leaf(Pane(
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
                    )
                ),
            ],
            closed: false
        )
        let wsStorePath = storeDir.appendingPathComponent("workspace-s8.sqlite").path
        let coordinator = try await app.openCoordinator(
            persistedWorkspaceJson: try UiJson.encode(persistedWs),
            workspaceStorePath: wsStorePath
        )
        let summaryJson = try await coordinator.reconcilePanesJson()
        let summary = try UiJson.decode(PaneReconcileSummary.self, from: summaryJson)
        XCTAssertTrue(summary.spawnedViewPanes.contains(viewPaneId))
        XCTAssertTrue(summary.spawnedMediaPanes.contains(mediaPaneId))

        // Sink 9a: Real Rust Coordinator Inspector tracks activeUndoToken + consumedUndoCommandIds
        let token = UndoToken(
            workId: "w-1",
            restoreRating100: 40,
            confirmedVersion: [ItemPeerVersion(peerId: "1", counter: 3)],
            originalCommandId: "cmd-rate-9a",
            retainPlayback: true
        )
        _ = try await coordinator.dispatchInspectorJson(
            paneId: viewPaneId,
            intentJson: try UiJson.encode(InspectorIntent.offerUndoToken(token: token))
        )
        let offeredSnap = try UiJson.decode(
            InspectorSnapshot.self,
            from: try coordinator.inspectorSnapshotEnvelope(paneId: viewPaneId).json
        )
        XCTAssertEqual(offeredSnap.activeUndoToken, token)

        _ = try await coordinator.dispatchInspectorJson(
            paneId: viewPaneId,
            intentJson: try UiJson.encode(InspectorIntent.markUndoConsumed(originalCommandId: "cmd-rate-9a"))
        )
        let consumedSnap = try UiJson.decode(
            InspectorSnapshot.self,
            from: try coordinator.inspectorSnapshotEnvelope(paneId: viewPaneId).json
        )
        XCTAssertNil(consumedSnap.activeUndoToken)
        XCTAssertTrue(consumedSnap.consumedUndoCommandIds.contains("cmd-rate-9a"))

        // Re-offering the already consumed undo token is ignored by Rust!
        _ = try await coordinator.dispatchInspectorJson(
            paneId: viewPaneId,
            intentJson: try UiJson.encode(InspectorIntent.offerUndoToken(token: token))
        )
        let reofferedSnap = try UiJson.decode(
            InspectorSnapshot.self,
            from: try coordinator.inspectorSnapshotEnvelope(paneId: viewPaneId).json
        )
        XCTAssertNil(reofferedSnap.activeUndoToken)

        // Sink 8: Real Rust TroveUiCoordinatorHandle owns targetPositionMs, restorePendingPositionMs,
        // firstFrameRendered, explicitSeekEpoch, audioOwner, and effectiveMuted via UiSnapshotEnvelope.
        _ = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.restoreTarget(target: target, positionMs: 42_000))
        )
        let restored = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: mediaPaneId).json
        )
        XCTAssertEqual(restored.targetPositionMs, 42_000)
        XCTAssertEqual(restored.restorePendingPositionMs, 42_000)
        XCTAssertFalse(restored.firstFrameRendered)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.firstFrameRendered(mediaGeneration: restored.mediaGeneration))
        )
        let ffSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: mediaPaneId).json
        )
        XCTAssertTrue(ffSnap.firstFrameRendered)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.setAudioOwnership(isOwner: false, mutedByCoordinator: true))
        )
        let mutedSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: mediaPaneId).json
        )
        XCTAssertFalse(mutedSnap.audioOwner)
        XCTAssertTrue(mutedSnap.effectiveMuted)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: mediaPaneId,
            intentJson: try UiJson.encode(MediaStageIntent.seek(targetMs: 0))
        )
        let seekSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: mediaPaneId).json
        )
        XCTAssertEqual(seekSnap.targetPositionMs, 0)
        XCTAssertNil(seekSnap.restorePendingPositionMs)
        XCTAssertGreaterThanOrEqual(seekSnap.explicitSeekEpoch, 1)

        let coordAckTask = startCoordinatorMediaStageCloseAckTask(coordinator: coordinator, paneId: mediaPaneId)
        let coordClose = try await coordinator.close()
        await coordAckTask.value
        XCTAssertTrue(coordClose.clean, "coordinator close: \(coordClose.errors)")
        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }

    // MARK: - Wave 3Z FFI Regressions: Coordinator MediaStage Sink 8 + OpenMediaInPane

    func testCoordinatorMediaStageEmitsSink8FieldsAndOpenMediaKeepsWorkspaceAlive() async throws {
        let base = try makeTempDir("w3z-regressions")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-w3z")
        let target = MediaOpenTarget(
            sessionId: "sess-w3z",
            queryGeneration: 1,
            rowId: "row-w3z",
            title: "Clip One",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-w3z",
            expectedHash: String(repeating: "a", count: 64),
            expectedSize: 4096,
            aliasOccurrence: nil,
            mediaKind: .video
        )

        // `TroveUiCoordinatorHandle.openMediaFromViewJson` (`DoubleClickMedia` -> `OpenMediaInPane`)
        // MUST keep workspace engine alive, spawn/route MediaStage, and emit all Sink 8 fields!
        let wsStorePath = storeDir.appendingPathComponent("workspace-w3z.sqlite").path
        let coordinator = try await app.openCoordinator(
            persistedWorkspaceJson: nil,
            workspaceStorePath: wsStorePath
        )
        _ = try await coordinator.reconcilePanesJson()
        let wsInit = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotEnvelope().json)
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

        let wsObserved = try coordinator.observeWorkspace()
        let wsStreamFirst = try wsObserved.updates()
        let spawnedPaneOpt = try await coordinator.openMediaFromViewJson(
            tabId: wsInit.activeTabId,
            viewPaneId: sourceViewPane,
            targetJson: try UiJson.encode(target)
        )
        let spawnedPane = try XCTUnwrap(spawnedPaneOpt)

        // Deterministically await workspace state containing the spawned media pane via ordered stream!
        var wsAfterFirst = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotEnvelope().json)
        if wsAfterFirst.tabs[wsAfterFirst.activeTabId]?.root.findPane(spawnedPane) == nil {
            for try await env in wsStreamFirst {
                let candidate = try UiJson.decode(WorkspaceSnapshot.self, from: env.json)
                if candidate.tabs[candidate.activeTabId]?.root.findPane(spawnedPane) != nil {
                    wsAfterFirst = candidate
                    break
                }
            }
        }
        wsStreamFirst.cancel()
        XCTAssertFalse(wsAfterFirst.closed)

        let recSummary = try UiJson.decode(PaneReconcileSummary.self, from: try await coordinator.reconcilePanesJson())
        XCTAssertTrue(recSummary.spawnedMediaPanes.contains(spawnedPane))

        // Verify all Sink 8 fields on the coordinator-spawned MediaStage pane!
        _ = try await coordinator.dispatchMediaStageJson(
            paneId: spawnedPane,
            intentJson: try UiJson.encode(MediaStageIntent.restoreTarget(target: target, positionMs: 42_000))
        )
        let restoredSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        XCTAssertEqual(restoredSnap.targetPositionMs, 42_000)
        XCTAssertEqual(restoredSnap.restorePendingPositionMs, 42_000)
        XCTAssertEqual(restoredSnap.explicitSeekEpoch, 0)
        XCTAssertFalse(restoredSnap.firstFrameRendered)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: spawnedPane,
            intentJson: try UiJson.encode(MediaStageIntent.setAudioOwnership(isOwner: true, mutedByCoordinator: false))
        )
        let ownedSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        XCTAssertTrue(ownedSnap.audioOwner)
        XCTAssertFalse(ownedSnap.effectiveMuted)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: spawnedPane,
            intentJson: try UiJson.encode(MediaStageIntent.firstFrameRendered(mediaGeneration: restoredSnap.mediaGeneration))
        )
        let ffSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        XCTAssertTrue(ffSnap.firstFrameRendered)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: spawnedPane,
            intentJson: try UiJson.encode(MediaStageIntent.setAudioOwnership(isOwner: false, mutedByCoordinator: true))
        )
        let mutedSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        XCTAssertFalse(mutedSnap.audioOwner)
        XCTAssertTrue(mutedSnap.effectiveMuted)

        _ = try await coordinator.dispatchMediaStageJson(
            paneId: spawnedPane,
            intentJson: try UiJson.encode(MediaStageIntent.seek(targetMs: 0))
        )
        let seekSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        XCTAssertEqual(seekSnap.targetPositionMs, 0)
        XCTAssertNil(seekSnap.restorePendingPositionMs)
        XCTAssertGreaterThanOrEqual(seekSnap.explicitSeekEpoch, 1)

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

        let stageObserved = try coordinator.observeMediaStage(paneId: spawnedPane)
        let stageStreamSecond = try stageObserved.updates()
        let reusedPaneOpt = try await coordinator.openMediaFromViewJson(
            tabId: wsAfterFirst.activeTabId,
            viewPaneId: splitViewPane,
            targetJson: try UiJson.encode(target2)
        )
        let reusedPane = try XCTUnwrap(reusedPaneOpt)
        XCTAssertEqual(reusedPane, spawnedPane)

        // Deterministically await routed target via ordered `observeMediaStage` stream (ZERO Task.sleep!).
        var stageAfterRoute = try UiJson.decode(
            MediaStageSnapshot.self,
            from: try coordinator.mediaStageSnapshotEnvelope(paneId: spawnedPane).json
        )
        if stageAfterRoute.currentTarget?.fileId != "file-w3z-2" {
            for try await env in stageStreamSecond {
                let candidate = try UiJson.decode(MediaStageSnapshot.self, from: env.json)
                if candidate.currentTarget?.fileId == "file-w3z-2" {
                    stageAfterRoute = candidate
                    break
                }
            }
        }
        stageStreamSecond.cancel()

        let wsAfterSecond = try UiJson.decode(WorkspaceSnapshot.self, from: try coordinator.workspaceSnapshotEnvelope().json)
        XCTAssertFalse(wsAfterSecond.closed)
        XCTAssertEqual(stageAfterRoute.currentTarget?.fileId, "file-w3z-2")

        let coordAckTask = startCoordinatorMediaStageCloseAckTask(coordinator: coordinator, paneId: spawnedPane)
        let coordClose = try await coordinator.close()
        await coordAckTask.value
        XCTAssertTrue(coordClose.clean, "coordinator close: \(coordClose.errors)")
        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "app close: \(appClose.errors)")
        _ = try await lib.close()
    }

    // MARK: - Stream-Driven Close Ack Helpers (P1-10)

    private func mediaCloseReplyJson(for work: MediaStageWork) -> String? {
        switch work {
        case .stopAudio:
            return #"{"kind":"audio_stopped","error":null}"#
        case .releaseSurfaces:
            return #"{"kind":"surfaces_released","error":null}"#
        case .awaitBackendClose:
            return #"{"kind":"backend_closed","acknowledged":true,"error":null}"#
        default:
            return nil
        }
    }

    private func startCoordinatorMediaStageCloseAckTask(
        coordinator: TroveUiCoordinatorHandle,
        paneId: String
    ) -> Task<Void, Never> {
        guard let observed = try? coordinator.observeMediaStage(paneId: paneId),
              let states = try? observed.updates()
        else {
            return Task {}
        }
        return Task {
            var completed = Set<HostTask>()
            do {
                for try await env in states {
                    guard let snap = try? UiJson.decode(MediaStageSnapshot.self, from: env.json) else { continue }
                    for pending in snap.pendingWork where !completed.contains(pending.identity) {
                        guard let replyJson = self.mediaCloseReplyJson(for: pending.work) else { continue }
                        completed.insert(pending.identity)
                        _ = try? await coordinator.completeMediaStageWorkTwoPhaseJson(
                            paneId: paneId,
                            task: pending.identity.native,
                            replyJson: replyJson
                        )
                        _ = try? coordinator.acknowledgeMediaStageWork(
                            paneId: paneId,
                            task: pending.identity.native
                        )
                    }
                    if case .closed = snap.closePhase { break }
                }
            } catch {}
            states.cancel()
        }
    }

    // MARK: - Wave 3 Review Fix Regression Contracts (P0-4, P1-5, P1-6, P1-7, P1-8, P1-9)

    /// P0-4: `.busy` disposition from `completeThumbnailWorkJson` must NOT adopt staged
    /// thumbnails or discard `.busy` `ReleaseLease` / `EvictCacheEntry` replies; reconciliation
    /// retries and settles cleanly without decoding twice.
    func testThumbnailBusyDispositionPreservesStagedAndDeliveredStateForRetry() async throws {
        let thumbDriver = BusyThumbnailContractDriver()
        let app = ReviewFixMockAppDriver(thumbnails: thumbDriver)
        let host = try await UiHostController.open(appDriver: app)

        let decodeCount = LockedCounter()
        host.thumbnailDecoder = { _ in
            decodeCount.increment()
            let renderer = UIGraphicsImageRenderer(size: CGSize(width: 4, height: 4))
            let img = renderer.image { ctx in
                UIColor.systemTeal.setFill()
                ctx.fill(CGRect(x: 0, y: 0, width: 4, height: 4))
            }
            return (img.cgImage!, 64)
        }

        let key = ThumbnailKey(fileHash: "busy-hash-1", derivationKind: .imagePreview, pixelTier: .medium)
        let req = ThumbnailRequest(key: key, fileId: "f-busy-1", expectedSize: 64)

        // 1. DecodeThumbnail encounters `.busy` -> MUST NOT adopt staged image; MUST retain for retry!
        let signal = MainActorSignal()
        let obsThumb = host.observeThumbnails { _ in signal.notifyAsync() }
        let obsImg = host.observeThumbnailImage { _, _ in signal.notifyAsync() }
        thumbDriver.onEvent = { Task { @MainActor in signal.notifyAsync() } }
        defer {
            host.removeThumbnailObserver(obsThumb)
            host.removeThumbnailImageObserver(obsImg)
            thumbDriver.onEvent = nil
        }

        thumbDriver.setReturnBusy(true)
        let decodeTask = thumbDriver.issueDecode(request: req)
        try await signal.waitUntil { thumbDriver.busyRejectCount >= 1 }
        XCTAssertEqual(decodeCount.value, 1, "Thumbnail should decode exactly once")
        XCTAssertNil(host.decodedThumbnail(for: key), "P0-4: .busy staged thumbnail must NEVER be adopted")

        // Clear `.busy` and trigger reconciliation via delivery_gap -> exact staged thumbnail adopts without re-decoding!
        thumbDriver.setReturnBusy(false)
        thumbDriver.emitDeliveryGap()
        try await signal.waitUntil {
            host.decodedThumbnail(for: key) != nil && thumbDriver.acceptedCount(for: decodeTask.identity) == 1
        }
        XCTAssertEqual(decodeCount.value, 1, "P0-4: retry after .busy must NEVER decode twice")

        // 2. ReleaseLease encounters `.busy` -> reply MUST stay in `deliveredThumbnailReplies` for reconciliation!
        let leaseId = try XCTUnwrap(thumbDriver.lastDecodedLeaseId)
        thumbDriver.setReturnBusy(true)
        let releaseTask = thumbDriver.issueRelease(leaseId: leaseId, key: key)
        try await signal.waitUntil { thumbDriver.busyRejectCount >= 2 }
        XCTAssertEqual(thumbDriver.acceptedCount(for: releaseTask.identity), 0)

        thumbDriver.setReturnBusy(false)
        thumbDriver.emitDeliveryGap()
        try await signal.waitUntil { thumbDriver.acceptedCount(for: releaseTask.identity) == 1 }
        XCTAssertNil(host.decodedThumbnail(for: key))

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P0-4 host close failed: \(closeReport.errors)")
    }

    /// P1-5: Post-seek playback observations > 1,500 ms apart (e.g. 2x/4x playback or chapter jumps)
    /// MUST continue advancing `MediaStageSnapshot` and persisting into `WorkspaceSnapshot`!
    func testPostSeekPlaybackObservationsBeyond1500msAdvanceAndPersist() async throws {
        let base = try makeTempDir("p1-5-seek")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-p1-5")
        let target = MediaOpenTarget(
            sessionId: "sess-p1-5",
            queryGeneration: 1,
            rowId: "row-p1-5",
            title: "Fast Playback Clip",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-p1-5",
            expectedHash: String(repeating: "c", count: 64),
            expectedSize: 4096,
            aliasOccurrence: nil,
            mediaKind: .video
        )
        let mediaPaneId = "pane-p1-5"
        let persistedWs = WorkspaceSnapshot(
            workspaceId: "ws-p1-5",
            activeTabId: "tab-p1-5",
            activeFixedEntry: nil,
            focusedPaneId: mediaPaneId,
            activeAudioPaneId: mediaPaneId,
            iconOnlyTabs: [],
            normalTabs: ["tab-p1-5"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: [
                "tab-p1-5": WorkspaceTab(
                    tabId: "tab-p1-5",
                    title: "Media",
                    pinState: .normal,
                    kind: .independent(viewId: "recent_imports"),
                    root: .leaf(Pane(
                        paneId: mediaPaneId,
                        kind: .media(MediaPaneState(
                            binding: target.asPaneBinding,
                            positionMs: 83_000,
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

        let cfg = TroveLaunchConfiguration(workspaceId: "ws-p1-5", storeDir: storeDir.path, nodeId: "node-mac-w3b")
        let host = try await UiHostController.open(
            appDriver: app,
            library: lib,
            uiApp: app,
            launchConfiguration: cfg,
            persistedWorkspaceJson: try UiJson.encode(persistedWs)
        )
        let mediaVC = MediaStageViewController(host: host, tabId: "tab-p1-5", paneId: mediaPaneId)
        mediaVC.loadViewIfNeeded()

        // Wait for restored binding to open in Rust MediaStageSession via host observer (ZERO Task.sleep).
        let stageSignal = MainActorSignal()
        let stageObs = host.observeMediaStage(paneId: mediaPaneId) { _ in stageSignal.notifyAsync() }
        defer { host.removeMediaStageObserver(paneId: mediaPaneId, token: stageObs) }
        try await stageSignal.waitUntil { mediaVC.currentSnapshot?.currentTarget?.fileId == "file-p1-5" }
        let gen = try XCTUnwrap(mediaVC.currentSnapshot?.mediaGeneration)

        // Perform explicit seek to 10_000 ms.
        let seekSnapOpt = await mediaVC.performExplicitUserSeek(targetMs: 10_000)
        let seekSnap = try XCTUnwrap(seekSnapOpt)
        XCTAssertTrue(seekSnap.positionIsExplicit)
        XCTAssertEqual(seekSnap.positionMs, 10_000)

        // Stale pre-seek tick (83_000 ms) is dropped by Rust's `pending_explicit_seek_target_ms`.
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "file-p1-5", positionMs: 83_000, durationMs: 240_000, isPlaying: true
        )
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 10_000)

        // First post-seek observation within tolerance settles Rust's one-shot explicit seek gate.
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "file-p1-5", positionMs: 10_200, durationMs: 240_000, isPlaying: true
        )
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 10_200)
        XCTAssertTrue(mediaVC.currentSnapshot?.positionIsExplicit == true)

        // P1-5: Subsequent observations > 1,500 ms apart (e.g. 2x/4x speed or chapter jump)
        // MUST NOT be dropped even though `positionIsExplicit` remains true!
        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "file-p1-5", positionMs: 14_000, durationMs: 240_000, isPlaying: true
        )
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 14_000)
        XCTAssertEqual(mediaVC.currentSnapshot?.targetPositionMs, 14_000)
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-p1-5"]?.root.findPane(mediaPaneId)?.mediaState?.positionMs,
            14_000
        )

        await mediaVC.processPlaybackObservation(
            mediaGeneration: gen, expectedFileId: "file-p1-5", positionMs: 35_000, durationMs: 240_000, isPlaying: true
        )
        XCTAssertEqual(mediaVC.currentSnapshot?.positionMs, 35_000)
        XCTAssertEqual(mediaVC.currentSnapshot?.targetPositionMs, 35_000)
        XCTAssertEqual(
            host.workspaceSnapshot?.tabs["tab-p1-5"]?.root.findPane(mediaPaneId)?.mediaState?.positionMs,
            35_000
        )

        let closeReport = await host.closeAll()
        _ = mediaVC.currentSnapshot
        XCTAssertTrue(closeReport.clean, "P1-5 host close failed: \(closeReport.errors)")
    }

    /// P1-6: Grouped/child Miller column anchor restore reads canonical `directoryIdentityKey`
    /// emitted directly by Rust `ColumnState` instead of re-deriving a mismatched JSON string.
    func testGroupedChildMillerColumnAnchorRestoreMatchesRustDirectoryIdentityKey() throws {
        // Real Rust `column_directory_identity_key` uses Rust Debug formatting (`Text("2026")`)
        // for `DirectoryKey.groups`, which NEVER matches Swift JSON encoding (`{"kind":"text","value":"2026"}`)!
        let rustKey = #"dir:app-1/ws-1/dir-view/root/Text("2026")/Int(4)"#
        let columnJson = #"""
        {
          "column_index": 1,
          "title": "2026",
          "path": ["2026"],
          "directory_key": {
            "library": { "app_id": "app-1", "workspace_id": "ws-1" },
            "view": "dir-view",
            "node": "root",
            "groups": [{ "kind": "text", "value": "2026" }, { "kind": "int", "value": 4 }]
          },
          "directory_identity_key": "dir:app-1/ws-1/dir-view/root/Text(\"2026\")/Int(4)",
          "generation": "2",
          "rows": [],
          "has_more": false,
          "loading": false
        }
        """#
        let decoded = try UiJson.decode(ColumnState.self, from: columnJson)
        XCTAssertEqual(decoded.directoryIdentityKey, rustKey)
        XCTAssertEqual(
            ViewPaneViewController.rustColumnIdentityKey(for: decoded),
            rustKey,
            "P1-6: Swift MUST consume Rust's canonical ColumnState.directoryIdentityKey directly"
        )

        let ready = ReadyColumnAnchor(
            columnIndex: 1,
            directoryIdentityKey: rustKey,
            rowId: "row-child-42",
            pixelOffsetPx: 120,
            fallback: false
        )
        XCTAssertEqual(ViewPaneViewController.rustColumnIdentityKey(for: decoded), ready.directoryIdentityKey)
    }

    /// P1-7: External undo clearing (`ActionCenter.latestUndo == nil`) immediately hides
    /// `InspectorViewController`'s `undoRow` and dispatches `.markUndoConsumed` to Rust;
    /// advancing `latestUndo` immediately prefers the newer unconsumed token.
    func testInspectorExternalUndoClearHidesUndoRowAndMarksRustConsumed() async throws {
        let actionDriver = ReviewFixMockActionCenterDriver()
        let inspectorDriver = ReviewFixMockInspectorDriver()
        let app = ReviewFixMockAppDriver(
            paneId: "pane-p1-7",
            actionCenter: actionDriver,
            inspector: inspectorDriver
        )
        let host = try await UiHostController.open(appDriver: app)

        let inspectorVC = InspectorViewController(host: host, paneId: "pane-p1-7")
        inspectorVC.loadViewIfNeeded()

        let undoSignal = MainActorSignal()
        let acObs = host.observeActionCenter { _ in undoSignal.notifyAsync() }
        let inspObs = host.observeInspector(paneId: "pane-p1-7") { _ in undoSignal.notifyAsync() }
        defer {
            host.removeActionCenterObserver(acObs)
            host.removeInspectorObserver(paneId: "pane-p1-7", token: inspObs)
        }

        let token1 = UndoToken(
            workId: "w-1",
            restoreRating100: 40,
            confirmedVersion: [ItemPeerVersion(peerId: "1", counter: 2)],
            originalCommandId: "cmd-u1",
            retainPlayback: true
        )
        actionDriver.publishLatestUndo(token1)
        try await undoSignal.waitUntil {
            inspectorVC.isUndoButtonEnabled && inspectorDriver.activeUndoToken == token1
        }

        // Advancing `latestUndo` to a newer unconsumed token immediately prefers token2!
        let token2 = UndoToken(
            workId: "w-2",
            restoreRating100: nil,
            confirmedVersion: [ItemPeerVersion(peerId: "1", counter: 3)],
            originalCommandId: "cmd-u2",
            retainPlayback: true
        )
        actionDriver.publishLatestUndo(token2)
        try await undoSignal.waitUntil {
            inspectorVC.isUndoButtonEnabled && inspectorDriver.activeUndoToken == token2
        }

        // P1-7: External clear (`latestUndo == nil`) MUST hide `undoRow` immediately AND clear Rust active token!
        actionDriver.publishLatestUndo(nil)
        try await undoSignal.waitUntil {
            !inspectorVC.isUndoButtonEnabled
                && inspectorDriver.consumedCommandIds.contains("cmd-u2")
                && inspectorDriver.activeUndoToken == nil
        }

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P1-7 host close failed: \(closeReport.errors)")
    }

    /// P1-8 + Single-Root Cutover: `UiHostController.open` MUST pass the real SQLite
    /// `workspaceStorePath` (NEVER `nil`) to `openCoordinatorDriver`, and rating an unrated work
    /// (`previousRating100 == nil`) MUST preserve `nil` verbatim without substituting stale context.
    func testRatingUnratedWorkPreservesNilPreviousRatingAndSingleWorkspaceWriter() async throws {
        let actionDriver = ReviewFixMockActionCenterDriver()
        let inspectorDriver = ReviewFixMockInspectorDriver()
        let coordinator = ReviewFixContractCoordinator(
            paneId: "pane-p1-8",
            actionCenter: actionDriver,
            inspector: inspectorDriver,
            staleRatingContext: (workId: "work-unrated-p1-8", staleRating100: 80, staleBindingId: "stale-binding-999")
        )
        let app = ReviewFixMockAppDriver(coordinator: coordinator)

        let storeDir = try makeTempDir("p1-8-store")
        let cfg = TroveLaunchConfiguration(workspaceId: "ws-p1-8", storeDir: storeDir.path, nodeId: "node-p1-8")
        let host = try await UiHostController.open(appDriver: app, launchConfiguration: cfg)

        // Single-root invariant: ONE required SQLite coordinator receives the scoped SQLite path!
        XCTAssertEqual(
            app.capturedCoordinatorStorePath,
            cfg.fallbackScopedWorkspaceStorePath(),
            "Single-root coordinator MUST receive the scoped SQLite workspaceStorePath (never nil)"
        )

        // Inspector prepares a rating write for an UNRATED work (`previousRating100 == nil`).
        // Rust coordinator's R2 bridge forwards `nil` verbatim so Undo restores Unrated!
        inspectorDriver.nextPreparedWrite = (
            targetId: "work-unrated-p1-8",
            bindingId: nil,
            expectedVersion: [ItemPeerVersion(peerId: "1", counter: 7)],
            previousRating100: nil,
            stars: 4
        )

        _ = await host.dispatchInspector(
            paneId: "pane-p1-8",
            .prepareWriteAction(actionKey: "work.rate", params: .object(["stars": .uint(4)]))
        )

        let rateIntentJson = try XCTUnwrap(actionDriver.lastDispatchedIntentJson)
        let fields = try XCTUnwrap(
            try UiJson.decode(JSONValue.self, from: rateIntentJson).objectValue
        )
        XCTAssertEqual(fields["work_id"], .string("work-unrated-p1-8"))
        XCTAssertEqual(
            fields["previous_rating100"],
            .null,
            "P1-8: unrated FrozenWriteTarget.previousRating100 == nil must NEVER be replaced with stale coordinator rating"
        )
        XCTAssertEqual(fields["binding_id"], .null)
        XCTAssertEqual(coordinator.resolveCalls, 0, "Inspector write bridge must not overwrite FrozenWriteTarget via resolveWorkRatingContext")

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P1-8 host close failed: \(closeReport.errors)")
    }

    /// P1-9: Round-trip Rust-JSON-to-Swift decoding for ALL 8 fixed DTOs + omitted `#[serde(default)]` fields.
    func testGeneratedModelsRoundTripAllFixedDtosAndOmittedDefaults() throws {
        // 1. DropEdge has NO `.center` case
        XCTAssertEqual(try UiJson.decode(DropEdge.self, from: #""left""#), .left)
        XCTAssertEqual(try UiJson.decode(DropEdge.self, from: #""right""#), .right)
        XCTAssertEqual(try UiJson.decode(DropEdge.self, from: #""top""#), .top)
        XCTAssertEqual(try UiJson.decode(DropEdge.self, from: #""bottom""#), .bottom)
        XCTAssertThrowsError(try UiJson.decode(DropEdge.self, from: #""center""#))

        // 2. MediaPaneBinding (row_id + optional alias_occurrence) & MediaOpenTarget
        let targetJson = #"""
        {
          "session_id": "sess-1",
          "query_generation": "3",
          "row_id": "row-42",
          "title": "Clip",
          "file_id": "file-1",
          "expected_hash": "abc",
          "expected_size": 1024,
          "alias_occurrence": "occ-7",
          "media_kind": "video"
        }
        """#
        let target = try UiJson.decode(MediaOpenTarget.self, from: targetJson)
        XCTAssertEqual(target.rowId, "row-42")
        XCTAssertEqual(target.aliasOccurrence, "occ-7")
        let binding = try UiJson.decode(MediaPaneBinding.self, from: try UiJson.encode(target.asPaneBinding))
        XCTAssertEqual(binding.rowId, "row-42")
        XCTAssertEqual(binding.aliasOccurrence, "occ-7")

        // 3. Badge (with `key`) & MediaRef
        let badge = try UiJson.decode(Badge.self, from: #"{"key":"new","label":"New","tone":"accent"}"#)
        XCTAssertEqual(badge.key, "new")
        let mediaRef = try UiJson.decode(
            MediaRef.self,
            from: #"{"file_id":"f1","expected_hash":"h1","expected_size":512,"media_type":"video/mp4","media_kind":"video","width":1920,"height":1080,"duration_ms":60000}"#
        )
        XCTAssertEqual(mediaRef.width, 1920)
        XCTAssertEqual(mediaRef.durationMs, 60_000)

        // 4. ListColumnSpec & ListColumnsLayoutSnapshot
        let layoutJson = #"""
        {
          "is_compact": false,
          "show_sticky_header": true,
          "available_width": 960.0,
          "min_wide_width": 494.0,
          "visible_columns": [
            { "field_key": "work.title", "label": "Title", "width": 240.0, "min_width": 140.0, "sortable": true, "compact_priority": 0 }
          ],
          "overflow_to_inspector": ["work.source"]
        }
        """#
        let layout = try UiJson.decode(ListColumnsLayoutSnapshot.self, from: layoutJson)
        XCTAssertEqual(layout.visibleColumns.first?.fieldKey, "work.title")
        XCTAssertEqual(layout.overflowToInspector, ["work.source"])

        // 5. Tagged PageRequestDirection
        XCTAssertEqual(try UiJson.decode(PageRequestDirection.self, from: #"{"direction":"initial"}"#), .initial)
        XCTAssertEqual(try UiJson.decode(PageRequestDirection.self, from: #"{"direction":"next"}"#), .next)
        XCTAssertEqual(try UiJson.decode(PageRequestDirection.self, from: #"{"direction":"prev"}"#), .prev)
        let relocate = try UiJson.decode(
            PageRequestDirection.self,
            from: #"{"direction":"relocate","anchor":{"row_id":"r-9","last_known_keys":null}}"#
        )
        XCTAssertEqual(relocate, .relocate(anchor: ViewAnchor(rowId: "r-9", lastKnownKeys: nil)))

        // 6. Default-aware decoders when Rust omits `#[serde(default, skip_serializing_if = ...)]` fields!
        let group = try UiJson.decode(RenderedRowGroup.self, from: #"{"id":"g1","flat_row_offset":2,"row_count":5}"#)
        XCTAssertEqual(group.groupPath, [])
        XCTAssertEqual(group.ancestorHeaders, [])
        XCTAssertNil(group.header)
        XCTAssertEqual(group.flatRowOffset, 2)
        XCTAssertEqual(group.rowCount, 5)

        let restore = try UiJson.decode(ColumnAnchorRestoreSnapshot.self, from: #"{"pending_count":1,"rounds_used":2,"max_rounds":16}"#)
        XCTAssertEqual(restore.readyAnchors, [])

        let closeReport = try UiJson.decode(
            MediaStageCloseReport.self,
            from: #"{"pane_id":"p1","read_errors":[],"backend_errors":[],"cleanup_errors":[],"coalesced_close_requests":0}"#
        )
        XCTAssertFalse(closeReport.skippedRustReaderClose)
        XCTAssertTrue(closeReport.isClean)

        let stageSnap = try UiJson.decode(
            MediaStageSnapshot.self,
            from: #"{"pane_id":"p1","open_id":"test-open","media_generation":"3","playback_state":{"state":"paused"},"playback_intent":"paused","position_ms":1200,"volume":1.0,"user_muted":false,"close_phase":{"phase":"idle"}}"#
        )
        XCTAssertEqual(stageSnap.targetPositionMs, 0)
        XCTAssertFalse(stageSnap.positionIsExplicit)
        XCTAssertEqual(stageSnap.explicitSeekEpoch, 0)
        XCTAssertFalse(stageSnap.firstFrameRendered)
        XCTAssertTrue(stageSnap.audioOwner)
        XCTAssertFalse(stageSnap.effectiveMuted)
        XCTAssertTrue(stageSnap.pendingWork.isEmpty)

        // 7. SaveAsCheckpointTicket 4-field schema
        let ticketJson = #"""
        {
          "token": "tok-4",
          "library_identity": "lib-1",
          "key": { "workspace_id": "ws-1", "source_item_id": "src-1" },
          "command": {
            "command_id": "cmd-4",
            "source_item_id": "src-1",
            "new_name": "Saved",
            "spec": { "version": 1 },
            "awaiting_reconcile": false
          }
        }
        """#
        let ticket = try UiJson.decode(SaveAsCheckpointTicket.self, from: ticketJson)
        XCTAssertEqual(ticket.token, "tok-4")
        XCTAssertEqual(ticket.libraryIdentity, "lib-1")
        XCTAssertEqual(ticket.key.workspaceId, "ws-1")
        XCTAssertEqual(ticket.command.commandId, "cmd-4")

        // 8. Lossless canonical U64String boundary round-trip & invalid input rejection
        let boundaries: [(UInt64, String)] = [
            (0, "0"),
            (1, "1"),
            (9_007_199_254_740_991, "9007199254740991"),
            (9_007_199_254_740_992, "9007199254740992"),
            (9_007_199_254_740_993, "9007199254740993"),
            (UInt64.max - 1, "18446744073709551614"),
            (UInt64.max, "18446744073709551615"),
        ]
        for (value, canonical) in boundaries {
            let rv = ItemReadVersion(epoch: "ep-u64", changeHead: value)
            let encoded = try UiJson.encode(rv)
            XCTAssertTrue(encoded.contains("\"change_head\":\"\(canonical)\""), "encoded: \(encoded)")
            let decoded = try UiJson.decode(ItemReadVersion.self, from: encoded)
            XCTAssertEqual(decoded.changeHead, value)
        }
        for bad in ["\"\"", "\"01\"", "\"-1\"", "\"+1\"", "\" 1 \"", "\"1e5\"", "\"18446744073709551616\"", "123", "1.5"] {
            XCTAssertThrowsError(
                try UiJson.decode(ItemReadVersion.self, from: "{\"epoch\":\"ep\",\"change_head\":\(bad)}"),
                "expected U64StringCodec to reject \(bad)"
            )
        }
    }

    // MARK: - W3B: Real Rust Coordinator Presentation Projections End-to-End

    func testW3BRealRustCoordinatorPresentationProjectionsEndToEnd() async throws {
        let base = try makeTempDir("w3b-presentation")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-w3b-pres")
        let cfg = TroveLaunchConfiguration(workspaceId: "ws-w3b-pres", storeDir: storeDir.path, nodeId: "node-mac-w3b")
        let host = try await UiHostController.open(appDriver: app, library: lib, uiApp: app, launchConfiguration: cfg)

        // 1. Field & Action humanization from compiled Rust presentation module
        let ratingField = host.humanizeFieldLabel("work.rating100")
        XCTAssertEqual(ratingField.label, "Rating")
        XCTAssertTrue(ratingField.hiddenWhenRedundant)
        XCTAssertEqual(ratingField.formatHint, .rating)

        let rateAction = host.humanizeActionLabel("work.rate")
        XCTAssertFalse(rateAction.label.isEmpty)
        XCTAssertFalse(rateAction.label.contains("work."))

        // 2. Undo & Conflict formatting (never leaking raw 36-char UUIDs)
        let rawUuid = "0194b3a2-7c9d-7e81-a4f2-8c91d4a30b12"
        let undoNamed = try XCTUnwrap(host.formatUndoSummary(actionKey: "work.rate", workTitle: "Alpine Clip", newRating100: 80))
        XCTAssertTrue(undoNamed.message.contains("Alpine Clip"))
        XCTAssertTrue(undoNamed.message.contains("4★"))
        let undoUuid = try XCTUnwrap(host.formatUndoSummary(actionKey: "work.rate", workTitle: rawUuid, newRating100: 100))
        XCTAssertFalse(undoUuid.message.contains(rawUuid), "Rust undo summary must sanitize raw UUID titles")

        let conflict = try XCTUnwrap(host.formatConflictSummary(entityTitle: rawUuid, reason: "version_mismatch"))
        XCTAssertFalse(conflict.title.contains(rawUuid))
        XCTAssertFalse(conflict.message.contains(rawUuid))

        // 3. Quick Filter chips & Save-As mount-stripping ViewSpec builder
        let chips = host.quickFilterChips(for: .works)
        XCTAssertTrue(chips.contains(where: { $0.id == "unrated" }))
        XCTAssertTrue(chips.contains(where: { $0.id == "rated_4_plus" }))
        XCTAssertTrue(chips.contains(where: { $0.id == "videos_only" }))

        let baseSpec = ViewSpec(
            name: "All Works",
            source: .works,
            presentation: ViewPresentation(layout: .list)
        )
        let saveAsSpec = try XCTUnwrap(host.applyQuickFilters(
            baseSpec: baseSpec,
            activeChipIds: ["rated_4_plus", "videos_only"],
            saveAsTitle: "Saved Top Videos"
        ))
        XCTAssertEqual(saveAsSpec.name, "Saved Top Videos")
        XCTAssertNil(saveAsSpec.mount)
        XCTAssertEqual(saveAsSpec.query.predicate?.flattenedClauses.count, 2)

        // 4. MediaStage media-kind adaptive controls (Video / Still Image / Comic)
        let videoControls = host.mediaStageControls(for: .video, isFullscreen: false, canRate: true)
        XCTAssertTrue(videoControls.showPlaybackTransport)
        XCTAssertTrue(videoControls.showTimelineScrubber)
        XCTAssertTrue(videoControls.showAudioControls)
        XCTAssertFalse(videoControls.showStillZoomControls)
        XCTAssertFalse(videoControls.showComicPageControls)
        XCTAssertTrue(videoControls.showTopRatingStars)
        XCTAssertNotNil(videoControls.hudAutoHideMs)

        let imageControls = host.mediaStageControls(for: .image, isFullscreen: false, canRate: true)
        XCTAssertFalse(imageControls.showPlaybackTransport)
        XCTAssertFalse(imageControls.showTimelineScrubber)
        XCTAssertFalse(imageControls.showAudioControls)
        XCTAssertTrue(imageControls.showStillZoomControls)
        XCTAssertFalse(imageControls.showComicPageControls)

        let comicControls = host.mediaStageControls(for: .comic, isFullscreen: false, canRate: true)
        XCTAssertFalse(comicControls.showPlaybackTransport)
        XCTAssertTrue(comicControls.showComicPageControls)

        // 5. Frozen rating target repeat-click clear
        let frozenClear = try host.freezeRatingTarget(RatingTargetFreezeRequest(
            workId: "w-rust-1",
            bindingId: nil,
            expectedVersion: [ItemPeerVersion(peerId: "1", counter: 1)],
            previousRating100: 80,
            workTitle: "Alpine Clip",
            input: .stars(stars: 4),
            toggleClearOnSameStar: true,
            activeFilterMayExclude: false,
            canWriteRating: true,
            readOnlyCeiling: false,
            ratingLocked: false
        )).get()
        XCTAssertNil(frozenClear.targetRating100, "Clicking already-active 4★ must freeze to clear (nil)")
        XCTAssertEqual(frozenClear.effectiveInput, .clear)

        // 6. Command Palette fuzzy filtering + read-only capability gating
        let roCtx = CommandPaletteContext(
            capabilities: Capabilities(localLibrary: true, localManagement: false, remoteMedia: false, remoteManagement: false, searchReady: true),
            readOnlyCeiling: true,
            views: [CommandPaletteViewItem(viewId: "recent_imports", title: "Recent Imports")],
            tabs: [],
            activeQuickFilterIds: [],
            activeViewSource: .works,
            inspectorOpen: false,
            canSplitPane: true,
            canClosePane: false,
            canCloseActiveTab: false,
            hasUndoAvailable: true,
            hasSelectedRateableWork: true,
            selectedWorkTitle: "Clip 1",
            canEditActiveView: true
        )
        let inspMatches = host.buildCommandPalette(context: roCtx, query: "inspector")
        XCTAssertTrue(inspMatches.contains(where: { $0.id == "layout:toggle_inspector" && $0.enabled && $0.shortcutHint == "⌘I" }))
        let allRoEntries = host.buildCommandPalette(context: roCtx, query: "")
        if let rate4 = allRoEntries.first(where: { $0.id == "rating:stars_4" }) {
            XCTAssertFalse(rate4.enabled, "Real Rust command palette must disable rating under read-only ceiling")
        }

        let report = await host.closeAll()
        XCTAssertTrue(report.clean, "Real Rust presentation host close failed: \(report.errors)")
    }

    // MARK: - RF-Mac Pi-Review Regressions (P0-01, P1-01, P1-05, P1-07, P1-10, P1-12)

    /// P0-01: Two distinct libraries sharing identical `workspaceId` and `storeDir` MUST derive
    /// distinct canonical client-state & workspace SQLite DB paths and NEVER cross-hydrate.
    func testP001DistinctLibrariesSharingWorkspaceIdHaveIsolatedDbPathsAndCannotCrossHydrate() async throws {
        let base = try makeTempDir("p001-iso")
        let rootA = base.appendingPathComponent("lib-a", isDirectory: true)
        let rootB = base.appendingPathComponent("lib-b", isDirectory: true)
        let sharedStoreDir = base.appendingPathComponent("shared-store", isDirectory: true)
        try FileManager.default.createDirectory(at: sharedStoreDir, withIntermediateDirectories: true)

        let sharedWorkspaceId = "shared-ws-p001"
        let libA = try await TroveLibrary.initializeLocal(root: rootA.path, workspaceId: sharedWorkspaceId)
        let libB = try await TroveLibrary.initializeLocal(root: rootB.path, workspaceId: sharedWorkspaceId)

        let cfgA = TroveLaunchConfiguration(
            workspaceId: sharedWorkspaceId,
            libraryRoot: rootA.path,
            storeDir: sharedStoreDir.path,
            nodeId: "node-p001-a"
        )
        let cfgB = TroveLaunchConfiguration(
            workspaceId: sharedWorkspaceId,
            libraryRoot: rootB.path,
            storeDir: sharedStoreDir.path,
            nodeId: "node-p001-b"
        )

        let cmdPathA = try cfgA.clientStateStorePath(for: libA)
        let cmdPathB = try cfgB.clientStateStorePath(for: libB)
        let wsPathA = try cfgA.workspaceStorePath(for: libA)
        let wsPathB = try cfgB.workspaceStorePath(for: libB)

        XCTAssertNotEqual(libA.canonicalClientStateScope(), libB.canonicalClientStateScope())
        XCTAssertNotEqual(cmdPathA, cmdPathB, "P0-01: distinct libraries sharing workspaceId must have distinct client-state DB paths")
        XCTAssertNotEqual(wsPathA, wsPathB, "P0-01: distinct libraries sharing workspaceId must have distinct workspace DB paths")
        XCTAssertFalse(wsPathA.hasSuffix("/workspace-\(sharedWorkspaceId).sqlite"))
        XCTAssertFalse(cmdPathA.hasSuffix("/commands-\(sharedWorkspaceId).sqlite"))

        _ = try await libA.close()
        _ = try await libB.close()

        // Open Library A via `UiHostController.openExisting`, create a unique tab & column prefs, then close.
        let hostA1 = try await UiHostController.openExisting(configuration: cfgA)
        _ = await hostA1.dispatchWorkspace(.addViewTab(
            tabId: "tab-only-lib-a",
            viewId: "recent_imports",
            title: "Only In Library A",
            layout: .list,
            select: true
        ))
        XCTAssertNotNil(hostA1.workspaceSnapshot?.tabs["tab-only-lib-a"])
        let customCols = [
            ListColumnSpec(fieldKey: "title", label: "Title", width: 315, minWidth: 120, sortable: true, compactPriority: 1),
        ]
        await hostA1.saveListColumnPreferences(
            from: ViewSnapshot(
                sessionId: "sess-p001-a",
                viewId: "recent_imports",
                title: "Recent Imports",
                listColumns: ListColumnsLayoutSnapshot(isCompact: false, showStickyHeader: true, availableWidth: 960, visibleColumns: customCols)
            ),
            forViewId: "recent_imports"
        )
        let closeA1 = await hostA1.closeAll()
        XCTAssertTrue(closeA1.clean, "hostA1 close failed: \(closeA1.errors)")

        // Open Library B sharing the EXACT same `storeDir` and `workspaceId` -> ZERO cross-hydration!
        let hostB = try await UiHostController.openExisting(configuration: cfgB)
        XCTAssertNil(hostB.workspaceSnapshot?.tabs["tab-only-lib-a"], "P0-01: Library B must NEVER hydrate Library A's workspace tabs")
        let prefsB = await hostB.loadListColumnPreferences(forViewId: "recent_imports")
        XCTAssertNil(prefsB, "P0-01: Library B must NEVER hydrate Library A's client-state column preferences")
        let closeB = await hostB.closeAll()
        XCTAssertTrue(closeB.clean, "hostB close failed: \(closeB.errors)")

        // Reopen Library A -> its own persisted tab & column preferences remain intact!
        let hostA2 = try await UiHostController.openExisting(configuration: cfgA)
        XCTAssertNotNil(hostA2.workspaceSnapshot?.tabs["tab-only-lib-a"], "P0-01: Library A must still restore its own isolated workspace DB")
        let prefsA2 = await hostA2.loadListColumnPreferences(forViewId: "recent_imports")
        XCTAssertEqual(prefsA2?.columns.first?.width, 315)
        let closeA2 = await hostA2.closeAll()
        XCTAssertTrue(closeA2.clean, "hostA2 close failed: \(closeA2.errors)")

        // Fail-closed Rust boundary check: passing Library A's DB path to Library B MUST fail!
        let reopenedLibB = try await TroveLibrary.openExisting(root: rootB.path, workspaceId: sharedWorkspaceId, location: .local)
        let leakedApp = try TroveUiApp.fromLibrary(library: reopenedLibB, nodeId: "node-p001-b", commandStorePath: cmdPathA)
        do {
            _ = try await leakedApp.loadListColumnPreferencesJson(viewKey: "recent_imports")
            XCTFail("P0-01: accessing Library A's client-state DB with Library B must fail closed")
        } catch UiFfiError.PermissionDenied {
            // Expected fail-closed scope mismatch error
        }
        _ = try await leakedApp.close()
        let appB = try TroveUiApp.fromLibrary(library: reopenedLibB, nodeId: "node-p001-b", commandStorePath: cmdPathB)
        do {
            let leakedCoord = try await appB.openCoordinator(persistedWorkspaceJson: nil, workspaceStorePath: wsPathA)
            _ = try await leakedCoord.close()
            XCTFail("P0-01: opening Library A's workspace DB with Library B must fail closed")
        } catch {
            // Expected fail-closed scope mismatch error
        }
        let appBClose = try await appB.close()
        XCTAssertTrue(appBClose.clean, "appB close failed: \(appBClose.errors)")
        _ = try await reopenedLibB.close()
    }

    /// P1-01: Reopening `ViewEditorViewController` with an unapplied Save-As checkpoint runs ONLY
    /// Rust's receipt-only reconciliation (creating 0 views) and requires explicit user retry!
    func testP101ViewEditorReopenUsesReceiptOnlyReconciliationAndRequiresExplicitRetry() async throws {
        let base = try makeTempDir("p101-saveas")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let cfg = TroveLaunchConfiguration(workspaceId: "ws-p101", libraryRoot: libRoot.path, storeDir: storeDir.path, nodeId: "node-p101")
        let host = try await UiHostController.initializeLocal(configuration: cfg)
        let app = try XCTUnwrap(host.uiApp)
        let journal = try app.openCommandJournal(storageDir: nil)
        let scopeId = app.saveAsLibraryIdentity()

        let pendingName = "P1-01 Unapplied Copy"
        let pendingSpec = ViewSpec(name: pendingName, source: .works, presentation: ViewPresentation(layout: .list))
        let saveKey = PendingSaveAsKey(workspaceId: "ws-p101", sourceItemId: "builtin:recent_imports")
        let saveCmd = PendingSaveAsCommand(
            commandId: "cmd-p101-unapplied-001",
            sourceItemId: nil,
            newName: pendingName,
            spec: pendingSpec,
            awaitingReconcile: true,
            reason: "timeout_before_reopen"
        )
        let ticketJson = try await journal.prepareSaveAsCheckpointJson(
            libraryIdentity: scopeId,
            token: "tok-p101",
            keyJson: try UiJson.encode(saveKey),
            commandJson: try UiJson.encode(saveCmd)
        )
        try await journal.commitSaveAsCheckpointJson(ticketJson: ticketJson)

        // Reopen ViewEditorViewController -> startDriverStreams triggers receipt-only reconcile ONLY!
        let editorDriver = try await app.openViewEditorDriver(existingViewId: "recent_imports", canPublishMounts: false)
        let editorVC = ViewEditorViewController(host: host, driver: editorDriver)
        editorVC.loadViewIfNeeded()

        // Wait until receipt-only reconcile reports confirmed_not_applied_awaiting_retry.
        let deadline = ContinuousClock.now + .seconds(5)
        while ContinuousClock.now < deadline {
            if editorVC.currentSnapshot?.pendingSaveAs?.reason == "confirmed_not_applied_awaiting_retry" {
                break
            }
            try await Task.sleep(for: .milliseconds(25))
        }
        XCTAssertEqual(
            editorVC.currentSnapshot?.pendingSaveAs?.reason,
            "confirmed_not_applied_awaiting_retry",
            "P1-01: reopen must settle receipt check into awaiting explicit user retry"
        )
        XCTAssertFalse(editorVC.pendingSaveAsBannerView.isHidden, "P1-01: unresolved pending Save-As banner must be visible")
        XCTAssertTrue(editorVC.retryPendingSaveAsButton.isEnabled, "P1-01: explicit retry button must be enabled when writable")

        let viewsBeforeRetry = try UiJson.decode(ViewListEnvelope.self, from: try await app.listViewsJson()).persisted
        XCTAssertFalse(
            viewsBeforeRetry.contains(where: { $0.spec.name == pendingName }),
            "P1-01: receipt-only reconcile on reopen MUST NEVER auto-create a view!"
        )

        // Explicit user-triggered retry creates strictly ONE view using the preserved command_id!
        let savedSignal = MainActorSignal()
        var savedRecord: ViewRecord?
        editorVC.onSavedAsNewView = { record, _ in
            savedRecord = record
            savedSignal.notify()
        }
        await editorVC.triggerRetryPendingSaveAs()
        try await savedSignal.waitUntil(timeoutSeconds: 5.0) { savedRecord != nil }

        let created = try XCTUnwrap(savedRecord)
        XCTAssertEqual(created.spec.name, pendingName)
        let viewsAfterRetry = try UiJson.decode(ViewListEnvelope.self, from: try await app.listViewsJson()).persisted
            .filter { $0.spec.name == pendingName }
        XCTAssertEqual(viewsAfterRetry.count, 1, "P1-01: explicit retry must create strictly one saved view")

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P1-01 host close failed: \(closeReport.errors)")
    }

    /// P1-05: Rust coordinator rejects host-submitted `tab_drained` / `all_sessions_drained`
    /// replies and owns drain settlement exclusively during tab close & coordinator shutdown.
    func testP105CoordinatorRejectsHostDrainCompletionsAndOwnsDrainSettlement() async throws {
        let base = try makeTempDir("p105-drain")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let cfg = TroveLaunchConfiguration(workspaceId: "ws-p105", libraryRoot: libRoot.path, storeDir: storeDir.path, nodeId: "node-p105")
        let host = try await UiHostController.initializeLocal(configuration: cfg)
        let coord = try XCTUnwrap(host.coordinatorDriver as? TroveUiCoordinatorHandle)

        let dummyTask = UiTaskRef(
            instanceId: coord.workspaceInstanceId(),
            sessionId: "workspace",
            generation: 1,
            taskId: 1
        )
        do {
            _ = try await coord.completeWorkspaceWorkJson(
                task: dummyTask,
                replyJson: #"{"kind":"tab_drained","tab_id":"tab-fake"}"#
            )
            XCTFail("P1-05: host must be rejected when submitting tab_drained")
        } catch UiFfiError.PermissionDenied {
            // Expected fail-closed rejection
        }

        do {
            _ = try await coord.completeWorkspaceWorkTwoPhaseJson(
                task: dummyTask,
                replyJson: #"{"kind":"all_sessions_drained"}"#
            )
            XCTFail("P1-05: host must be rejected when submitting all_sessions_drained")
        } catch UiFfiError.PermissionDenied {
            // Expected fail-closed rejection
        }

        XCTAssertThrowsError(
            try WorkspaceCompletion(.drainTabResources(tabId: "t", paneIds: [], viewSessionIds: [], mediaPaneIds: []), error: nil)
        )
        XCTAssertThrowsError(
            try WorkspaceCompletion(.drainAllSessions(paneIds: [], viewSessionIds: [], mediaPaneIds: []), error: nil)
        )

        // Open and close a real unpinned tab, then shut down cleanly without fabricated replies.
        _ = await host.dispatchWorkspace(.addViewTab(
            tabId: "tab-p105-ephemeral",
            viewId: "recent_imports",
            title: "Ephemeral",
            layout: .list,
            select: true
        ))
        _ = await host.dispatchWorkspace(.closeTab(tabId: "tab-p105-ephemeral"))
        XCTAssertNil(host.workspaceSnapshot?.tabs["tab-p105-ephemeral"])
        XCTAssertNil(host.lastErrorMessage, "P1-05: tab close drain must not record host completion errors")

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P1-05 host close failed: \(closeReport.errors)")
    }

    /// P1-07: `activeMediaForInstance` enforces BOTH `expectedInstanceId` AND `expectedMediaGeneration`.
    func testP107ActiveMediaForInstanceEnforcesInstanceIdAndMediaGeneration() async throws {
        let base = try makeTempDir("p107-media-gen")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let cfg = TroveLaunchConfiguration(workspaceId: "ws-p107", libraryRoot: libRoot.path, storeDir: storeDir.path, nodeId: "node-p107")
        let host = try await UiHostController.initializeLocal(configuration: cfg)
        let coord = try XCTUnwrap(host.coordinatorDriver as? TroveUiCoordinatorHandle)

        let ws = try XCTUnwrap(host.workspaceSnapshot)
        let activeTab = try XCTUnwrap(ws.tabs[ws.activeTabId])
        let viewPaneId = try XCTUnwrap(activeTab.root.collectPanes().first(where: { $0.viewState != nil })?.paneId)
        let target = MediaOpenTarget(
            sessionId: "sess-p107",
            queryGeneration: 1,
            rowId: "row-p107",
            title: "Missing File",
            workId: nil,
            artifactId: nil,
            bindingId: nil,
            fileId: "file-p107",
            expectedHash: String(repeating: "b", count: 64),
            expectedSize: 1024,
            aliasOccurrence: nil,
            mediaKind: .image
        )
        let mediaPaneIdOpt = try await coord.openMediaFromViewJson(
            tabId: ws.activeTabId,
            viewPaneId: viewPaneId,
            targetJson: try UiJson.encode(target)
        )
        let mediaPaneId = try XCTUnwrap(mediaPaneIdOpt)
        _ = await host.reconcileCoordinatorPanes()

        let realInstanceId = try coord.mediaStageInstanceId(paneId: mediaPaneId)
        let stageSnap = try UiJson.decode(MediaStageSnapshot.self, from: try coord.mediaStageSnapshotEnvelope(paneId: mediaPaneId).json)

        // Stale instance ID must throw FailedPrecondition.
        XCTAssertThrowsError(
            try coord.activeMediaForInstance(
                paneId: mediaPaneId,
                expectedInstanceId: "stale-instance-id",
                expectedMediaGeneration: stageSnap.mediaGeneration
            )
        )
        // Mismatched media generation returns nil cleanly.
        let mismatched = try coord.activeMediaForInstance(
            paneId: mediaPaneId,
            expectedInstanceId: realInstanceId,
            expectedMediaGeneration: stageSnap.mediaGeneration + 42
        )
        XCTAssertNil(mismatched, "P1-07: mismatched expectedMediaGeneration must return nil")
        XCTAssertNil(
            host.activeMediaHandle(for: mediaPaneId, expectedMediaGeneration: stageSnap.mediaGeneration + 42),
            "P1-07: UiHostController.activeMediaHandle must not fall back to unchecked activeMediaForPane"
        )

        let closeReport = await host.closeAll()
        XCTAssertTrue(closeReport.clean, "P1-07 host close failed: \(closeReport.errors)")
    }

    /// P1-10: `TroveUiApp.unsettledManagementTasksJson()` returns full 4-tuple `UiTaskRef` items and
    /// `acknowledgeRetainedManagementCancellation(task:)` validates all 4 tuple fields strictly.
    func testP110RetainedManagementCancellationRequiresFullFourTupleUiTaskRef() async throws {
        let base = try makeTempDir("p110-retained")
        let libRoot = base.appendingPathComponent("library", isDirectory: true)
        let storeDir = base.appendingPathComponent("store", isDirectory: true)
        try FileManager.default.createDirectory(at: storeDir, withIntermediateDirectories: true)

        let (lib, app) = try await openLocalApp(root: libRoot, storeDir: storeDir, workspaceId: "ws-p110")
        _ = try await app.setManagementAuthorization(
            localManagement: true,
            remoteManagement: true,
            managementNodeId: "node-p110"
        )

        // Claim a host-claim management task and drop the handle WITHOUT settling it so ChildRegistry retains it.
        let claimedRef: PendingWorkTaskRef = try await {
            let mgmt = try app.openPortableManagement(managementNodeId: "node-p110")
            let subscribeIntent = RouteOpsIntent.subscribeRouteFeed(
                subscriptionId: "feed-p110",
                url: "https://routes.example.invalid/p110?token=secret-p110",
                firstPort: 12100,
                fetchRoute: .direct
            )
            _ = try await mgmt.dispatchRoutesJson(intentJson: try UiJson.encode(subscribeIntent))
            let claimed = try UiJson.decode([ClaimedManagementTask].self, from: try mgmt.claimReadyJson(domain: "routes"))
            let first = try XCTUnwrap(claimed.first)
            XCTAssertEqual(first.task.instanceId, mgmt.managementInstanceId())
            XCTAssertEqual(first.task.sessionId, "routes")
            return first.task
        }()

        let unsettled = try UiJson.decode([PendingWorkTaskRef].self, from: try app.unsettledManagementTasksJson())
        XCTAssertTrue(
            unsettled.contains(claimedRef),
            "P1-10: unsettledManagementTasksJson must expose exact 4-tuple PendingWorkTaskRef"
        )

        // Mismatched instance_id / session_id / generation / task_id MUST NOT acknowledge the retained task!
        let wrongInstance = UiTaskRef(
            instanceId: "wrong-instance",
            sessionId: claimedRef.sessionId,
            generation: claimedRef.generation,
            taskId: claimedRef.taskId
        )
        XCTAssertFalse((try? app.acknowledgeRetainedManagementCancellation(task: wrongInstance)) ?? false)

        let wrongSession = UiTaskRef(
            instanceId: claimedRef.instanceId,
            sessionId: "subscriptions",
            generation: claimedRef.generation,
            taskId: claimedRef.taskId
        )
        XCTAssertFalse((try? app.acknowledgeRetainedManagementCancellation(task: wrongSession)) ?? false)

        let wrongGen = UiTaskRef(
            instanceId: claimedRef.instanceId,
            sessionId: claimedRef.sessionId,
            generation: claimedRef.generation + 99,
            taskId: claimedRef.taskId
        )
        XCTAssertFalse((try? app.acknowledgeRetainedManagementCancellation(task: wrongGen)) ?? false)

        let wrongTask = UiTaskRef(
            instanceId: claimedRef.instanceId,
            sessionId: claimedRef.sessionId,
            generation: claimedRef.generation,
            taskId: claimedRef.taskId + 99
        )
        XCTAssertFalse((try? app.acknowledgeRetainedManagementCancellation(task: wrongTask)) ?? false)

        // Exact 4-tuple acknowledgement succeeds and drains cleanly!
        let acked = try app.acknowledgeRetainedManagementCancellation(task: claimedRef.native)
        XCTAssertTrue(acked, "P1-10: exact 4-tuple UiTaskRef must acknowledge retained management cancellation")

        let remaining = try UiJson.decode([PendingWorkTaskRef].self, from: try app.unsettledManagementTasksJson())
        XCTAssertFalse(remaining.contains(claimedRef))

        let appClose = try await app.close()
        XCTAssertTrue(appClose.clean, "P1-10 app close failed: \(appClose.errors)")
        _ = try await lib.close()
    }

    /// P1-12: Subscription & Activity concurrency revisions round-trip losslessly as canonical
    /// decimal `U64String` JSON strings (preserving precision above 2^53).
    func testP112SubscriptionAndActivityRevisionsUseLosslessU64StringWireEncoding() throws {
        let largeRev: UInt64 = 9_007_199_254_740_993 // 2^53 + 1
        let draftBaseRev: UInt64 = 9_007_199_254_740_995
        let serverRev: UInt64 = 9_007_199_254_740_997

        let draft = SubscriptionDraft(
            kind: .publicIdentity,
            title: "Precision Check",
            externalId: ExternalId(namespace: "creator", value: "id-1"),
            sourceProvider: "provider.test",
            config: SubscriptionConfig(enabled: true, intervalSecs: 3600, executionNodeId: "local")
        )
        let subRow = SubscriptionRowState(
            subscriptionId: "sub-p112",
            revision: largeRev,
            draft: draft,
            draftDirty: true,
            draftBaseRevision: draftBaseRev,
            draftConflict: true,
            serverRevision: serverRev
        )
        let subJson = try UiJson.encode(subRow)
        let subObj = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(subJson.utf8)) as? [String: Any])
        XCTAssertEqual(subObj["revision"] as? String, String(largeRev))
        XCTAssertEqual(subObj["draft_base_revision"] as? String, String(draftBaseRev))
        XCTAssertEqual(subObj["server_revision"] as? String, String(serverRev))
        let decodedSub = try UiJson.decode(SubscriptionRowState.self, from: subJson)
        XCTAssertEqual(decodedSub.revision, largeRev)
        XCTAssertEqual(decodedSub.draftBaseRevision, draftBaseRev)
        XCTAssertEqual(decodedSub.serverRevision, serverRev)

        // Intents: UpdateSubscription, RunNow, WithdrawPendingRunNow encode `expected_revision` as U64String!
        let updateJson = try UiJson.encode(SubscriptionOpsIntent.updateSubscription(
            commandId: "cmd-1",
            providerId: "provider.test",
            subscriptionId: "sub-p112",
            expectedRevision: largeRev,
            config: draft.config
        ))
        let updateObj = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(updateJson.utf8)) as? [String: Any])
        XCTAssertEqual(updateObj["expected_revision"] as? String, String(largeRev))

        let runNowJson = try UiJson.encode(SubscriptionOpsIntent.runNow(
            requestId: "req-1",
            subscriptionId: "sub-p112",
            expectedRevision: draftBaseRev,
            deferExecution: false
        ))
        let runNowObj = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(runNowJson.utf8)) as? [String: Any])
        XCTAssertEqual(runNowObj["expected_revision"] as? String, String(draftBaseRev))

        let withdrawJson = try UiJson.encode(SubscriptionOpsIntent.withdrawPendingRunNow(
            subscriptionId: "sub-p112",
            requestId: "req-1",
            expectedRevision: serverRev
        ))
        let withdrawObj = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(withdrawJson.utf8)) as? [String: Any])
        XCTAssertEqual(withdrawObj["expected_revision"] as? String, String(serverRev))

        // JobRowState durable_revision encodes/decodes strictly as U64String!
        let jobRow = JobRowState(
            runCommandId: "run-p112",
            name: "Precision Job",
            durableRevision: serverRev
        )
        let jobJson = try UiJson.encode(jobRow)
        let jobObj = try XCTUnwrap(JSONSerialization.jsonObject(with: Data(jobJson.utf8)) as? [String: Any])
        XCTAssertEqual(jobObj["durable_revision"] as? String, String(serverRev))
        let decodedJob = try UiJson.decode(JobRowState.self, from: jobJson)
        XCTAssertEqual(decodedJob.durableRevision, serverRev)

        // Reject legacy JSON number encoding for durable_revision (strict U64String wire contract).
        let numericJobJson = jobJson.replacingOccurrences(of: "\"\(serverRev)\"", with: "\(serverRev)")
        XCTAssertThrowsError(try UiJson.decode(JobRowState.self, from: numericJobJson))
    }
}

@MainActor
private final class MainActorSignal {
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func notify() {
        let current = waiters
        waiters.removeAll()
        for waiter in current {
            waiter.resume()
        }
    }

    /// Defers wake-up to the next MainActor turn so sibling observers in the same
    /// notification fan-out complete updating view controllers before `predicate()` runs.
    func notifyAsync() {
        Task { @MainActor [weak self] in
            self?.notify()
        }
    }

    func waitUntil(
        timeoutSeconds: TimeInterval = 5.0,
        _ predicate: @MainActor () -> Bool
    ) async throws {
        if predicate() { return }
        let deadline = Date().addingTimeInterval(timeoutSeconds)
        while !predicate() {
            let remaining = deadline.timeIntervalSinceNow
            if remaining <= 0 {
                XCTFail("Timed out waiting for event-driven condition after \(timeoutSeconds)s")
                return
            }
            let timer = DispatchSource.makeTimerSource(queue: .main)
            timer.schedule(deadline: .now() + remaining)
            timer.setEventHandler { [weak self] in
                self?.notify()
            }
            timer.resume()
            await withCheckedContinuation { cont in
                if predicate() {
                    cont.resume()
                } else {
                    waiters.append(cont)
                }
            }
            timer.cancel()
        }
    }
}

private extension JSONValue {
    var objectValue: [String: JSONValue]? {
        if case let .object(dict) = self { return dict }
        return nil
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

private final class BusyThumbnailContractDriver: ReceiptContractDriver, @unchecked Sendable {
    struct State: ContractOwnerState {
        var revision: UInt64 = 1
        var receipts = ContractReceipts()
        var pendingWork: [PendingThumbnailWork] = []
        var visibleKeys: [ThumbnailKey] = []
        var readyLeases: [OutputLease] = []
        var returnBusy = false
        var busyRejectCount = 0
        var acceptedByTask: [HostTask: Int] = [:]
        var lastDecodedLeaseId: String?
        var outstanding: [HostTask] { pendingWork.map(\.identity) }
    }

    private let lock = NSLock()
    private var state = State()
    private let stateContinuations = LockedContinuations<UiSnapshotEnvelope>()
    private let factContinuations = LockedContinuations<UiFactEvent>()
    private let cursor = ContractEventCursor()
    private var _onEvent: (@Sendable () -> Void)?

    var instanceId: String { withOwner { $0.receipts.instanceId } }

    var onEvent: (@Sendable () -> Void)? {
        get { lock.lock(); defer { lock.unlock() }; return _onEvent }
        set { lock.lock(); defer { lock.unlock() }; _onEvent = newValue }
    }

    private func fireEvent() {
        let cb = onEvent
        cb?()
    }

    var busyRejectCount: Int { withOwner { $0.busyRejectCount } }
    var lastDecodedLeaseId: String? { withOwner { $0.lastDecodedLeaseId } }

    func acceptedCount(for task: HostTask) -> Int {
        withOwner { $0.acceptedByTask[task] ?? 0 }
    }

    func setReturnBusy(_ busy: Bool) {
        withOwner { $0.returnBusy = busy }
    }

    func withOwner<Result>(_ operation: (inout State) throws -> Result) rethrows -> Result {
        lock.lock()
        defer { lock.unlock() }
        return try operation(&state)
    }

    func makeSnapshot(s: State) throws -> UiSnapshotEnvelope {
        let budget = ResourceBudget(
            maxActivePlayers: 2, maxConcurrentDecodes: 4, maxVisibleOutputLeases: 16,
            maxDecodedPixelBytes: 64_000_000, maxCacheBytes: 128_000_000, cacheLowWatermarkBytes: 32_000_000
        )
        let visibleJson = try UiJson.encode(s.visibleKeys)
        let leasesJson = try UiJson.encode(s.readyLeases)
        let pendingJson = try UiJson.encode(s.pendingWork)
        let budgetJson = try UiJson.encode(budget)
        let json = """
        {"viewport_id":"pane-busy","generation":"1","budget":\(budgetJson),"active_players":0,"visible_keys":\(visibleJson),"prefetch_keys":[],"active_pane_ids":["pane-busy"],"ready_leases":\(leasesJson),"in_flight_visible":0,"in_flight_prefetch":0,"decoded_pixel_bytes":0,"cache_bytes":0,"cancelled_obsolete_count":0,"late_discarded_count":0,"closed":false,"pending_work":\(pendingJson)}
        """
        return contractEnvelope(
            instanceId: s.receipts.instanceId,
            revision: s.revision,
            generation: 1,
            json: json,
            pendingRevision: s.receipts.pendingRevision
        )
    }

    func publish(_ envelope: UiSnapshotEnvelope) {
        stateContinuations.yield(envelope)
    }

    func emitDeliveryGap() {
        factContinuations.yield(cursor.next(kind: "delivery_gap", json: "{}"))
    }

    @discardableResult
    func issueDecode(request: ThumbnailRequest) -> PendingThumbnailWork {
        let (task, env): (PendingThumbnailWork, UiSnapshotEnvelope) = withOwner { s in
            s.visibleKeys = [request.key]
            let work = s.receipts.issue(
                ThumbnailWork.decodeThumbnail(viewportId: "pane-busy", generation: 1, priority: .visible, request: request),
                generation: 1
            )
            s.pendingWork.append(work)
            s.revision += 1
            s.receipts.pendingRevision += 1
            return (work, try! makeSnapshot(s: s))
        }
        publish(env)
        return task
    }

    @discardableResult
    func issueRelease(leaseId: String, key: ThumbnailKey) -> PendingThumbnailWork {
        let (task, env): (PendingThumbnailWork, UiSnapshotEnvelope) = withOwner { s in
            let work = s.receipts.issue(ThumbnailWork.releaseLease(leaseId: leaseId, key: key), generation: 1)
            s.pendingWork.append(work)
            s.revision += 1
            s.receipts.pendingRevision += 1
            return (work, try! makeSnapshot(s: s))
        }
        publish(env)
        return task
    }

    func consume(_ task: HostTask, reply: [String: Any], state: inout State) throws -> Bool {
        guard let idx = state.pendingWork.firstIndex(where: { $0.identity == task }),
              let kind = reply["kind"] as? String else { return false }
        let work = state.pendingWork[idx].work
        switch (work, kind) {
        case let (.decodeThumbnail(_, gen, _, req), "decoded"):
            let leaseId = (reply["lease_id"] as? String) ?? UUID().uuidString
            state.lastDecodedLeaseId = leaseId
            state.readyLeases.append(OutputLease(leaseId: leaseId, key: req.key, decodedBytes: 64, generation: gen))
        case let (.releaseLease(leaseId, _), "lease_released"):
            state.readyLeases.removeAll { $0.leaseId == leaseId }
        case (.evictCacheEntry, "cache_evicted"):
            break
        default:
            return false
        }
        state.pendingWork.remove(at: idx)
        state.acceptedByTask[task, default: 0] += 1
        return true
    }

    func completeThumbnailDecisionJson(task: UiTaskRef, replyJson: String) async throws -> String {
        let busyEnv: UiSnapshotEnvelope? = try withOwner { s in
            guard s.returnBusy else { return nil }
            s.busyRejectCount += 1
            return try makeSnapshot(s: s)
        }
        if let busyEnv {
            fireEvent()
            return try contractDecisionJson(from: busyEnv, admission: "busy")
        }
        let replyObj = (try? JSONSerialization.jsonObject(with: Data(replyJson.utf8)) as? [String: Any]) ?? [:]
        let kind = replyObj["kind"] as? String ?? ""
        let requiresTwoPhase = kind == "lease_released" || kind == "cache_evicted"
        let result = try await completeWorkJson(task: task, replyJson: replyJson)
        if !requiresTwoPhase && (result.disposition == .accepted || result.disposition == .duplicate) {
            _ = try acknowledgeWork(task: task)
        }
        fireEvent()
        let admission: String
        switch result.disposition {
        case .accepted, .duplicate: admission = "applied"
        case .busy: admission = "busy"
        case .invalidReply: admission = "invalid_reply"
        default: admission = "stale"
        }
        return try contractDecisionJson(from: result.state.snapshot, admission: admission)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try withOwner { try makeSnapshot(s: $0) }
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: stateContinuations.makeStream(),
            facts: factContinuations.makeStream()
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        try snapshot()
    }

    func close() async throws -> UiCloseReport {
        stateContinuations.finishAll()
        factContinuations.finishAll()
        let leftover = withOwner { !$0.pendingWork.isEmpty || !$0.receipts.accepted.isEmpty }
        return UiCloseReport(clean: !leftover, errors: leftover ? ["unsettled thumbnail work"] : [])
    }
}

private final class ReviewFixMockWorkspaceDriver: NoHostRequests, @unchecked Sendable {
    private let lock = NSLock()
    let instanceId = UUID().uuidString
    private var revision: UInt64 = 1
    private var snap: WorkspaceSnapshot

    init(paneId: String = "pane-1") {
        self.snap = WorkspaceSnapshot(
            workspaceId: "ws-mock",
            activeTabId: "tab-1",
            activeFixedEntry: nil,
            focusedPaneId: paneId,
            activeAudioPaneId: nil,
            iconOnlyTabs: [],
            normalTabs: ["tab-1"],
            unpinnedTabs: [],
            fixedBottom: [],
            tabs: [
                "tab-1": WorkspaceTab(
                    tabId: "tab-1",
                    title: "Main",
                    pinState: .normal,
                    kind: .independent(viewId: "recent_imports"),
                    root: .leaf(Pane(
                        paneId: paneId,
                        kind: .view(ViewPaneState(
                            sessionId: "sess-1",
                            context: ViewPaneContext(viewId: "recent_imports", layout: .list)
                        ))
                    ))
                ),
            ],
            closed: false
        )
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        lock.lock()
        defer { lock.unlock() }
        return contractEnvelope(instanceId: instanceId, revision: revision, generation: 1, json: try workspaceContractJson(snap))
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        try lock.withLock {
            revision += 1
            return contractEnvelope(instanceId: instanceId, revision: revision, generation: 1, json: try workspaceContractJson(snap))
        }
    }

    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

private final class ReviewFixMockConnectionDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString

    func snapshot() throws -> UiSnapshotEnvelope {
        let snap = ConnectionSnapshot(
            nodeId: "node-mock",
            workspaceId: "ws-mock",
            routeGeneration: 1,
            phase: .connected,
            capabilities: Capabilities(localLibrary: true, localManagement: true, remoteMedia: false, remoteManagement: false, searchReady: true),
            capabilityCeiling: Capabilities(localLibrary: true, localManagement: true, remoteMedia: false, remoteManagement: false, searchReady: true),
            remoteConfirmedWatermark: nil,
            syncCommits: [:],
            reconcilingCommands: [],
            lastError: nil,
            closed: false
        )
        return contractEnvelope(instanceId: instanceId, revision: 1, generation: 1, json: try UiJson.encode(snap))
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

private final class ReviewFixMockActionCenterDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let lock = NSLock()
    private var revision: UInt64 = 1
    private var latestUndo: UndoToken?
    private var _lastDispatchedIntentJson: String?
    private let stateContinuations = LockedContinuations<UiSnapshotEnvelope>()

    var lastDispatchedIntentJson: String? {
        lock.lock()
        defer { lock.unlock() }
        return _lastDispatchedIntentJson
    }

    func publishLatestUndo(_ token: UndoToken?) {
        let env: UiSnapshotEnvelope = lock.withLock {
            latestUndo = token
            revision += 1
            let snap = ActionCenterSnapshot(
                commands: [:],
                unresolvedCount: 0,
                latestUndo: latestUndo,
                closed: false
            )
            return contractEnvelope(instanceId: instanceId, revision: revision, generation: 1, json: try! UiJson.encode(snap))
        }
        stateContinuations.yield(env)
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try lock.withLock {
            let snap = ActionCenterSnapshot(
                commands: [:],
                unresolvedCount: 0,
                latestUndo: latestUndo,
                closed: false
            )
            return contractEnvelope(instanceId: instanceId, revision: revision, generation: 1, json: try UiJson.encode(snap))
        }
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: stateContinuations.makeStream(),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let env = try lock.withLock {
            _lastDispatchedIntentJson = intentJson
            revision += 1
            let snap = ActionCenterSnapshot(
                commands: [:],
                unresolvedCount: 0,
                latestUndo: latestUndo,
                closed: false
            )
            return contractEnvelope(instanceId: instanceId, revision: revision, generation: 1, json: try UiJson.encode(snap))
        }
        stateContinuations.yield(env)
        return env
    }

    func close() async throws -> UiCloseReport {
        stateContinuations.finishAll()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ReviewFixMockInspectorDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let lock = NSLock()
    private var revision: UInt64 = 1
    private var _activeUndoToken: UndoToken?
    private var _consumedCommandIds: [String] = []
    private var _nextPreparedWrite: (
        targetId: String,
        bindingId: String?,
        expectedVersion: [ItemPeerVersion],
        previousRating100: Int64?,
        stars: UInt8
    )?
    private let stateContinuations = LockedContinuations<UiSnapshotEnvelope>()

    var activeUndoToken: UndoToken? {
        lock.lock()
        defer { lock.unlock() }
        return _activeUndoToken
    }

    var consumedCommandIds: [String] {
        lock.lock()
        defer { lock.unlock() }
        return _consumedCommandIds
    }

    var nextPreparedWrite: (
        targetId: String,
        bindingId: String?,
        expectedVersion: [ItemPeerVersion],
        previousRating100: Int64?,
        stars: UInt8
    )? {
        get { lock.lock(); defer { lock.unlock() }; return _nextPreparedWrite }
        set { lock.lock(); defer { lock.unlock() }; _nextPreparedWrite = newValue }
    }

    private func makeSnapshotLocked() throws -> UiSnapshotEnvelope {
        let snap = InspectorSnapshot(
            generation: 1,
            phase: .ready,
            activeUndoToken: _activeUndoToken,
            consumedUndoCommandIds: _consumedCommandIds
        )
        return contractEnvelope(
            instanceId: instanceId,
            revision: revision,
            generation: 1,
            json: try UiJson.encode(snap)
        )
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        lock.lock()
        defer { lock.unlock() }
        return try makeSnapshotLocked()
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: stateContinuations.makeStream(),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func dispatchJson(intentJson: String) async throws -> (envelope: UiSnapshotEnvelope, preparedRateIntentJson: String?) {
        let obj = (try? JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any]) ?? [:]
        let kind = obj["kind"] as? String ?? ""
        var rateIntentJson: String?
        let env: UiSnapshotEnvelope = try {
            lock.lock()
            defer { lock.unlock() }
            switch kind {
            case "offer_undo_token":
                if let tokObj = obj["token"],
                   let data = try? JSONSerialization.data(withJSONObject: tokObj),
                   let token = try? JSONDecoder().decode(UndoToken.self, from: data),
                   !_consumedCommandIds.contains(token.originalCommandId)
                {
                    _activeUndoToken = token
                }
            case "mark_undo_consumed":
                if let origId = obj["original_command_id"] as? String {
                    if !_consumedCommandIds.contains(origId) {
                        _consumedCommandIds.append(origId)
                    }
                    if _activeUndoToken?.originalCommandId == origId {
                        _activeUndoToken = nil
                    }
                }
            case "prepare_write_action":
                if let prepared = _nextPreparedWrite {
                    let rateIntent = ActionIntent.rateWork(
                        commandId: UUIDv7.generate(),
                        workId: prepared.targetId,
                        bindingId: prepared.bindingId,
                        expectedVersion: prepared.expectedVersion,
                        previousRating100: prepared.previousRating100,
                        input: .stars(stars: prepared.stars),
                        activeFilterMayExclude: false
                    )
                    rateIntentJson = try UiJson.encode(rateIntent)
                }
            default:
                break
            }
            revision += 1
            return try makeSnapshotLocked()
        }()
        stateContinuations.yield(env)
        return (env, rateIntentJson)
    }

    func close() async throws -> UiCloseReport {
        stateContinuations.finishAll()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class ReviewFixContractCoordinator: ContractCoordinatorStub, @unchecked Sendable {
    private let paneId: String
    private let workspace: ReviewFixMockWorkspaceDriver
    private let connection = ReviewFixMockConnectionDriver()
    private let actionCenter: ReviewFixMockActionCenterDriver
    private let thumbnails: BusyThumbnailContractDriver
    private let inspector: ReviewFixMockInspectorDriver
    private let staleRatingContext: (workId: String, staleRating100: Int64, staleBindingId: String)?
    private let counter = LockedCounter()
    private let viewInstanceId = UUID().uuidString

    init(
        paneId: String = "pane-1",
        actionCenter: ReviewFixMockActionCenterDriver = ReviewFixMockActionCenterDriver(),
        thumbnails: BusyThumbnailContractDriver = BusyThumbnailContractDriver(),
        inspector: ReviewFixMockInspectorDriver = ReviewFixMockInspectorDriver(),
        staleRatingContext: (workId: String, staleRating100: Int64, staleBindingId: String)? = nil
    ) {
        self.paneId = paneId
        self.workspace = ReviewFixMockWorkspaceDriver(paneId: paneId)
        self.actionCenter = actionCenter
        self.thumbnails = thumbnails
        self.inspector = inspector
        self.staleRatingContext = staleRatingContext
    }

    var resolveCalls: Int { counter.value }

    func workspaceInstanceId() -> String { workspace.instanceId }
    func connectionInstanceId() -> String { connection.instanceId }
    func actionCenterInstanceId() -> String { actionCenter.instanceId }
    func thumbnailsInstanceId() -> String { thumbnails.instanceId }
    func viewPaneInstanceId(paneId: String) throws -> String { viewInstanceId }
    func inspectorPaneInstanceId(paneId: String) throws -> String { inspector.instanceId }

    func workspaceSnapshotEnvelope() throws -> UiSnapshotEnvelope { try workspace.snapshot() }
    func connectionSnapshotEnvelope() throws -> UiSnapshotEnvelope { try connection.snapshot() }
    func actionCenterSnapshotEnvelope() throws -> UiSnapshotEnvelope { try actionCenter.snapshot() }
    func thumbnailsSnapshotEnvelope() throws -> UiSnapshotEnvelope { try thumbnails.snapshot() }
    func viewSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope {
        let snap = ViewSnapshot(sessionId: "sess-1", viewId: "recent_imports", title: "Recent Imports")
        return contractEnvelope(instanceId: viewInstanceId, revision: 1, generation: 1, json: try UiJson.encode(snap))
    }
    func inspectorSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try inspector.snapshot() }

    func observeWorkspaceStream() throws -> any UiObservedStreamDriver { try workspace.observe() }
    func observeConnectionStream() throws -> any UiObservedStreamDriver { try connection.observe() }
    func observeActionCenterStream() throws -> any UiObservedStreamDriver { try actionCenter.observe() }
    func observeThumbnailsStream() throws -> any UiObservedStreamDriver { try thumbnails.observe() }
    func observeInspectorStream(paneId: String) throws -> any UiObservedStreamDriver { try inspector.observe() }

    func dispatchWorkspaceJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await workspace.dispatchJson(intentJson: intentJson))
    }
    func dispatchConnectionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await connection.dispatchJson(intentJson: intentJson))
    }
    func dispatchActionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await actionCenter.dispatchJson(intentJson: intentJson))
    }
    func dispatchThumbnailsJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await thumbnails.dispatchJson(intentJson: intentJson))
    }
    func dispatchInspectorJson(paneId: String, intentJson: String) async throws -> String {
        let (env, rateIntentJson) = try await inspector.dispatchJson(intentJson: intentJson)
        if let rateIntentJson {
            _ = try await actionCenter.dispatchJson(intentJson: rateIntentJson)
        }
        return try contractDecisionJson(from: env)
    }

    func thumbnailsPendingWorkJson() throws -> String { try thumbnails.pendingWorkJson() }
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        try await thumbnails.completeThumbnailDecisionJson(task: task, replyJson: replyJson)
    }
    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool {
        try thumbnails.acknowledgeWork(task: task)
    }
    func thumbnailsWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition {
        try thumbnails.workDisposition(task: task)
    }
    func reconcileThumbnailsWork() async throws -> UiWorkState {
        try await thumbnails.reconcileWork()
    }

    func resolveWorkRatingContextJson(workId: String) throws -> String? {
        counter.increment()
        guard let stale = staleRatingContext, workId == stale.workId else { return nil }
        let ctx = WorkRatingContext(
            workId: workId,
            expectedVersion: [ItemPeerVersion(peerId: "9", counter: 99)],
            previousRating100: stale.staleRating100,
            bindingId: stale.staleBindingId
        )
        return try UiJson.encode(ctx)
    }

    func revokeScopedSource(sourceLabel: String) throws -> UInt32 { 0 }

    func close() async throws -> UiCloseReport {
        var errors: [String] = []
        for report in [
            try await inspector.close(),
            try await thumbnails.close(),
            try await actionCenter.close(),
            try await workspace.close(),
            try await connection.close(),
        ] where !report.clean {
            errors.append(contentsOf: report.errors)
        }
        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }
}

private final class ReviewFixMockAppDriver: UiAppDriver, @unchecked Sendable {
    private let coordinator: ReviewFixContractCoordinator
    private let lock = NSLock()
    private var _capturedCoordinatorStorePath: String?

    var capturedCoordinatorStorePath: String? { lock.lock(); defer { lock.unlock() }; return _capturedCoordinatorStorePath }

    init(
        paneId: String = "pane-1",
        actionCenter: ReviewFixMockActionCenterDriver = ReviewFixMockActionCenterDriver(),
        thumbnails: BusyThumbnailContractDriver = BusyThumbnailContractDriver(),
        inspector: ReviewFixMockInspectorDriver = ReviewFixMockInspectorDriver()
    ) {
        self.coordinator = ReviewFixContractCoordinator(
            paneId: paneId,
            actionCenter: actionCenter,
            thumbnails: thumbnails,
            inspector: inspector
        )
    }

    init(coordinator: ReviewFixContractCoordinator) {
        self.coordinator = coordinator
    }

    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) async throws -> any UiCoordinatorDriver {
        lock.withLock { _capturedCoordinatorStorePath = workspaceStorePath }
        return coordinator
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        throw UiError(code: .unsupported, message: "unused")
    }

    func targetStatusJson() throws -> String {
        #"{"library_identity":"lib-mock","workspace_id":"ws-mock","node_id":"node-mock","is_remote":false,"read_only":false}"#
    }

    func listViewsJson() async throws -> String { #"{"builtin":[],"persisted":[]}"# }
    func searchReadinessJson() async throws -> String { #"{"phase":"ready"}"# }
    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

private final class LockedContinuations<T: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var continuations: [UUID: AsyncStream<T>.Continuation] = [:]

    func makeStream() -> UniFfiStream<T> {
        let id = UUID()
        let stream = AsyncStream<T> { cont in
            lock.lock()
            continuations[id] = cont
            lock.unlock()
            cont.onTermination = { [weak self] _ in
                self?.lock.lock()
                self?.continuations.removeValue(forKey: id)
                self?.lock.unlock()
            }
        }
        return UniFfiStream(stream)
    }

    func yield(_ value: T) {
        let list: [AsyncStream<T>.Continuation] = {
            lock.lock()
            defer { lock.unlock() }
            return Array(continuations.values)
        }()
        for c in list { c.yield(value) }
    }

    func finishAll() {
        let list: [AsyncStream<T>.Continuation] = {
            lock.lock()
            defer { lock.unlock() }
            let vals = Array(continuations.values)
            continuations.removeAll()
            return vals
        }()
        for c in list { c.finish() }
    }
}
