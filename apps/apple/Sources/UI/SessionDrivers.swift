import Darwin
import Foundation
import TroveFfiApple

/// Thin Sendable protocol abstractions over `TroveFfiApple`'s UniFFI UI session classes.
/// Production code always passes real `TroveUiApp` / `TroveUi*` handles; tests may also
/// inject deterministic in-memory Rust-contract drivers when no provisioned DB is present.

extension HostTask {
    var native: UiTaskRef {
        UiTaskRef(sessionId: sessionId, generation: generation, taskId: taskId)
    }
}

protocol UiWorkDriver: AnyObject, Sendable {
    func pendingWorkJson() throws -> String
    func completeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult
    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileWork() async throws -> UiWorkState
    func acknowledgeWork(task: UiTaskRef) throws -> Bool
}

extension UiWorkDriver {
    /// Retry only a lost delivery of this exact result. Never repeat the native operation.
    func submit(_ identity: HostTask, json: String) async throws -> UiWorkResult {
        let result: UiWorkResult
        do {
            result = try await completeWorkJson(task: identity.native, replyJson: json)
        } catch {
            switch try workDisposition(task: identity.native) {
            case .accepted:
                result = UiWorkResult(disposition: .accepted, state: try await reconcileWork())
            case .retired:
                result = UiWorkResult(disposition: .retired, state: try await reconcileWork())
            case .outstanding:
                result = try await completeWorkJson(task: identity.native, replyJson: json)
            default:
                throw error
            }
        }
        switch result.disposition {
        case .accepted, .duplicate, .retired:
            return result
        case .busy:
            throw UiError(code: .resourceExhausted, message: "Too many unacknowledged work receipts")
        default:
            throw UiError(code: .failedPrecondition, message: "Host result did not match its active request")
        }
    }
}

protocol UiWorkspaceDriver: UiWorkDriver {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String
    func updateMediaStageStateDriver(
        tabId: String,
        stage: any UiMediaStageDriver,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope?
    func persistJson() throws -> String
    func lastPersistError() -> String?
    func close() async throws -> UiCloseReport
}

extension UiWorkspaceDriver {
    func updateMediaStageStateDriver(
        tabId: String,
        stage: any UiMediaStageDriver,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope? {
        guard let updateJson = try stage.workspaceStageUpdateJson(tabId: tabId, activateAudio: activateAudio) else {
            return nil
        }
        return try await dispatchJson(intentJson: updateJson)
    }
}

protocol UiViewDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func rowUpdates() -> UniFfiStream<UiRowFrame>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func setViewportAnchor(
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async throws -> UiSnapshotEnvelope
    func viewportAnchorJson() throws -> String?
    func runActionJson(
        actionKey: String,
        rowId: String?,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope
    func setReadOnlyCeiling(readOnly: Bool) async throws -> UiSnapshotEnvelope
    func setWriteAuthorization(canWriteViews: Bool) async throws -> UiSnapshotEnvelope
    func mediaSequenceSourceJson() throws -> String
    func close() async throws -> UiCloseReport
}

private struct SetViewportAnchorWire: Encodable {
    let kind = "set_viewport_anchor"
    let first_visible_row_id: String?
    let visible_row_ids: [String]
    let pixel_offset: Double?
}

extension UiViewDriver {
    func setViewportAnchor(
        firstVisibleRowId: String?,
        visibleRowIds: [String],
        pixelOffset: Double?
    ) async throws -> UiSnapshotEnvelope {
        let wire = SetViewportAnchorWire(
            first_visible_row_id: firstVisibleRowId,
            visible_row_ids: visibleRowIds,
            pixel_offset: pixelOffset
        )
        return try await dispatchJson(intentJson: try UiJson.encode(wire))
    }

    func viewportAnchorJson() throws -> String? {
        nil
    }

    func runActionJson(
        actionKey: String,
        rowId: String?,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        let payload: JSONValue
        if let payloadJson, !payloadJson.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
           let decoded = try? UiJson.decode(JSONValue.self, from: payloadJson)
        {
            payload = decoded
        } else {
            payload = .null
        }
        let intent = ViewIntent.runAction(
            actionKey: actionKey,
            rowId: rowId,
            commandId: commandId,
            payload: payload
        )
        return try await dispatchJson(intentJson: try UiJson.encode(intent))
    }

    func setReadOnlyCeiling(readOnly: Bool) async throws -> UiSnapshotEnvelope {
        let intent = ViewIntent.setReadOnlyCeiling(readOnly: readOnly)
        return try await dispatchJson(intentJson: try UiJson.encode(intent))
    }

    func setWriteAuthorization(canWriteViews: Bool) async throws -> UiSnapshotEnvelope {
        let intent = ViewIntent.setWriteAuthorization(canWriteViews: canWriteViews)
        return try await dispatchJson(intentJson: try UiJson.encode(intent))
    }

    func mediaSequenceSourceJson() throws -> String {
        throw UiError(code: .unsupported, message: "mediaSequenceSourceJson requires a live TroveUiView or sequence-aware test driver")
    }
}

protocol UiInspectorDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiActionCenterDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

extension UiActionCenterDriver {
    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        throw UiError(code: .unsupported, message: "dispatchViewRowAction requires a live TroveUiActionCenter or row-action-aware test driver")
    }
}

protocol UiMediaStageDriver: UiWorkDriver {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func armRestorePosition(positionMs: UInt64) async throws -> UiSnapshotEnvelope
    func restorePositionSettled(mediaGeneration: UInt64, positionMs: UInt64) async throws -> UiSnapshotEnvelope
    func openMediaSequence(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope
    func bindWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudioOnTransition: Bool
    ) throws
    func unbindWorkspace()
    func workspaceStageUpdateJson(tabId: String, activateAudio: Bool) throws -> String?
    func syncToWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope?
    func activeMedia() -> TroveLibraryMedia?
    func close() async throws -> UiCloseReport
}

extension UiMediaStageDriver {
    func armRestorePosition(positionMs: UInt64) async throws -> UiSnapshotEnvelope {
        try await dispatchJson(intentJson: try UiJson.encode(MediaStageIntent.armRestorePosition(positionMs: positionMs)))
    }

    func restorePositionSettled(mediaGeneration: UInt64, positionMs: UInt64) async throws -> UiSnapshotEnvelope {
        try await dispatchJson(intentJson: try UiJson.encode(
            MediaStageIntent.restorePositionSettled(mediaGeneration: mediaGeneration, positionMs: positionMs)
        ))
    }

    func openMediaSequence(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        throw UiError(code: .unsupported, message: "openMediaSequence requires a live TroveUiMediaStage or sequence-aware test driver")
    }

    func bindWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudioOnTransition: Bool
    ) throws {}

    func unbindWorkspace() {}

    func workspaceStageUpdateJson(tabId: String, activateAudio: Bool) throws -> String? {
        let env = try snapshot()
        let snap = try UiJson.decode(MediaStageSnapshot.self, from: env.json)
        guard let target = snap.currentTarget else { return nil }
        let effectivePositionMs = snap.restorePendingPositionMs ?? snap.positionMs
        let intent = WorkspaceIntent.updateMediaStageState(
            tabId: tabId,
            paneId: snap.paneId,
            binding: target.asPaneBinding,
            mediaKind: target.mediaKind,
            positionMs: effectivePositionMs,
            isPlaying: snap.playbackState == .playing,
            activateAudio: activateAudio,
            positionIsExplicit: snap.positionIsExplicit,
            restorePending: snap.restorePendingPositionMs != nil
        )
        return try UiJson.encode(intent)
    }

    func syncToWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope? {
        guard let json = try workspaceStageUpdateJson(tabId: tabId, activateAudio: activateAudio) else {
            return nil
        }
        return try await workspace.dispatchJson(intentJson: json)
    }
}

protocol UiThumbnailsDriver: UiWorkDriver {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func acknowledgeWorkBatch(tasks: [UiTaskRef]) throws -> UInt32
    func completeAndAcknowledgeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult
    func pendingMetaJson() throws -> String
    func pendingUpdatesJson() -> UniFfiStream<String>
    func close() async throws -> UiCloseReport
}

extension UiThumbnailsDriver {
    func acknowledgeWorkBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        var count: UInt32 = 0
        for task in tasks {
            if try acknowledgeWork(task: task) {
                count &+= 1
            }
        }
        return count
    }

    func completeAndAcknowledgeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult {
        try await completeWorkJson(task: task, replyJson: replyJson)
    }

    func pendingMetaJson() throws -> String {
        #"{"revision":0,"cursor":0,"entries":[]}"#
    }

    func pendingUpdatesJson() -> UniFfiStream<String> {
        UniFfiStream(AsyncStream<String> { $0.finish() })
    }
}

/// Unified Rust coordinator handle (Sinks 1–5, 8, 9a).
protocol UiCoordinatorDriver: AnyObject, Sendable {
    func snapshotJson() throws -> String
    func workspaceSnapshotJson() throws -> String
    func connectionSnapshotJson() throws -> String
    func actionCenterSnapshotJson() throws -> String
    func thumbnailsSnapshotJson() throws -> String
    func viewSnapshotJson(paneId: String) throws -> String
    func mediaStageSnapshotJson(paneId: String) throws -> String
    func inspectorSnapshotJson(paneId: String) throws -> String
    func reconcilePanesJson() async throws -> String
    func dispatchWorkspaceJson(intentJson: String) async throws -> String
    func dispatchConnectionJson(intentJson: String) async throws -> String
    func dispatchActionJson(intentJson: String) async throws -> String
    func dispatchViewJson(paneId: String, intentJson: String) async throws -> String
    func dispatchMediaStageJson(paneId: String, intentJson: String) async throws -> String
    func dispatchInspectorJson(paneId: String, intentJson: String) async throws -> String
    func dispatchThumbnailsJson(intentJson: String) async throws -> String
    func reportPaneThumbnailRange(
        paneId: String,
        visibleStart: UInt32,
        visibleEnd: UInt32,
        prefetchPad: UInt32,
        derivationKindJson: String,
        pixelTierJson: String
    ) async throws
    func thumbnailsPendingWorkJson() throws -> String
    func thumbnailsPendingMetaJson() throws -> String
    func thumbnailsPendingUpdatesJson() -> UniFfiStream<String>
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String
    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32
    func resolveWorkRatingContextJson(workId: String) throws -> String?
    func openMediaFromViewJson(tabId: String, viewPaneId: String, targetJson: String) async throws -> String?
    func revokeScopedSource(sourceLabel: String) throws -> UInt32
    func close() async throws -> UiCloseReport
}

/// Unified Rust dual-class command journal handle (Sinks 9b & 10a).
protocol UiCommandJournalDriver: AnyObject, Sendable {
    func loadOrdinaryJson(workspaceId: String) throws -> String
    func recordOrdinaryPendingJson(entryJson: String) throws
    func markAllOrdinaryUnknownJson(workspaceId: String) throws -> String
    func removeOrdinaryCommands(workspaceId: String, commandIds: [String]) throws -> UInt32
    func syncFromActionSnapshotJson(workspaceId: String, snapshotJson: String) throws -> String
    func loadSaveAsLedgerJson(libraryIdentity: String) throws -> String
    func prepareSaveAsCheckpointJson(
        libraryIdentity: String,
        token: String,
        keyJson: String,
        commandJson: String
    ) throws -> String
    func commitSaveAsCheckpointJson(ticketJson: String) throws
    func settleSaveAsCommand(
        libraryIdentity: String,
        workspaceId: String,
        sourceItemId: String?,
        commandId: String
    ) throws -> Bool
    func findSaveAsByCommandIdJson(libraryIdentity: String, commandId: String) throws -> String?
    func loadColumnPreferencesJson(scopeKey: String) throws -> String?
    func saveColumnPreferencesJson(scopeKey: String, prefsJson: String) throws
}

protocol UiConnectionDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func localSyncWatermarkJson() async throws -> String
    func recordLocalWriteJson(
        commitId: String,
        localVersionJson: String,
        remoteSyncConfigured: Bool?
    ) async throws -> UiSnapshotEnvelope
    func checkCommitSettledJson(commandId: String) async throws -> String
    func confirmRemoteWatermarkJson(remoteWatermarkJson: String) async throws -> [String]
    func pollRemoteWatermarks() async throws -> [String]
    func pollRemoteLibraryWatermarks(
        remoteNodeId: String,
        remoteLibrary: TroveLibrary
    ) async throws -> [String]
    func close() async throws -> UiCloseReport
}

extension UiConnectionDriver {
    func localSyncWatermarkJson() async throws -> String {
        throw UiError(code: .unsupported, message: "localSyncWatermarkJson requires a live TroveUiConnection")
    }

    func recordLocalWriteJson(
        commitId: String,
        localVersionJson: String,
        remoteSyncConfigured: Bool?
    ) async throws -> UiSnapshotEnvelope {
        try snapshot()
    }

    func checkCommitSettledJson(commandId: String) async throws -> String {
        #"{"command_id":"\#(commandId)","settled":false}"#
    }

    func confirmRemoteWatermarkJson(remoteWatermarkJson: String) async throws -> [String] {
        []
    }

    func pollRemoteWatermarks() async throws -> [String] {
        []
    }

    func pollRemoteLibraryWatermarks(
        remoteNodeId: String,
        remoteLibrary: TroveLibrary
    ) async throws -> [String] {
        []
    }
}

protocol UiViewEditorDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func reconcilePendingSaveAs() async throws -> UiSnapshotEnvelope
    func pendingSaveAsJson() throws -> String?
    func saveAsCheckpoint() throws -> UiSaveAsCheckpoint?
    func confirmSaveAsCheckpoint(token: String, committedLedgerJson: String?) throws -> Bool
    func close() async throws -> UiCloseReport
}

extension UiViewEditorDriver {
    func reconcilePendingSaveAs() async throws -> UiSnapshotEnvelope {
        try await dispatchJson(intentJson: try UiJson.encode(ViewEditorIntent.reconcilePendingSaveAs))
    }

    func pendingSaveAsJson() throws -> String? {
        let env = try snapshot()
        let snap = try UiJson.decode(ViewEditorSnapshot.self, from: env.json)
        guard let pending = snap.pendingSaveAs else { return nil }
        return try UiJson.encode(pending)
    }
}

protocol UiManagementDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func rowUpdates() -> UniFfiStream<UiRowFrame>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope
    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func pauseJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func cancelJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func setManagementCapabilities(canControlJobs: Bool) async throws -> UiSnapshotEnvelope
    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async throws -> UiSnapshotEnvelope
    func withdrawPendingRunNow(
        subscriptionId: String,
        requestId: String,
        expectedRevision: UInt64
    ) async throws -> UiSnapshotEnvelope
    func editSubscriptionDraftJson(
        subscriptionId: String,
        draftJson: String
    ) async throws -> UiSnapshotEnvelope
    func discardSubscriptionDraft(subscriptionId: String) async throws -> UiSnapshotEnvelope
    func viewThisBatchContextJson() throws -> String?
    func close() async throws -> UiCloseReport
}

extension UiManagementDriver {
    func pauseJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.pauseJob(runCommandId: runCommandId)))
    }

    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.resumeJob(runCommandId: runCommandId)))
    }

    func cancelJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        try await dispatchActivityJson(intentJson: try UiJson.encode(ActivityIntent.cancelJob(runCommandId: runCommandId)))
    }

    func setManagementCapabilities(canControlJobs: Bool) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"set_management_capabilities","can_control_jobs":\#(canControlJobs ? "true" : "false")}"#
        return try await dispatchActivityJson(intentJson: json)
    }

    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async throws -> UiSnapshotEnvelope {
        let intent = SubscriptionOpsIntent.runNow(
            requestId: requestId,
            subscriptionId: subscriptionId,
            expectedRevision: expectedRevision,
            deferExecution: enqueueIfBusy
        )
        return try await dispatchSubscriptionJson(intentJson: try UiJson.encode(intent))
    }

    func withdrawPendingRunNow(
        subscriptionId: String,
        requestId: String,
        expectedRevision: UInt64
    ) async throws -> UiSnapshotEnvelope {
        let intent = SubscriptionOpsIntent.withdrawPendingRunNow(
            subscriptionId: subscriptionId,
            requestId: requestId,
            expectedRevision: expectedRevision
        )
        return try await dispatchSubscriptionJson(intentJson: try UiJson.encode(intent))
    }

    func editSubscriptionDraftJson(
        subscriptionId: String,
        draftJson: String
    ) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"edit_subscription_draft","subscription_id":"\#(subscriptionId)","draft":\#(draftJson)}"#
        return try await dispatchSubscriptionJson(intentJson: json)
    }

    func discardSubscriptionDraft(subscriptionId: String) async throws -> UiSnapshotEnvelope {
        let json = #"{"kind":"discard_subscription_draft","subscription_id":"\#(subscriptionId)"}"#
        return try await dispatchSubscriptionJson(intentJson: json)
    }

    func viewThisBatchContextJson() throws -> String? {
        let env = try snapshot()
        let mgmt = try UiJson.decode(ManagementSnapshot.self, from: env.json)
        guard let batch = mgmt.activity.viewThisBatch else { return nil }
        return try UiJson.encode(batch.openContext)
    }
}

protocol UiAppDriver: AnyObject, Sendable {
    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver
    func openActionCenterDriver() throws -> any UiActionCenterDriver
    func openConnectionDriver() throws -> any UiConnectionDriver
    func openThumbnailsDriver() throws -> any UiThumbnailsDriver
    func openCoordinatorDriver(persistedWorkspaceJson: String?, workspaceStorePath: String?) throws -> (any UiCoordinatorDriver)?
    func openCommandJournalDriver(storageDir: String?) throws -> (any UiCommandJournalDriver)?
    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver
    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver
    func loadListColumnPreferencesJson(viewKey: String) throws -> String?
    func saveListColumnPreferencesJson(viewKey: String, prefsJson: String) throws
    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver
    func openViewWithContextDriver(sessionId: String, viewId: String, specJson: String?, contextJson: String?) async throws -> any UiViewDriver
    func openBatchViewDriver(sessionId: String, runCommandId: String, workIds: [String]) async throws -> any UiViewDriver
    func openBatchViewWithContextDriver(
        sessionId: String,
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String],
        pendingSyncFileIds: [String]
    ) async throws -> any UiViewDriver
    func openBatchViewJsonDriver(sessionId: String, batchContextJson: String) async throws -> any UiViewDriver
    func openInspectorDriver() throws -> any UiInspectorDriver
    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver
    func openMediaSequenceFromViewDriver(
        stage: any UiMediaStageDriver,
        view: any UiViewDriver,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope
    func openMediaSequenceDriver(
        stage: any UiMediaStageDriver,
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope
    func resolveViewReferenceJson(viewRef: String) async throws -> String
    func resolveMediaSequenceJson(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String
    func targetStatusJson() throws -> String
    func attachRemoteSyncLibrary(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> String
    func detachRemoteSyncLibrary() async throws -> String
    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async throws -> String
    func setReadOnlyCeiling(readOnly: Bool) async throws -> String
    func setWriteAuthorization(canWriteViews: Bool) async throws -> String
    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope
    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver
    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope
    func exportPendingSaveAsLedgerJson() throws -> String
    func restorePendingSaveAsLedgerJson(ledgerJson: String) throws
    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver
    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver
    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver
    func listViewsJson() async throws -> String
    func searchReadinessJson() async throws -> String
    func close() async throws -> UiCloseReport
}

extension UiAppDriver {
    func openViewWithContextDriver(
        sessionId: String,
        viewId: String,
        specJson: String?,
        contextJson: String?
    ) async throws -> any UiViewDriver {
        let driver = try await openViewDriver(sessionId: sessionId, viewId: viewId, specJson: specJson)
        if let contextJson, !contextJson.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty,
           let ctx = try? UiJson.decode(ViewOpenContextPayload.self, from: contextJson)
        {
            let layout = ctx.layout ?? .list
            let queryOverride: AppViewQuery?
            if let direct = ctx.queryOverride {
                queryOverride = direct
            } else if let qJson = ctx.queryOverrideJson, !qJson.isEmpty {
                queryOverride = try? UiJson.decode(AppViewQuery.self, from: qJson)
            } else {
                queryOverride = nil
            }
            let intent = ViewIntent.restoreContext(
                layout: layout,
                path: ctx.path ?? ctx.columnPath ?? [],
                queryOverride: queryOverride,
                selection: ctx.selection,
                anchor: ctx.anchorRowId,
                listColumnPrefs: ctx.listColumnPrefs
            )
            if let encoded = try? UiJson.encode(intent) {
                _ = try? await driver.dispatchJson(intentJson: encoded)
            }
            if let searchQuery = ctx.searchQuery, !searchQuery.isEmpty {
                for step in [
                    ViewIntent.enterSearch,
                    ViewIntent.updateSearchText(text: searchQuery),
                    ViewIntent.submitSearch,
                    ViewIntent.collapseSearchInput,
                ] {
                    if let encoded = try? UiJson.encode(step) {
                        _ = try? await driver.dispatchJson(intentJson: encoded)
                    }
                }
            }
        }
        return driver
    }

    func openBatchViewDriver(
        sessionId: String,
        runCommandId: String,
        workIds: [String]
    ) async throws -> any UiViewDriver {
        let viewId = "batch:\(runCommandId.trimmingCharacters(in: .whitespacesAndNewlines))"
        return try await openViewDriver(sessionId: sessionId, viewId: viewId, specJson: nil)
    }

    func openBatchViewWithContextDriver(
        sessionId: String,
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String],
        pendingSyncFileIds: [String]
    ) async throws -> any UiViewDriver {
        try await openBatchViewDriver(sessionId: sessionId, runCommandId: runCommandId, workIds: workIds)
    }

    func openBatchViewJsonDriver(sessionId: String, batchContextJson: String) async throws -> any UiViewDriver {
        let ctx = try UiJson.decode(BatchViewOpenContext.self, from: batchContextJson)
        return try await openBatchViewWithContextDriver(
            sessionId: sessionId,
            runCommandId: ctx.runCommandId,
            workIds: ctx.workIds,
            batchMemberIds: ctx.batchMemberIds,
            pendingSyncFileIds: ctx.pendingSyncFileIds
        )
    }

    func openMediaSequenceFromViewDriver(
        stage: any UiMediaStageDriver,
        view: any UiViewDriver,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        let viewEnv = try view.snapshot()
        let viewSnap = try UiJson.decode(ViewSnapshot.self, from: viewEnv.json)
        let matchingRow = anchorRowId.flatMap { rowId in viewSnap.rows.first(where: { $0.rowId == rowId }) }
            ?? anchorFileId.flatMap { fileId in viewSnap.rows.first(where: { $0.mediaRef?.fileId == fileId }) }
            ?? viewSnap.rows.first
        if let row = matchingRow, let ref = row.mediaRef {
            let target = MediaOpenTarget(
                sessionId: viewSnap.sessionId,
                queryGeneration: viewSnap.generation,
                rowId: row.rowId,
                title: row.title,
                workId: row.workId,
                artifactId: row.binding?.artifactId,
                bindingId: row.binding?.bindingId,
                fileId: anchorFileId ?? ref.fileId,
                expectedHash: ref.expectedHash,
                expectedSize: ref.expectedSize,
                aliasOccurrence: row.binding?.aliasOccurrence,
                mediaKind: ref.mediaKind
            )
            return try await stage.dispatchJson(intentJson: try UiJson.encode(MediaStageIntent.openTarget(target: target)))
        }
        return try stage.snapshot()
    }

    func openMediaSequenceDriver(
        stage: any UiMediaStageDriver,
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        try await stage.openMediaSequence(
            sessionId: sessionId,
            queryGeneration: queryGeneration,
            sourceJson: sourceJson,
            anchorRowId: anchorRowId,
            anchorMemberIndex: anchorMemberIndex,
            anchorFileId: anchorFileId,
            pageLimit: pageLimit
        )
    }

    func resolveViewReferenceJson(viewRef: String) async throws -> String {
        throw UiError(code: .unsupported, message: "resolveViewReferenceJson requires a live TroveUiApp")
    }

    func resolveMediaSequenceJson(
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> String {
        throw UiError(code: .unsupported, message: "resolveMediaSequenceJson requires a live TroveUiApp")
    }

    func targetStatusJson() throws -> String {
        try UiJson.encode(TargetStatusSnapshot())
    }

    func attachRemoteSyncLibrary(remoteNodeId: String, remoteLibrary: TroveLibrary) async throws -> String {
        throw UiError(code: .unsupported, message: "attachRemoteSyncLibrary requires a live TroveUiApp")
    }

    func detachRemoteSyncLibrary() async throws -> String {
        try targetStatusJson()
    }

    func setManagementAuthorization(
        localManagement: Bool,
        remoteManagement: Bool,
        managementNodeId: String?
    ) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(
            managementNodeId: (localManagement || remoteManagement) ? (managementNodeId ?? "local") : nil,
            capabilities: Capabilities(
                localLibrary: true,
                localManagement: localManagement,
                remoteMedia: false,
                remoteManagement: remoteManagement,
                searchReady: true
            )
        ))
    }

    func setReadOnlyCeiling(readOnly: Bool) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(readOnlyCeiling: readOnly))
    }

    func setWriteAuthorization(canWriteViews: Bool) async throws -> String {
        try UiJson.encode(TargetStatusSnapshot(canWriteViews: canWriteViews))
    }

    func resumeJob(runCommandId: String) async throws -> UiSnapshotEnvelope {
        throw UiHostError.managementUnavailable
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        throw UiHostError.viewEditorUnavailable
    }

    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        let ac = try openActionCenterDriver()
        return try await ac.dispatchViewRowActionDriver(
            view: view,
            target: target,
            actionKey: actionKey,
            commandId: commandId,
            payloadJson: payloadJson
        )
    }

    func exportPendingSaveAsLedgerJson() throws -> String {
        #"{"version":1,"library_identity":"mock","workspace_id":"default","entries":[]}"#
    }

    func restorePendingSaveAsLedgerJson(ledgerJson: String) throws {}

    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) throws -> (any UiCoordinatorDriver)? {
        nil
    }

    func openCommandJournalDriver(storageDir: String?) throws -> (any UiCommandJournalDriver)? {
        nil
    }

    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func loadListColumnPreferencesJson(viewKey: String) throws -> String? {
        InMemoryColumnPrefsFallback.shared.load(owner: ObjectIdentifier(self), key: viewKey)
    }

    func saveListColumnPreferencesJson(viewKey: String, prefsJson: String) throws {
        InMemoryColumnPrefsFallback.shared.save(owner: ObjectIdentifier(self), key: viewKey, json: prefsJson)
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }
}

/// Process-local in-memory fallback strictly for mock/test `UiAppDriver`s that do not back onto a live
/// Rust `TroveUiApp` storage port (Sink 9b: NEVER touches `UserDefaults`).
private final class InMemoryColumnPrefsFallback: @unchecked Sendable {
    static let shared = InMemoryColumnPrefsFallback()
    private let lock = NSLock()
    private var store: [ObjectIdentifier: [String: String]] = [:]

    func load(owner: ObjectIdentifier, key: String) -> String? {
        lock.lock()
        defer { lock.unlock() }
        return store[owner]?[key]
    }

    func save(owner: ObjectIdentifier, key: String, json: String) {
        lock.lock()
        defer { lock.unlock() }
        store[owner, default: [:]][key] = json
    }
}

// MARK: - Portable Management Platform Transport Executor (Sink 10b)

/// Native Apple `UiManagementTransportCallback` bridging Rust's `TroveUiPortableManagement`
/// to either local daemon Unix Domain Socket (`unix_uds`), paired remote HTTPS Connect RPC
/// (`https_connect`), or an injected test closure, honoring `MediaReadCancellation` and
/// strictly sanitizing errors so sensitive tokens/URLs never leak.
final class AppleManagementTransportAdapter: UiManagementTransportCallback, @unchecked Sendable {
    enum Mode: Sendable {
        case unixSocket(path: String)
        case httpsConnect(endpointURL: URL?, managementToken: String, bearerToken: String?)
        case custom(kind: ManagementTransportKind, handler: @Sendable (String, MediaReadCancellation) async throws -> String)
    }

    private let mode: Mode
    private let session: URLSession

    init(mode: Mode, session: URLSession = .shared) {
        self.mode = mode
        self.session = session
    }

    static func unixSocket(path: String) -> AppleManagementTransportAdapter {
        AppleManagementTransportAdapter(mode: .unixSocket(path: path))
    }

    static func httpsConnect(
        endpointURL: URL?,
        managementToken: String,
        bearerToken: String? = nil,
        session: URLSession = .shared
    ) -> AppleManagementTransportAdapter {
        AppleManagementTransportAdapter(
            mode: .httpsConnect(endpointURL: endpointURL, managementToken: managementToken, bearerToken: bearerToken),
            session: session
        )
    }

    static func custom(
        kind: ManagementTransportKind = .httpsConnect,
        handler: @escaping @Sendable (String, MediaReadCancellation) async throws -> String
    ) -> AppleManagementTransportAdapter {
        AppleManagementTransportAdapter(mode: .custom(kind: kind, handler: handler))
    }

    func transportKind() -> String {
        switch mode {
        case .unixSocket: return ManagementTransportKind.unixUds.rawValue
        case .httpsConnect: return ManagementTransportKind.httpsConnect.rawValue
        case let .custom(kind, _): return kind.rawValue
        }
    }

    func executeJson(requestJson: String, cancellation: MediaReadCancellation) async throws -> String {
        if cancellation.isCancelled() || Task.isCancelled {
            throw UiFfiError.Unavailable(message: "Management request cancelled")
        }
        switch mode {
        case let .custom(_, handler):
            return try await handler(requestJson, cancellation)
        case let .unixSocket(path):
            return try await executeConnectRpc(requestJson: requestJson, cancellation: cancellation) { method, body in
                try Self.performUnixSocketConnectPost(socketPath: path, method: method, body: body, cancellation: cancellation)
            }
        case let .httpsConnect(endpointURL, managementToken, bearerToken):
            guard let endpointURL else {
                return try Self.encodeErrorResponse(
                    for: requestJson,
                    code: .unavailable,
                    message: "Management HTTPS endpoint not configured"
                )
            }
            return try await executeConnectRpc(requestJson: requestJson, cancellation: cancellation) { method, body in
                try await self.performHttpsConnectPost(
                    baseURL: endpointURL,
                    method: method,
                    body: body,
                    managementToken: managementToken,
                    bearerToken: bearerToken,
                    cancellation: cancellation
                )
            }
        }
    }

    private func executeConnectRpc(
        requestJson: String,
        cancellation: MediaReadCancellation,
        send: @escaping @Sendable (String, Data) async throws -> (statusCode: Int, body: Data)
    ) async throws -> String {
        let req = try UiJson.decode(ManagementTransportRequest.self, from: requestJson)
        guard !cancellation.isCancelled() else {
            return try Self.encodeErrorResponse(for: req, code: .cancelled, message: "Management request cancelled")
        }
        do {
            switch req {
            case let .route(_, work):
                return try await executeRouteWork(work: work, send: send)
            case let .subscription(_, _, work):
                return try await executeSubscriptionWork(work: work, send: send)
            case let .activity(_, _, work):
                return try await executeActivityWork(work: work, send: send)
            }
        } catch {
            return try Self.encodeErrorResponse(
                for: req,
                code: cancellation.isCancelled() ? .cancelled : .unavailable,
                message: cancellation.isCancelled()
                    ? "Management request cancelled"
                    : "Management transport request failed"
            )
        }
    }

    private func executeRouteWork(
        work: JSONValue,
        send: @Sendable (String, Data) async throws -> (statusCode: Int, body: Data)
    ) async throws -> String {
        guard case let .object(dict) = work, case let .string(kind) = dict["kind"] else {
            return try Self.wrapReply(domain: "route", reply: ["kind": "failed", "error": Self.sanitizedError(.invalidArgument)])
        }
        let subId: String? = {
            if case let .string(s) = dict["subscription_id"] { return s }
            return nil
        }()
        let method: String
        let payloadObj: [String: Any]
        switch kind {
        case "list_routes":
            method = "ListRoutes"
            payloadObj = [:]
        case "enable_node":
            method = "EnableRoute"
            payloadObj = [
                "nodeId": Self.stringValue(dict["route_node_id"]) ?? "",
                "enabled": Self.boolValue(dict["enabled"]) ?? false,
            ]
        case "put_pool":
            method = "PutRoutePool"
            payloadObj = Self.jsonObject(from: dict["pool"]) ?? [:]
        case "subscribe_feed":
            method = "SubscribeRoutes"
            payloadObj = [
                "subscriptionId": subId ?? "",
                "url": Self.stringValue(dict["url"]) ?? "",
                "firstPort": Self.intValue(dict["first_port"]) ?? 0,
            ]
        case "import_feed":
            method = "ImportRoutes"
            let bytes = Self.bytesValue(dict["content"])
            payloadObj = [
                "subscriptionId": subId ?? "",
                "url": Self.stringValue(dict["url"]) ?? "",
                "content": bytes.base64EncodedString(),
                "firstPort": Self.intValue(dict["first_port"]) ?? 0,
            ]
        case "refresh_feed":
            method = "RefreshRoutes"
            payloadObj = ["subscriptionId": subId ?? ""]
        default:
            return try Self.wrapReply(
                domain: "route",
                reply: ["kind": "failed", "subscription_id": subId as Any, "error": Self.sanitizedError(.unsupported)]
            )
        }
        let body = try JSONSerialization.data(withJSONObject: payloadObj)
        let (status, respBody) = try await send(method, body)
        guard (200..<300).contains(status) else {
            var reply: [String: Any] = ["kind": "failed", "error": Self.sanitizedConnectError(status: status, body: respBody)]
            if let subId { reply["subscription_id"] = subId }
            return try Self.wrapReply(domain: "route", reply: reply)
        }
        switch kind {
        case "list_routes":
            let parsed = (try? JSONSerialization.jsonObject(with: respBody) as? [String: Any]) ?? [:]
            let catalog: [String: Any] = [
                "subscriptions": parsed["subscriptions"] ?? [],
                "nodes": parsed["nodes"] ?? [],
                "pools": parsed["pools"] ?? [],
            ]
            return try Self.wrapReply(domain: "route", reply: ["kind": "routes_loaded", "catalog": catalog])
        case "refresh_feed":
            return try Self.wrapReply(domain: "route", reply: ["kind": "feed_refreshed", "subscription_id": subId ?? ""])
        default:
            var reply: [String: Any] = ["kind": "mutation_succeeded"]
            if let subId { reply["subscription_id"] = subId }
            return try Self.wrapReply(domain: "route", reply: reply)
        }
    }

    private func executeSubscriptionWork(
        work: JSONValue,
        send: @Sendable (String, Data) async throws -> (statusCode: Int, body: Data)
    ) async throws -> String {
        guard case let .object(dict) = work, case let .string(kind) = dict["kind"] else {
            return try Self.wrapReply(domain: "subscription", reply: ["kind": "failed", "error": Self.sanitizedError(.invalidArgument)])
        }
        let method: String
        var payloadObj: [String: Any] = [:]
        switch kind {
        case "list_provider_groups":
            method = "ListSubscriptionProviderGroups"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
        case "list_group_subscriptions":
            method = "ListSubscriptions"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["provider"] = Self.stringValue(dict["provider_id"]) ?? ""
            payloadObj["after"] = Self.stringValue(dict["after"]) ?? ""
            payloadObj["limit"] = Self.intValue(dict["limit"]) ?? 50
        case "set_subscription_enabled":
            method = "SetSubscriptionEnabled"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["subscriptionId"] = Self.stringValue(dict["subscription_id"]) ?? ""
            payloadObj["enabled"] = Self.boolValue(dict["enabled"]) ?? false
        case "run_subscription_now":
            method = "RunSubscriptionNow"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["subscriptionId"] = Self.stringValue(dict["subscription_id"]) ?? ""
            payloadObj["requestId"] = Self.stringValue(dict["request_id"]) ?? ""
        case "list_subscription_runs":
            method = "ListSubscriptionRuns"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["subscriptionId"] = Self.stringValue(dict["subscription_id"]) ?? ""
        default:
            return try Self.wrapReply(domain: "subscription", reply: ["kind": "failed", "error": Self.sanitizedError(.unsupported)])
        }
        let body = try JSONSerialization.data(withJSONObject: payloadObj)
        let (status, respBody) = try await send(method, body)
        guard (200..<300).contains(status) else {
            return try Self.wrapReply(
                domain: "subscription",
                reply: ["kind": "failed", "error": Self.sanitizedConnectError(status: status, body: respBody)]
            )
        }
        if kind == "list_provider_groups" {
            return try Self.wrapReply(domain: "subscription", reply: ["kind": "provider_groups_loaded", "groups": []])
        }
        return try Self.wrapReply(domain: "subscription", reply: ["kind": "failed", "error": Self.sanitizedError(.unsupported)])
    }

    private func executeActivityWork(
        work: JSONValue,
        send: @Sendable (String, Data) async throws -> (statusCode: Int, body: Data)
    ) async throws -> String {
        guard case let .object(dict) = work, case let .string(kind) = dict["kind"] else {
            return try Self.wrapReply(domain: "activity", reply: ["kind": "failed", "error": Self.sanitizedError(.invalidArgument)])
        }
        let method: String
        var payloadObj: [String: Any] = [:]
        switch kind {
        case "list_jobs":
            method = "ListJobs"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["after"] = Self.stringValue(dict["after"]) ?? ""
            payloadObj["limit"] = Self.intValue(dict["limit"]) ?? 50
        case "pause_job":
            method = "PauseJob"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["commandId"] = Self.stringValue(dict["run_command_id"]) ?? ""
        case "resume_job":
            method = "ResumeJob"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["commandId"] = Self.stringValue(dict["run_command_id"]) ?? ""
        case "cancel_job":
            method = "CancelJob"
            payloadObj["workspaceId"] = Self.stringValue(dict["workspace_id"]) ?? ""
            payloadObj["commandId"] = Self.stringValue(dict["run_command_id"]) ?? ""
        case "start_watch_job_progress", "stop_watch_job_progress":
            if let keyObj = Self.jsonObject(from: dict["key"]) {
                return try Self.wrapReply(domain: "activity", reply: ["kind": "watch_acknowledged", "key": keyObj])
            }
            return try Self.wrapReply(domain: "activity", reply: ["kind": "failed", "error": Self.sanitizedError(.invalidArgument)])
        default:
            return try Self.wrapReply(domain: "activity", reply: ["kind": "failed", "error": Self.sanitizedError(.unsupported)])
        }
        let body = try JSONSerialization.data(withJSONObject: payloadObj)
        let (status, respBody) = try await send(method, body)
        guard (200..<300).contains(status) else {
            return try Self.wrapReply(
                domain: "activity",
                reply: ["kind": "failed", "error": Self.sanitizedConnectError(status: status, body: respBody)]
            )
        }
        if kind == "list_jobs" {
            return try Self.wrapReply(domain: "activity", reply: ["kind": "jobs_loaded", "jobs": [], "append": false])
        }
        return try Self.wrapReply(domain: "activity", reply: ["kind": "failed", "error": Self.sanitizedError(.unsupported)])
    }

    private func performHttpsConnectPost(
        baseURL: URL,
        method: String,
        body: Data,
        managementToken: String,
        bearerToken: String?,
        cancellation: MediaReadCancellation
    ) async throws -> (statusCode: Int, body: Data) {
        let endpoint = baseURL
            .appendingPathComponent("trove.management.v1.ManagementService")
            .appendingPathComponent(method)
        var request = URLRequest(url: endpoint)
        request.httpMethod = "POST"
        request.httpBody = body
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("1", forHTTPHeaderField: "Connect-Protocol-Version")
        if !managementToken.isEmpty {
            request.setValue(managementToken, forHTTPHeaderField: "x-trove-management")
        }
        if let bearerToken, !bearerToken.isEmpty {
            request.setValue("Bearer \(bearerToken)", forHTTPHeaderField: "Authorization")
        }
        if cancellation.isCancelled() {
            throw UiFfiError.Unavailable(message: "Management request cancelled")
        }
        let (data, response) = try await session.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 503
        return (status, data)
    }

    private static func performUnixSocketConnectPost(
        socketPath: String,
        method: String,
        body: Data,
        cancellation: MediaReadCancellation
    ) throws -> (statusCode: Int, body: Data) {
        guard !cancellation.isCancelled() else {
            throw UiFfiError.Unavailable(message: "Management request cancelled")
        }
        let fd = Darwin.socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else {
            throw UiFfiError.Unavailable(message: "Management socket unavailable")
        }
        defer { Darwin.close(fd) }

        var timeout = timeval(tv_sec: 15, tv_usec: 0)
        _ = withUnsafePointer(to: &timeout) {
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, $0, socklen_t(MemoryLayout<timeval>.size))
        }
        _ = withUnsafePointer(to: &timeout) {
            setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, $0, socklen_t(MemoryLayout<timeval>.size))
        }

        var addr = sockaddr_un()
        addr.sun_family = sa_family_t(AF_UNIX)
        let pathBytes = Array(socketPath.utf8)
        let maxLen = MemoryLayout.size(ofValue: addr.sun_path)
        guard pathBytes.count < maxLen else {
            throw UiFfiError.InvalidInput(message: "Management socket path too long")
        }
        withUnsafeMutablePointer(to: &addr.sun_path) { ptr in
            ptr.withMemoryRebound(to: UInt8.self, capacity: maxLen) { dest in
                for (i, byte) in pathBytes.enumerated() { dest[i] = byte }
                dest[pathBytes.count] = 0
            }
        }
        let connectRes = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.connect(fd, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard connectRes == 0 else {
            throw UiFfiError.Unavailable(message: "Management daemon socket unreachable")
        }

        let header = "POST /trove.management.v1.ManagementService/\(method) HTTP/1.1\r\nHost: trove.management\r\nContent-Type: application/json\r\nConnect-Protocol-Version: 1\r\nContent-Length: \(body.count)\r\nConnection: close\r\n\r\n"
        var wire = Data(header.utf8)
        wire.append(body)
        try wire.withUnsafeBytes { raw in
            var sent = 0
            while sent < wire.count {
                if cancellation.isCancelled() {
                    throw UiFfiError.Unavailable(message: "Management request cancelled")
                }
                let n = Darwin.send(fd, raw.baseAddress!.advanced(by: sent), wire.count - sent, 0)
                guard n > 0 else {
                    throw UiFfiError.Unavailable(message: "Management socket write failed")
                }
                sent += n
            }
        }

        var received = Data()
        var buf = [UInt8](repeating: 0, count: 8192)
        while true {
            if cancellation.isCancelled() {
                throw UiFfiError.Unavailable(message: "Management request cancelled")
            }
            let n = Darwin.recv(fd, &buf, buf.count, 0)
            if n <= 0 { break }
            received.append(buf, count: n)
        }
        guard let splitRange = received.range(of: Data("\r\n\r\n".utf8)) else {
            throw UiFfiError.Unavailable(message: "Malformed management HTTP response")
        }
        let headerText = String(data: received.subdata(in: 0..<splitRange.lowerBound), encoding: .utf8) ?? ""
        let statusLine = headerText.components(separatedBy: "\r\n").first ?? ""
        let statusParts = statusLine.split(separator: " ")
        let statusCode = statusParts.count >= 2 ? (Int(statusParts[1]) ?? 503) : 503
        let rawBody = received.subdata(in: splitRange.upperBound..<received.count)
        let decodedBody = headerText.lowercased().contains("transfer-encoding: chunked")
            ? decodeChunkedHttpBody(rawBody)
            : rawBody
        return (statusCode, decodedBody)
    }

    private static func decodeChunkedHttpBody(_ data: Data) -> Data {
        var out = Data()
        var cursor = data.startIndex
        let crlf = Data("\r\n".utf8)
        while cursor < data.endIndex, let lineEnd = data.range(of: crlf, in: cursor..<data.endIndex) {
            let sizeStr = (String(data: data.subdata(in: cursor..<lineEnd.lowerBound), encoding: .utf8) ?? "")
                .split(separator: ";").first.map(String.init)?.trimmingCharacters(in: .whitespaces) ?? "0"
            guard let chunkSize = Int(sizeStr, radix: 16), chunkSize > 0 else { break }
            let chunkStart = lineEnd.upperBound
            let chunkEnd = min(data.endIndex, chunkStart + chunkSize)
            out.append(data.subdata(in: chunkStart..<chunkEnd))
            cursor = min(data.endIndex, chunkEnd + 2)
        }
        return out
    }

    private static func wrapReply(domain: String, reply: [String: Any]) throws -> String {
        let data = try JSONSerialization.data(withJSONObject: ["domain": domain, "reply": reply])
        return String(data: data, encoding: .utf8) ?? "{}"
    }

    private static func encodeErrorResponse(for requestJson: String, code: UiErrorCode, message: String) throws -> String {
        let req = try UiJson.decode(ManagementTransportRequest.self, from: requestJson)
        return try encodeErrorResponse(for: req, code: code, message: message)
    }

    private static func encodeErrorResponse(for req: ManagementTransportRequest, code: UiErrorCode, message: String) throws -> String {
        let errObj: [String: Any] = ["code": code.rawValue, "message": message, "retryable": code == .unavailable]
        switch req {
        case .route:
            return try wrapReply(domain: "route", reply: ["kind": "failed", "error": errObj])
        case .subscription:
            return try wrapReply(domain: "subscription", reply: ["kind": "failed", "error": errObj])
        case .activity:
            return try wrapReply(domain: "activity", reply: ["kind": "failed", "error": errObj])
        }
    }

    private static func sanitizedError(_ code: UiErrorCode) -> [String: Any] {
        let message: String
        switch code {
        case .permissionDenied: message = "Management permission denied"
        case .unauthenticated: message = "Management authentication required"
        case .notFound: message = "Management resource not found"
        case .invalidArgument: message = "Management request rejected: invalid argument"
        case .cancelled: message = "Management request cancelled"
        case .unsupported: message = "Management operation unsupported"
        default: message = "Management service unavailable"
        }
        return ["code": code.rawValue, "message": message, "retryable": code == .unavailable]
    }

    private static func sanitizedConnectError(status: Int, body: Data) -> [String: Any] {
        if let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any],
           let codeStr = obj["code"] as? String
        {
            switch codeStr {
            case "permission_denied": return sanitizedError(.permissionDenied)
            case "unauthenticated": return sanitizedError(.unauthenticated)
            case "not_found": return sanitizedError(.notFound)
            case "invalid_argument": return sanitizedError(.invalidArgument)
            case "canceled", "cancelled": return sanitizedError(.cancelled)
            case "unimplemented": return sanitizedError(.unsupported)
            default: break
            }
        }
        switch status {
        case 401: return sanitizedError(.unauthenticated)
        case 403: return sanitizedError(.permissionDenied)
        case 404: return sanitizedError(.notFound)
        case 400: return sanitizedError(.invalidArgument)
        default: return sanitizedError(.unavailable)
        }
    }

    private static func stringValue(_ value: JSONValue?) -> String? {
        if case let .string(s) = value { return s }
        return nil
    }

    private static func boolValue(_ value: JSONValue?) -> Bool? {
        if case let .bool(b) = value { return b }
        return nil
    }

    private static func intValue(_ value: JSONValue?) -> Int? {
        switch value {
        case let .int(i): return Int(i)
        case let .uint(u): return Int(u)
        default: return nil
        }
    }

    private static func bytesValue(_ value: JSONValue?) -> Data {
        guard case let .array(arr) = value else { return Data() }
        var bytes: [UInt8] = []
        bytes.reserveCapacity(arr.count)
        for elem in arr {
            if case let .uint(u) = elem, u <= 255 { bytes.append(UInt8(u)) }
            else if case let .int(i) = elem, i >= 0, i <= 255 { bytes.append(UInt8(i)) }
        }
        return Data(bytes)
    }

    private static func jsonObject(from value: JSONValue?) -> [String: Any]? {
        guard let value,
              let data = try? JSONEncoder().encode(value),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any]
        else { return nil }
        return obj
    }
}

/// Thin Apple `UiManagementDriver` adapter directly wrapping Rust's `TroveUiPortableManagement`
/// (Sink 10b), supporting BOTH transport-executor mode AND R3 host-claim / batch-ack mode.
final class PortableManagementSessionDriver: UiManagementDriver, @unchecked Sendable {
    let portable: TroveUiPortableManagement
    private let streamId = UUID().uuidString
    private let lock = NSLock()
    private var revision: UInt64 = 1
    private var frameContinuations: [UUID: AsyncStream<UiRowFrame>.Continuation] = [:]
    private var factContinuations: [UUID: AsyncStream<UiFactEvent>.Continuation] = [:]

    init(portable: TroveUiPortableManagement) {
        self.portable = portable
    }

    var transportKind: String {
        portable.transportKind()
    }

    func pendingMetaJson(domain: String) throws -> String {
        try portable.pendingMetaJson(domain: domain)
    }

    func pendingUpdatesJson(domain: String) -> UniFfiStream<String> {
        portable.pendingUpdatesJson(domain: domain)
    }

    func claimReadyJson(domain: String) throws -> String {
        try portable.claimReadyJson(domain: domain)
    }

    func completeWorkJson(domain: String, taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope {
        let portableJson = try await portable.completeWorkJson(domain: domain, taskId: taskId, replyJson: replyJson)
        return try publishSnapshotJson(portableJson)
    }

    func acknowledgeCancelledBatch(domain: String, taskIds: [UInt64]) throws -> UInt32 {
        try portable.acknowledgeCancelledBatch(domain: domain, taskIds: taskIds)
    }

    func acknowledgeActivityBatch(taskIds: [UInt64]) -> UInt32 {
        portable.acknowledgeActivityBatch(taskIds: taskIds)
    }

    func updateCapabilitiesJson(capabilitiesJson: String) throws {
        try portable.updateCapabilitiesJson(capabilitiesJson: capabilitiesJson)
    }

    func revokeAuthorization() {
        portable.revokeAuthorization()
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        let portableJson = try portable.snapshotJson()
        return try makeEnvelope(fromPortableJson: portableJson, incrementRevision: false)
    }

    func rowUpdates() -> UniFfiStream<UiRowFrame> {
        let id = UUID()
        let stream = AsyncStream<UiRowFrame> { continuation in
            self.lock.lock()
            self.frameContinuations[id] = continuation
            self.lock.unlock()
            continuation.onTermination = { [weak self] _ in
                self?.lock.lock()
                self?.frameContinuations.removeValue(forKey: id)
                self?.lock.unlock()
            }
        }
        return UniFfiStream(stream)
    }

    func facts() -> UniFfiStream<UiFactEvent> {
        let id = UUID()
        let stream = AsyncStream<UiFactEvent> { continuation in
            self.lock.lock()
            self.factContinuations[id] = continuation
            self.lock.unlock()
            continuation.onTermination = { [weak self] _ in
                self?.lock.lock()
                self?.factContinuations.removeValue(forKey: id)
                self?.lock.unlock()
            }
        }
        return UniFfiStream(stream)
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        guard let data = intentJson.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let domain = obj["domain"] as? String,
              let inner = obj["intent"],
              let innerData = try? JSONSerialization.data(withJSONObject: inner),
              let innerJson = String(data: innerData, encoding: .utf8)
        else {
            throw UiError(code: .invalidArgument, message: "Invalid portable management intent wrapper")
        }
        switch domain {
        case "subscription", "subscriptions":
            return try await dispatchSubscriptionJson(intentJson: innerJson)
        case "route", "routes":
            return try await dispatchRouteJson(intentJson: innerJson)
        case "activity":
            return try await dispatchActivityJson(intentJson: innerJson)
        default:
            throw UiError(code: .invalidArgument, message: "Unknown management domain: \(domain)")
        }
    }

    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let portableJson = try await portable.dispatchSubscriptionsJson(intentJson: intentJson)
        return try publishSnapshotJson(portableJson)
    }

    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope {
        let portableJson = try portable.snapshotJson()
        return try publishSnapshotJson(portableJson)
    }

    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let portableJson = try await portable.dispatchRoutesJson(intentJson: intentJson)
        return try publishSnapshotJson(portableJson)
    }

    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let portableJson = try await portable.dispatchActivityJson(intentJson: intentJson)
        return try publishSnapshotJson(portableJson)
    }

    func close() async throws -> UiCloseReport {
        let (frames, facts): ([AsyncStream<UiRowFrame>.Continuation], [AsyncStream<UiFactEvent>.Continuation]) = {
            lock.lock()
            defer { lock.unlock() }
            let f = Array(frameContinuations.values)
            let e = Array(factContinuations.values)
            frameContinuations.removeAll()
            factContinuations.removeAll()
            return (f, e)
        }()
        for c in frames { c.finish() }
        for c in facts { c.finish() }
        return try await portable.close()
    }

    private func publishSnapshotJson(_ portableJson: String) throws -> UiSnapshotEnvelope {
        let envelope = try makeEnvelope(fromPortableJson: portableJson, incrementRevision: true)
        let frame = UiRowFrame(sessionId: streamId, base: nil, snapshot: envelope, lists: [])
        let continuations: [AsyncStream<UiRowFrame>.Continuation] = {
            lock.lock()
            defer { lock.unlock() }
            return Array(frameContinuations.values)
        }()
        for c in continuations { c.yield(frame) }
        return envelope
    }

    private func makeEnvelope(fromPortableJson portableJson: String, incrementRevision: Bool) throws -> UiSnapshotEnvelope {
        let portableSnap = try UiJson.decode(PortableManagementSnapshot.self, from: portableJson)
        let subsJson = try UiJson.encode(portableSnap.subscriptions)
        let routesJson = try UiJson.encode(portableSnap.routes)
        let activityJson = try UiJson.encode(portableSnap.activity)
        let subs = try UiJson.decode(SubscriptionOpsSnapshot.self, from: subsJson)
        let routes = try UiJson.decode(RouteOpsSnapshot.self, from: routesJson)
        let activity = try UiJson.decode(ActivitySnapshot.self, from: activityJson)
        let mgmt = ManagementSnapshot(
            nodeId: portableSnap.nodeId,
            workspaceId: portableSnap.workspaceId,
            subscriptions: subs,
            routes: routes,
            activity: activity,
            closed: portableSnap.closed
        )
        let rev: UInt64 = {
            lock.lock()
            defer { lock.unlock() }
            if incrementRevision { revision &+= 1 }
            return revision
        }()
        return UiSnapshotEnvelope(
            decisionJson: nil,
            sequence: rev,
            viewRevision: rev,
            pendingRevision: 0,
            eventCursor: rev,
            revision: rev,
            generation: max(1, portableSnap.routeGeneration),
            json: try UiJson.encode(mgmt)
        )
    }
}

// MARK: - Direct Production Conformances on Real TroveFfiApple Handles

extension TroveUiWorkspace: UiWorkspaceDriver {
    func updateMediaStageStateDriver(
        tabId: String,
        stage: any UiMediaStageDriver,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope? {
        if let rustStage = stage as? TroveUiMediaStage {
            return try await updateMediaStageState(
                tabId: tabId,
                stage: rustStage,
                activateAudio: activateAudio
            )
        }
        guard let updateJson = try stage.workspaceStageUpdateJson(tabId: tabId, activateAudio: activateAudio) else {
            return nil
        }
        return try await dispatchJson(intentJson: updateJson)
    }
}

extension TroveUiView: UiViewDriver {}
extension TroveUiInspector: UiInspectorDriver {}
extension TroveUiActionCenter: UiActionCenterDriver {
    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        guard let rustView = view as? TroveUiView else {
            throw UiError(code: .unsupported, message: "dispatchViewRowAction requires a live TroveUiView")
        }
        return try await dispatchViewRowAction(
            view: rustView,
            target: target,
            actionKey: actionKey,
            commandId: commandId,
            payloadJson: payloadJson
        )
    }
}

extension TroveUiMediaStage: UiMediaStageDriver {
    func bindWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudioOnTransition: Bool
    ) throws {
        if let rustWorkspace = workspace as? TroveUiWorkspace {
            try bindWorkspace(
                workspace: rustWorkspace,
                tabId: tabId,
                activateAudioOnTransition: activateAudioOnTransition
            )
        }
    }

    func syncToWorkspaceDriver(
        workspace: any UiWorkspaceDriver,
        tabId: String,
        activateAudio: Bool
    ) async throws -> UiSnapshotEnvelope? {
        if let rustWorkspace = workspace as? TroveUiWorkspace {
            return try await syncToWorkspace(
                workspace: rustWorkspace,
                tabId: tabId,
                activateAudio: activateAudio
            )
        }
        guard let updateJson = try workspaceStageUpdateJson(tabId: tabId, activateAudio: activateAudio) else {
            return nil
        }
        return try await workspace.dispatchJson(intentJson: updateJson)
    }
}

extension TroveUiThumbnails: UiThumbnailsDriver {}
extension TroveUiConnection: UiConnectionDriver {}
extension TroveUiViewEditor: UiViewEditorDriver {}
extension TroveUiCoordinatorHandle: UiCoordinatorDriver {}
extension TroveUiCommandJournal: UiCommandJournalDriver {}

extension TroveUiApp: UiAppDriver {
    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver {
        try openWorkspaceWithStore(persistedJson: persistedJson, storePath: storePath)
    }

    func openActionCenterDriver() throws -> any UiActionCenterDriver {
        try openActionCenter()
    }

    func openConnectionDriver() throws -> any UiConnectionDriver {
        try openConnection()
    }

    func openThumbnailsDriver() throws -> any UiThumbnailsDriver {
        try openThumbnails()
    }

    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) throws -> (any UiCoordinatorDriver)? {
        try openCoordinator(
            persistedWorkspaceJson: persistedWorkspaceJson,
            workspaceStorePath: workspaceStorePath
        )
    }

    func openCommandJournalDriver(storageDir: String?) throws -> (any UiCommandJournalDriver)? {
        try openCommandJournal(storageDir: storageDir)
    }

    func openPortableManagementDriver(managementNodeId: String?) throws -> any UiManagementDriver {
        let handle = try openPortableManagement(managementNodeId: managementNodeId)
        return PortableManagementSessionDriver(portable: handle)
    }

    func openPortableManagementWithTransportDriver(
        managementNodeId: String?,
        transport: any UiManagementTransportCallback
    ) throws -> any UiManagementDriver {
        let handle = try openPortableManagementWithTransport(
            managementNodeId: managementNodeId,
            transport: transport
        )
        return PortableManagementSessionDriver(portable: handle)
    }

    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver {
        try await openView(sessionId: sessionId, viewId: viewId, specJson: specJson)
    }

    func openViewWithContextDriver(
        sessionId: String,
        viewId: String,
        specJson: String?,
        contextJson: String?
    ) async throws -> any UiViewDriver {
        try await openViewWithContext(
            sessionId: sessionId,
            viewId: viewId,
            specJson: specJson,
            contextJson: contextJson
        )
    }

    func openBatchViewDriver(
        sessionId: String,
        runCommandId: String,
        workIds: [String]
    ) async throws -> any UiViewDriver {
        try await openBatchView(
            sessionId: sessionId,
            runCommandId: runCommandId,
            workIds: workIds
        )
    }

    func openBatchViewWithContextDriver(
        sessionId: String,
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String],
        pendingSyncFileIds: [String]
    ) async throws -> any UiViewDriver {
        try await openBatchViewWithContext(
            sessionId: sessionId,
            runCommandId: runCommandId,
            workIds: workIds,
            batchMemberIds: batchMemberIds,
            pendingSyncFileIds: pendingSyncFileIds
        )
    }

    func openBatchViewJsonDriver(sessionId: String, batchContextJson: String) async throws -> any UiViewDriver {
        try await openBatchViewJson(sessionId: sessionId, batchContextJson: batchContextJson)
    }

    func openInspectorDriver() throws -> any UiInspectorDriver {
        try openInspector()
    }

    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver {
        try openMediaStage(paneId: paneId)
    }

    func openMediaSequenceFromViewDriver(
        stage: any UiMediaStageDriver,
        view: any UiViewDriver,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        if let rustStage = stage as? TroveUiMediaStage, let rustView = view as? TroveUiView {
            return try await openMediaSequenceFromView(
                stage: rustStage,
                view: rustView,
                anchorRowId: anchorRowId,
                anchorMemberIndex: anchorMemberIndex,
                anchorFileId: anchorFileId,
                pageLimit: pageLimit
            )
        }
        let sourceJson = try view.mediaSequenceSourceJson()
        let viewSnap = try UiJson.decode(ViewSnapshot.self, from: try view.snapshot().json)
        return try await stage.openMediaSequence(
            sessionId: viewSnap.sessionId,
            queryGeneration: viewSnap.generation,
            sourceJson: sourceJson,
            anchorRowId: anchorRowId,
            anchorMemberIndex: anchorMemberIndex,
            anchorFileId: anchorFileId,
            pageLimit: pageLimit
        )
    }

    func openMediaSequenceDriver(
        stage: any UiMediaStageDriver,
        sessionId: String,
        queryGeneration: UInt64,
        sourceJson: String,
        anchorRowId: String?,
        anchorMemberIndex: UInt32?,
        anchorFileId: String?,
        pageLimit: UInt32?
    ) async throws -> UiSnapshotEnvelope {
        if let rustStage = stage as? TroveUiMediaStage {
            return try await openMediaSequence(
                stage: rustStage,
                sessionId: sessionId,
                queryGeneration: queryGeneration,
                sourceJson: sourceJson,
                anchorRowId: anchorRowId,
                anchorMemberIndex: anchorMemberIndex,
                anchorFileId: anchorFileId,
                pageLimit: pageLimit
            )
        }
        return try await stage.openMediaSequence(
            sessionId: sessionId,
            queryGeneration: queryGeneration,
            sourceJson: sourceJson,
            anchorRowId: anchorRowId,
            anchorMemberIndex: anchorMemberIndex,
            anchorFileId: anchorFileId,
            pageLimit: pageLimit
        )
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        try await openViewEditor(existingViewId: existingViewId, canPublishMounts: canPublishMounts)
    }

    func dispatchViewRowActionDriver(
        view: any UiViewDriver,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> UiSnapshotEnvelope {
        guard let rustView = view as? TroveUiView else {
            return try await openActionCenterDriver().dispatchViewRowActionDriver(
                view: view,
                target: target,
                actionKey: actionKey,
                commandId: commandId,
                payloadJson: payloadJson
            )
        }
        return try await dispatchViewRowAction(
            view: rustView,
            target: target,
            actionKey: actionKey,
            commandId: commandId,
            payloadJson: payloadJson
        )
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        let transport = AppleManagementTransportAdapter.unixSocket(path: managementSock)
        return try openPortableManagementWithTransportDriver(managementNodeId: nil, transport: transport)
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        let transport = AppleManagementTransportAdapter.httpsConnect(endpointURL: nil, managementToken: managementToken)
        return try openPortableManagementWithTransportDriver(managementNodeId: nil, transport: transport)
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        let transport = AppleManagementTransportAdapter.httpsConnect(endpointURL: nil, managementToken: managementToken)
        return try openPortableManagementWithTransportDriver(managementNodeId: managementNodeId, transport: transport)
    }
}

// A cursor belongs to one stream reader. Commands may publish a newer full
// snapshot independently but never advance this stream's patch baseline.
struct UiRowCursor<Model: UiRowModel> {
    typealias Delivery = (envelope: UiSnapshotEnvelope, model: Model)
    private var session: String?
    private var generation: UInt64 = 0
    private var revision: UInt64 = 0
    private var baseline: Model?
    private var retired = Set<String>()

    private enum Invalid: Error { case frame }

    mutating func receive(_ frame: UiRowFrame, reload: () throws -> UiSnapshotEnvelope) throws -> Delivery? {
        let envelope = frame.snapshot
        guard UUID(uuidString: frame.sessionId) != nil, !retired.contains(frame.sessionId) else { return nil }
        let same = session == frame.sessionId
        if same && outdated(envelope) { return nil }
        do {
            var model = try UiJson.decode(Model.self, from: envelope.json)
            if let base = frame.base {
                guard same, generation == envelope.generation, revision == base,
                      base < UInt64.max, envelope.revision == base + 1, let baseline,
                      model.canApplyRows(from: baseline) else { throw Invalid.frame }
                let lists = try Self.merge(frame.lists, header: model, previous: baseline)
                model.installRowLists(lists)
            } else if !frame.lists.isEmpty {
                throw Invalid.frame
            }
            return commit(envelope, model, frame.sessionId)
        } catch {
            // A new authoritative snapshot can already be ahead of the bad
            // frame. Never apply the discarded batch on top of that snapshot.
            let current = try reload()
            if session != nil && outdated(current) { return nil }
            let model = try UiJson.decode(Model.self, from: current.json)
            return commit(current, model, session ?? frame.sessionId)
        }
    }

    private func outdated(_ next: UiSnapshotEnvelope) -> Bool {
        next.generation < generation || (next.generation == generation && next.revision <= revision)
    }

    private mutating func commit(_ envelope: UiSnapshotEnvelope, _ model: Model, _ id: String) -> Delivery {
        if let session, session != id { retired.insert(session) }
        session = id
        generation = envelope.generation
        revision = envelope.revision
        baseline = model
        return (envelope, model)
    }

    private static func merge(_ batches: [UiRowBatch], header: Model, previous: Model) throws -> [[Model.Row]] {
        let old = previous.rowLists
        var lists = header.rowLists
        guard old.count == lists.count, batches.count == lists.count,
              lists.allSatisfy({ $0.isEmpty }) else { throw Invalid.frame }
        var seen = Set<Int>()
        for batch in batches {
            let index = batch.column.map { Int($0) + 1 } ?? 0
            guard lists.indices.contains(index), seen.insert(index).inserted else { throw Invalid.frame }
            let source = old[index]
            guard source.count == Int(batch.beforeCount) else { throw Invalid.frame }
            let size = Int(batch.afterCount)
            var rows: [Model.Row] = []
            for run in batch.runs {
                let count = Int(run.count)
                guard count > 0, count <= size - rows.count else { throw Invalid.frame }
                switch (run.start, run.json) {
                case let (.some(offset), nil):
                    let start = Int(offset)
                    guard start <= source.count, count <= source.count - start else { throw Invalid.frame }
                    if start == 0 && count == source.count && count == size {
                        rows = source
                    } else {
                        rows.append(contentsOf: source[start..<(start + count)])
                    }
                case let (nil, .some(json)):
                    let inserted = try UiJson.decode([Model.Row].self, from: json)
                    guard inserted.count == count else { throw Invalid.frame }
                    rows.append(contentsOf: inserted)
                default:
                    throw Invalid.frame
                }
            }
            guard rows.count == size else { throw Invalid.frame }
            lists[index] = rows
        }
        return lists
    }
}
