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
    func close() async throws -> UiCloseReport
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
extension TroveUiManagement: UiManagementDriver {}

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
        try attachManagementUnix(managementSock: managementSock, workspaceId: workspaceId)
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        try attachManagementPaired(managementToken: managementToken, workspaceId: workspaceId)
    }

    func attachManagementPairedLibraryDriver(
        managementNodeId: String,
        pairedLibrary: TroveLibrary,
        managementToken: String,
        workspaceId: String
    ) async throws -> any UiManagementDriver {
        try await attachManagementPairedLibrary(
            managementNodeId: managementNodeId,
            pairedLibrary: pairedLibrary,
            managementToken: managementToken,
            workspaceId: workspaceId
        )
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
