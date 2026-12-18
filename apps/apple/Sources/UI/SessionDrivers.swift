import Foundation
import TroveFfiApple

/// Thin Sendable protocol abstractions over `TroveFfiApple`'s UniFFI UI session classes.
/// Production code always passes real `TroveUiApp` / `TroveUi*` handles; tests may also
/// inject deterministic in-memory Rust-contract drivers when no provisioned DB is present.

protocol UiWorkspaceDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String
    func persistJson() throws -> String
    func lastPersistError() -> String?
    func close() async throws -> UiCloseReport
}

protocol UiViewDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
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
    func close() async throws -> UiCloseReport
}

protocol UiMediaStageDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func activeMedia() -> TroveLibraryMedia?
    func pendingWorkJson() throws -> String
    func completeWorkJson(taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiThumbnailsDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func pendingWorkJson() throws -> String
    func completeWorkJson(taskId: UInt64, replyJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiConnectionDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiViewEditorDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiManagementDriver: AnyObject, Sendable {
    func snapshot() throws -> UiSnapshotEnvelope
    func states() -> UniFfiStream<UiSnapshotEnvelope>
    func facts() -> UniFfiStream<UiFactEvent>
    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope
    func close() async throws -> UiCloseReport
}

protocol UiAppDriver: AnyObject, Sendable {
    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver
    func openActionCenterDriver() throws -> any UiActionCenterDriver
    func openConnectionDriver() throws -> any UiConnectionDriver
    func openThumbnailsDriver() throws -> any UiThumbnailsDriver
    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver
    func openViewWithContextDriver(sessionId: String, viewId: String, specJson: String?, contextJson: String?) async throws -> any UiViewDriver
    func openBatchViewDriver(sessionId: String, runCommandId: String, workIds: [String]) async throws -> any UiViewDriver
    func openInspectorDriver() throws -> any UiInspectorDriver
    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver
    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver
    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver
    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver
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

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        throw UiHostError.viewEditorUnavailable
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        throw UiHostError.managementUnavailable
    }
}

// MARK: - Direct Production Conformances on Real TroveFfiApple Handles

extension TroveUiWorkspace: UiWorkspaceDriver {}
extension TroveUiView: UiViewDriver {}
extension TroveUiInspector: UiInspectorDriver {}
extension TroveUiActionCenter: UiActionCenterDriver {}
extension TroveUiMediaStage: UiMediaStageDriver {}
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

    func openInspectorDriver() throws -> any UiInspectorDriver {
        try openInspector()
    }

    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver {
        try openMediaStage(paneId: paneId)
    }

    func openViewEditorDriver(existingViewId: String?, canPublishMounts: Bool) async throws -> any UiViewEditorDriver {
        try await openViewEditor(existingViewId: existingViewId, canPublishMounts: canPublishMounts)
    }

    func attachManagementUnixDriver(managementSock: String, workspaceId: String) throws -> any UiManagementDriver {
        try attachManagementUnix(managementSock: managementSock, workspaceId: workspaceId)
    }

    func attachManagementPairedDriver(managementToken: String, workspaceId: String) throws -> any UiManagementDriver {
        try attachManagementPaired(managementToken: managementToken, workspaceId: workspaceId)
    }
}
