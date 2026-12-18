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

protocol UiAppDriver: AnyObject, Sendable {
    func openWorkspaceDriver(persistedJson: String?, storePath: String?) throws -> any UiWorkspaceDriver
    func openActionCenterDriver() throws -> any UiActionCenterDriver
    func openConnectionDriver() throws -> any UiConnectionDriver
    func openThumbnailsDriver() throws -> any UiThumbnailsDriver
    func openViewDriver(sessionId: String, viewId: String, specJson: String?) async throws -> any UiViewDriver
    func openInspectorDriver() throws -> any UiInspectorDriver
    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver
    func listViewsJson() async throws -> String
    func searchReadinessJson() async throws -> String
    func close() async throws -> UiCloseReport
}

// MARK: - Direct Production Conformances on Real TroveFfiApple Handles

extension TroveUiWorkspace: UiWorkspaceDriver {}
extension TroveUiView: UiViewDriver {}
extension TroveUiInspector: UiInspectorDriver {}
extension TroveUiActionCenter: UiActionCenterDriver {}
extension TroveUiMediaStage: UiMediaStageDriver {}
extension TroveUiThumbnails: UiThumbnailsDriver {}
extension TroveUiConnection: UiConnectionDriver {}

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

    func openInspectorDriver() throws -> any UiInspectorDriver {
        try openInspector()
    }

    func openMediaStageDriver(paneId: String) throws -> any UiMediaStageDriver {
        try openMediaStage(paneId: paneId)
    }
}
