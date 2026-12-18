import CoreGraphics
import Foundation
import TroveFfiApple
import UIKit

/// Launch configuration parsed from process arguments for daemon, local library, or fixture startup.
struct TroveLaunchConfiguration: Sendable, Equatable {
    let platformSock: String?
    let managementSock: String?
    let workspaceId: String
    let fileGrantToken: String?
    let mediaCacheRoot: String
    let libraryRoot: String?
    let pairingId: String?
    let fixturePath: String?
    let storeDir: String
    let nodeId: String

    static func fromProcessArguments(_ arguments: [String] = ProcessInfo.processInfo.arguments) -> TroveLaunchConfiguration {
        func value(after flag: String) -> String? {
            guard let index = arguments.firstIndex(of: flag), index + 1 < arguments.count else {
                return nil
            }
            return arguments[index + 1]
        }

        let appSupport = FileManager.default
            .urls(for: .applicationSupportDirectory, in: .userDomainMask)
            .first?
            .appendingPathComponent("Trove", isDirectory: true)
            ?? FileManager.default.temporaryDirectory.appendingPathComponent("Trove", isDirectory: true)
        let caches = FileManager.default
            .urls(for: .cachesDirectory, in: .userDomainMask)
            .first?
            .appendingPathComponent("TroveMediaCache", isDirectory: true)
            ?? FileManager.default.temporaryDirectory.appendingPathComponent("TroveMediaCache", isDirectory: true)

        return TroveLaunchConfiguration(
            platformSock: value(after: "-trove-platform-sock"),
            managementSock: value(after: "-trove-management-sock"),
            workspaceId: value(after: "-trove-workspace") ?? "default",
            fileGrantToken: value(after: "-trove-grant"),
            mediaCacheRoot: value(after: "-trove-cache-root") ?? caches.path,
            libraryRoot: value(after: "-trove-library-root"),
            pairingId: value(after: "-trove-pairing"),
            fixturePath: value(after: "-trove-fixture"),
            storeDir: value(after: "-trove-store-dir") ?? appSupport.path,
            nodeId: value(after: "-trove-node-id") ?? "apple-\(ProcessInfo.processInfo.hostName)"
        )
    }

    var workspaceStorePath: String {
        URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("workspace-\(workspaceId).json")
            .path
    }

    var commandStorePath: String {
        URL(fileURLWithPath: storeDir, isDirectory: true)
            .appendingPathComponent("commands-\(workspaceId).json")
            .path
    }
}

/// Ordered audio/playback directive recorded strictly in the sequence executed by `UiHostController`.
enum AudioDirectiveEvent: Sendable, Equatable {
    case muteAudioPane(paneId: String)
    case applyAudioState(paneId: String, volume: Float, effectiveMuted: Bool)
    case stopAudioTrack(paneId: String)
    case pauseMediaPane(paneId: String)
    case resumeMediaPane(paneId: String, positionMs: UInt64)
}

/// Implemented by every mounted `MediaStageViewController` so `UiHostController` can enforce
/// ordered audio ownership transitions, background pausing, auth-revocation detach, and multi-phase cooperative close drain.
@MainActor
protocol MediaStageDrainParticipant: AnyObject {
    var mediaPaneId: String { get }
    func applyMuteAudioImmediately() async
    func applyAudioState(volume: Float, effectiveMuted: Bool) async
    func stopAudioTrackImmediately() async
    func pauseMediaFromWorkspace()
    func resumeMediaFromWorkspace(positionMs: UInt64)
    func openMediaBindingFromWorkspace(_ binding: MediaPaneBinding, tabId: String)
    func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String)
    func detachProtectedMediaForAuthRevocation() async
    func drainForClose() async -> [String]
}

extension MediaStageDrainParticipant {
    func openMediaSequenceFromWorkspace(_ sequence: MediaSequence, groupIndex: Int, memberIndex: Int, tabId: String) {
        // Default fallback when a participant only implements single-binding open.
        switch sequence {
        case let .works(groups) where groups.indices.contains(groupIndex) && groups[groupIndex].members.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(groups[groupIndex].members[memberIndex].asPaneBinding, tabId: tabId)
        case let .similarClusters(clusters) where clusters.indices.contains(groupIndex) && clusters[groupIndex].members.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(clusters[groupIndex].members[memberIndex].target.asPaneBinding, tabId: tabId)
        case let .flat(items) where items.indices.contains(memberIndex):
            openMediaBindingFromWorkspace(items[memberIndex].asPaneBinding, tabId: tabId)
        default:
            break
        }
    }

    func detachProtectedMediaForAuthRevocation() async {
        await stopAudioTrackImmediately()
        pauseMediaFromWorkspace()
    }
}

/// Monotonic `(generation, revision)` watermark rejecting out-of-order or stale snapshot envelopes.
struct EnvelopeWatermark: Sendable, Equatable {
    private(set) var generation: UInt64 = 0
    private(set) var revision: UInt64 = 0
    private(set) var hasReceived: Bool = false

    mutating func shouldAccept(revision newRevision: UInt64, generation newGeneration: UInt64) -> Bool {
        if !hasReceived {
            hasReceived = true
            generation = newGeneration
            revision = newRevision
            return true
        }
        if newGeneration < generation {
            return false
        }
        if newGeneration == generation && newRevision < revision {
            return false
        }
        generation = newGeneration
        revision = newRevision
        return true
    }
}

enum UiHostError: Error, LocalizedError, Sendable {
    case managementUnavailable
    case viewEditorUnavailable
    case alreadyClosed

    var errorDescription: String? {
        switch self {
        case .managementUnavailable:
            return "Management sessions require a live TroveUiApp connection."
        case .viewEditorUnavailable:
            return "View editor requires a live TroveUiApp connection."
        case .alreadyClosed:
            return "UiHostController has already been closed."
        }
    }
}

/// Central `@MainActor` coordinator bridging Rust `TroveUiApp` / `TroveUi*` streams and pure UIKit controllers.
/// Owns NO business state or layout math: it decodes immutable Rust snapshots, dispatches typed JSON intents,
/// propagates cross-session Rust facts, enforces ordered audio directives, and runs cooperative close drain.
@MainActor
final class UiHostController {
    let appDriver: any UiAppDriver
    let library: TroveLibrary?
    let uiApp: TroveUiApp?
    let launchConfiguration: TroveLaunchConfiguration?

    let workspaceDriver: any UiWorkspaceDriver
    let actionCenterDriver: any UiActionCenterDriver
    let connectionDriver: any UiConnectionDriver
    let thumbnailsDriver: any UiThumbnailsDriver

    private(set) var workspaceSnapshot: WorkspaceSnapshot?
    private(set) var actionCenterSnapshot: ActionCenterSnapshot?
    private(set) var connectionSnapshot: ConnectionSnapshot?
    private(set) var thumbnailSnapshot: ThumbnailWindowSnapshot?
    private(set) var managementSnapshot: ManagementSnapshot?
    private(set) var viewsCatalog: ViewListEnvelope = .init()
    private(set) var lastErrorMessage: String?
    private(set) var isClosed = false
    private(set) var isAuthorizationRevoked = false
    private var closeTask: Task<UiCloseReport, Never>?

    private(set) var managementDriver: (any UiManagementDriver)?
    private var managementAttachmentGeneration: UInt64 = 0
    private var managementWatermark = EnvelopeWatermark()
    private var managementTasks: [Task<Void, Never>] = []
    private var lastSyncedJobsBadge: JobsBadge?

    /// Optional injectable factory for `UiViewEditorDriver` (production defaults to `appDriver.openViewEditorDriver`).
    var viewEditorDriverFactory: ((String?, Bool) async throws -> any UiViewEditorDriver)?

    /// Optional injectable thumbnail decoder for tests (production decodes via `TroveLibrary.openMediaTarget` + `AppleImagePipeline`).
    var thumbnailDecoder: (@Sendable (ThumbnailRequest) async throws -> (CGImage, UInt64))?

    /// Whether the current workspace/user is permitted to publish Finder directory mounts in the View Editor.
    var canPublishMounts: Bool = false

    /// Ordered execution log of workspace audio/playback work directives (verified in tests for B04).
    private(set) var audioEventLog: [AudioDirectiveEvent] = []

    // Per-pane / per-session driver registries.
    private var viewDrivers: [String: any UiViewDriver] = [:]
    private var viewSnapshots: [String: ViewSnapshot] = [:]
    private var viewWatermarks: [String: EnvelopeWatermark] = [:]
    private var viewTasks: [String: [Task<Void, Never>]] = [:]

    private var inspectorDrivers: [String: any UiInspectorDriver] = [:]
    private var inspectorSnapshots: [String: InspectorSnapshot] = [:]
    private var inspectorWatermarks: [String: EnvelopeWatermark] = [:]
    private var inspectorTasks: [String: [Task<Void, Never>]] = [:]

    private var mediaStageDrivers: [String: any UiMediaStageDriver] = [:]
    private var mediaStageSnapshots: [String: MediaStageSnapshot] = [:]
    private var mediaStageWatermarks: [String: EnvelopeWatermark] = [:]
    private var mediaStageTasks: [String: [Task<Void, Never>]] = [:]

    private var mediaParticipants: [String: WeakMediaParticipant] = [:]
    /// Strongly retains retiring media stage controllers until both native drain and Rust `UiCloseReport` settle (3A-P0-2).
    private var retiringMediaParticipants: [String: any MediaStageDrainParticipant] = [:]

    /// Pending resolved media sequence cached on `media_open_ready` so `open_media_in_pane` preserves Work/member navigation (3A-P1-5).
    private struct PendingResolvedSequence {
        let sequence: MediaSequence
        let groupIndex: Int
        let memberIndex: Int
    }
    private var pendingMediaSequencesByFileKey: [String: PendingResolvedSequence] = [:]

    /// Authorized imported batch work IDs keyed by `runCommandId` so `batch:<runId>` tabs open via `openBatchView` (3B-P1-18).
    private var pendingBatchWorkIdsByRunId: [String: [String]] = [:]

    /// Per-pane gallery thumbnail viewports aggregated into the shared Rust `ThumbnailWindowSession` (3A-P1-15).
    private var galleryViewportsByPane: [String: (visible: [ThumbnailRequest], prefetch: [ThumbnailRequest])] = [:]
    private var aggregatedThumbnailGeneration: UInt64 = 0
    private var handledThumbnailTaskIds: Set<UInt64> = []
    private var activeThumbnailTasks: [UInt64: Task<Void, Never>] = [:]
    private var leaseKeyByLeaseId: [String: ThumbnailKey] = [:]
    private(set) var decodedThumbnails: [ThumbnailKey: UIImage] = [:]

    /// Active view editors registered so auth revocation can immediately close & clear them (3A-P0-1).
    private var activeViewEditorInvalidators: [UUID: @MainActor () async -> Void] = [:]

    private var workspaceWatermark = EnvelopeWatermark()
    private var actionCenterWatermark = EnvelopeWatermark()
    private var connectionWatermark = EnvelopeWatermark()
    private var thumbnailWatermark = EnvelopeWatermark()

    private var coreTasks: [Task<Void, Never>] = []
    private var isBackgrounded = false

    // Multi-observer registrations.
    private var workspaceObservers: [UUID: (WorkspaceSnapshot) -> Void] = [:]
    private var actionCenterObservers: [UUID: (ActionCenterSnapshot) -> Void] = [:]
    private var connectionObservers: [UUID: (ConnectionSnapshot) -> Void] = [:]
    private var thumbnailObservers: [UUID: (ThumbnailWindowSnapshot) -> Void] = [:]
    private var thumbnailImageObservers: [UUID: (ThumbnailKey, UIImage?) -> Void] = [:]
    private var managementObservers: [UUID: (ManagementSnapshot) -> Void] = [:]
    private var managementClearedObservers: [UUID: () -> Void] = [:]
    private var viewsCatalogObservers: [UUID: (ViewListEnvelope) -> Void] = [:]
    private var conflictObservers: [UUID: (ConflictRequiresReloadFact) -> Void] = [:]
    private var authRevokedObservers: [UUID: (String) -> Void] = [:]
    private var viewObservers: [String: [UUID: (ViewSnapshot) -> Void]] = [:]
    private var inspectorObservers: [String: [UUID: (InspectorSnapshot) -> Void]] = [:]
    private var inspectorWriteRejectedObservers: [String: [UUID: (String, String) -> Void]] = [:]
    private var mediaStageObservers: [String: [UUID: (MediaStageSnapshot) -> Void]] = [:]
    private var mediaWorkObservers: [String: [UUID: (PendingMediaStageWork) -> Void]] = [:]
    private var mediaCancelObservers: [String: [UUID: (UInt64) -> Void]] = [:]

    // MARK: - Wave 3B Extension Hooks

    /// Invoked when the user triggers `+ New View` or `Edit View` (passes `nil` for new view or `viewId` to edit).
    var onOpenViewEditor: ((String?) -> Void)?

    /// Invoked when the user selects `Subscriptions`, `Routes`, or `Jobs` management section.
    var onOpenManagementSection: ((ManagementSection) -> Void)?

    /// Optional error presentation hook for surfacing fatal quit/dispatch errors to the active scene.
    var onErrorPresented: ((String) -> Void)?

    private final class WeakMediaParticipant {
        weak var value: (any MediaStageDrainParticipant)?
        init(_ value: any MediaStageDrainParticipant) { self.value = value }
    }

    // MARK: - Initialization & Production Factories

    init(
        appDriver: any UiAppDriver,
        library: TroveLibrary? = nil,
        uiApp: TroveUiApp? = nil,
        launchConfiguration: TroveLaunchConfiguration? = nil,
        persistedWorkspaceJson: String? = nil,
        workspaceStorePath: String? = nil
    ) throws {
        self.appDriver = appDriver
        self.library = library
        self.uiApp = uiApp
        self.launchConfiguration = launchConfiguration

        let storePath = workspaceStorePath ?? launchConfiguration?.workspaceStorePath
        let persisted = persistedWorkspaceJson ?? Self.loadPersistedWorkspace(at: storePath)

        self.workspaceDriver = try appDriver.openWorkspaceDriver(persistedJson: persisted, storePath: storePath)
        self.actionCenterDriver = try appDriver.openActionCenterDriver()
        self.connectionDriver = try appDriver.openConnectionDriver()
        self.thumbnailsDriver = try appDriver.openThumbnailsDriver()

        bootstrapInitialSnapshots()
        startCoreStreams()
    }

    /// Connects to a running local/remote Trove daemon over Unix sockets and initializes `TroveUiApp`.
    static func connectDaemon(configuration: TroveLaunchConfiguration) async throws -> UiHostController {
        guard let platformSock = configuration.platformSock else {
            throw UiError(code: .invalidArgument, message: "Missing -trove-platform-sock argument")
        }
        try FileManager.default.createDirectory(
            atPath: configuration.storeDir,
            withIntermediateDirectories: true
        )
        try FileManager.default.createDirectory(
            atPath: configuration.mediaCacheRoot,
            withIntermediateDirectories: true
        )
        let location: LibraryLocation = configuration.pairingId.map { .pair(pairingId: $0) } ?? .local
        let library = try await TroveLibrary.connectDaemon(
            platformSock: platformSock,
            managementSock: configuration.managementSock,
            workspaceId: configuration.workspaceId,
            fileGrantToken: configuration.fileGrantToken,
            mediaCacheRoot: configuration.mediaCacheRoot,
            location: location
        )
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: configuration.commandStorePath
        )
        let controller = try UiHostController(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration
        )
        await controller.reloadViewsCatalog()
        return controller
    }

    /// Opens an existing local Trove library root and initializes `TroveUiApp`.
    static func openExisting(configuration: TroveLaunchConfiguration) async throws -> UiHostController {
        guard let libraryRoot = configuration.libraryRoot else {
            throw UiError(code: .invalidArgument, message: "Missing -trove-library-root argument")
        }
        try FileManager.default.createDirectory(
            atPath: configuration.storeDir,
            withIntermediateDirectories: true
        )
        let location: LibraryLocation = configuration.pairingId.map { .pair(pairingId: $0) } ?? .local
        let library = try await TroveLibrary.openExisting(
            root: libraryRoot,
            workspaceId: configuration.workspaceId,
            location: location
        )
        let uiApp = try TroveUiApp.fromLibrary(
            library: library,
            nodeId: configuration.nodeId,
            commandStorePath: configuration.commandStorePath
        )
        let controller = try UiHostController(
            appDriver: uiApp,
            library: library,
            uiApp: uiApp,
            launchConfiguration: configuration
        )
        await controller.reloadViewsCatalog()
        return controller
    }

    private static func loadPersistedWorkspace(at path: String?) -> String? {
        guard let path, FileManager.default.fileExists(atPath: path) else { return nil }
        return try? String(contentsOfFile: path, encoding: .utf8)
    }

    // MARK: - Initial Snapshot Bootstrap & Core Stream Loops

    private func bootstrapInitialSnapshots() {
        if let env = try? workspaceDriver.snapshot() {
            applyWorkspaceEnvelope(env)
        }
        if let env = try? actionCenterDriver.snapshot() {
            applyActionCenterEnvelope(env)
        }
        if let env = try? connectionDriver.snapshot() {
            applyConnectionEnvelope(env)
        }
        if let env = try? thumbnailsDriver.snapshot() {
            applyThumbnailEnvelope(env)
        }
    }

    private func startCoreStreams() {
        let wsStates = workspaceDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in wsStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyWorkspaceEnvelope(envelope)
                }
            } catch {}
        })

        let wsFacts = workspaceDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in wsFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleWorkspaceFact(fact)
                }
            } catch {}
        })

        let acStates = actionCenterDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in acStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyActionCenterEnvelope(envelope)
                }
            } catch {}
        })

        let acFacts = actionCenterDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in acFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleActionCenterFact(fact)
                }
            } catch {}
        })

        let connStates = connectionDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in connStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyConnectionEnvelope(envelope)
                }
            } catch {}
        })

        let connFacts = connectionDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in connFacts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleConnectionFact(fact)
                }
            } catch {}
        })

        let thumbStates = thumbnailsDriver.states()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await envelope in thumbStates {
                    guard let self, !Task.isCancelled else { break }
                    self.applyThumbnailEnvelope(envelope)
                }
            } catch {}
        })

        let thumbFacts = thumbnailsDriver.facts()
        coreTasks.append(Task { @MainActor [weak self] in
            do {
                for try await fact in thumbFacts {
                    guard let self, !Task.isCancelled else { break }
                    self.handleThumbnailFact(fact)
                }
            } catch {}
        })
    }

    // MARK: - Envelope Application (Stale Revision/Generation Guard)

    private func applyWorkspaceEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard workspaceWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(WorkspaceSnapshot.self, from: envelope.json) else {
            return
        }
        workspaceSnapshot = decoded
        for observer in workspaceObservers.values {
            observer(decoded)
        }
    }

    private func applyActionCenterEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard actionCenterWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ActionCenterSnapshot.self, from: envelope.json) else {
            return
        }
        actionCenterSnapshot = decoded
        for observer in actionCenterObservers.values {
            observer(decoded)
        }
    }

    private func applyConnectionEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard connectionWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ConnectionSnapshot.self, from: envelope.json) else {
            return
        }
        connectionSnapshot = decoded
        if decoded.phase == .connected {
            isAuthorizationRevoked = false
        }
        for observer in connectionObservers.values {
            observer(decoded)
        }
        if decoded.phase == .unauthorized && !isAuthorizationRevoked {
            let reason = decoded.lastError?.message ?? "Authorization revoked"
            Task { @MainActor [weak self] in
                await self?.handleAuthorizationRevoked(reason: reason)
            }
        }
    }

    private func applyThumbnailEnvelope(_ envelope: UiSnapshotEnvelope) {
        guard thumbnailWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ThumbnailWindowSnapshot.self, from: envelope.json) else {
            return
        }
        thumbnailSnapshot = decoded
        for pending in decoded.pendingWork {
            enqueueThumbnailWork(pending)
        }
        for observer in thumbnailObservers.values {
            observer(decoded)
        }
    }

    // MARK: - Observer Registration API

    @discardableResult
    func observeWorkspace(_ handler: @escaping (WorkspaceSnapshot) -> Void) -> UUID {
        let token = UUID()
        workspaceObservers[token] = handler
        if let snapshot = workspaceSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeWorkspaceObserver(_ token: UUID) {
        workspaceObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeActionCenter(_ handler: @escaping (ActionCenterSnapshot) -> Void) -> UUID {
        let token = UUID()
        actionCenterObservers[token] = handler
        if let snapshot = actionCenterSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeActionCenterObserver(_ token: UUID) {
        actionCenterObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeConnection(_ handler: @escaping (ConnectionSnapshot) -> Void) -> UUID {
        let token = UUID()
        connectionObservers[token] = handler
        if let snapshot = connectionSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeConnectionObserver(_ token: UUID) {
        connectionObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeThumbnails(_ handler: @escaping (ThumbnailWindowSnapshot) -> Void) -> UUID {
        let token = UUID()
        thumbnailObservers[token] = handler
        if let snapshot = thumbnailSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeThumbnailObserver(_ token: UUID) {
        thumbnailObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeThumbnailImage(_ handler: @escaping (ThumbnailKey, UIImage?) -> Void) -> UUID {
        let token = UUID()
        thumbnailImageObservers[token] = handler
        return token
    }

    func removeThumbnailImageObserver(_ token: UUID) {
        thumbnailImageObservers.removeValue(forKey: token)
    }

    func decodedThumbnail(for key: ThumbnailKey) -> UIImage? {
        decodedThumbnails[key]
    }

    @discardableResult
    func observeManagement(_ handler: @escaping (ManagementSnapshot) -> Void) -> UUID {
        let token = UUID()
        managementObservers[token] = handler
        if let snapshot = managementSnapshot {
            handler(snapshot)
        }
        return token
    }

    func removeManagementObserver(_ token: UUID) {
        managementObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeManagementCleared(_ handler: @escaping () -> Void) -> UUID {
        let token = UUID()
        managementClearedObservers[token] = handler
        return token
    }

    func removeManagementClearedObserver(_ token: UUID) {
        managementClearedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func registerActiveViewEditorInvalidator(_ invalidator: @escaping @MainActor () async -> Void) -> UUID {
        let token = UUID()
        activeViewEditorInvalidators[token] = invalidator
        return token
    }

    func unregisterActiveViewEditorInvalidator(_ token: UUID) {
        activeViewEditorInvalidators.removeValue(forKey: token)
    }

    @discardableResult
    func observeViewsCatalog(_ handler: @escaping (ViewListEnvelope) -> Void) -> UUID {
        let token = UUID()
        viewsCatalogObservers[token] = handler
        handler(viewsCatalog)
        return token
    }

    func removeViewsCatalogObserver(_ token: UUID) {
        viewsCatalogObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeConflict(_ handler: @escaping (ConflictRequiresReloadFact) -> Void) -> UUID {
        let token = UUID()
        conflictObservers[token] = handler
        return token
    }

    func removeConflictObserver(_ token: UUID) {
        conflictObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeAuthRevoked(_ handler: @escaping (String) -> Void) -> UUID {
        let token = UUID()
        authRevokedObservers[token] = handler
        return token
    }

    func removeAuthRevokedObserver(_ token: UUID) {
        authRevokedObservers.removeValue(forKey: token)
    }

    @discardableResult
    func observeView(sessionId: String, _ handler: @escaping (ViewSnapshot) -> Void) -> UUID {
        let token = UUID()
        viewObservers[sessionId, default: [:]][token] = handler
        if let snapshot = viewSnapshots[sessionId] {
            handler(snapshot)
        }
        return token
    }

    func removeViewObserver(sessionId: String, token: UUID) {
        viewObservers[sessionId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeInspector(paneId: String, _ handler: @escaping (InspectorSnapshot) -> Void) -> UUID {
        let token = UUID()
        inspectorObservers[paneId, default: [:]][token] = handler
        if let snapshot = inspectorSnapshots[paneId] {
            handler(snapshot)
        }
        return token
    }

    func removeInspectorObserver(paneId: String, token: UUID) {
        inspectorObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeInspectorWriteRejected(paneId: String, _ handler: @escaping (String, String) -> Void) -> UUID {
        let token = UUID()
        inspectorWriteRejectedObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeInspectorWriteRejectedObserver(paneId: String, token: UUID) {
        inspectorWriteRejectedObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaStage(paneId: String, _ handler: @escaping (MediaStageSnapshot) -> Void) -> UUID {
        let token = UUID()
        mediaStageObservers[paneId, default: [:]][token] = handler
        if let snapshot = mediaStageSnapshots[paneId] {
            handler(snapshot)
        }
        return token
    }

    func removeMediaStageObserver(paneId: String, token: UUID) {
        mediaStageObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaWork(paneId: String, _ handler: @escaping (PendingMediaStageWork) -> Void) -> UUID {
        let token = UUID()
        mediaWorkObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeMediaWorkObserver(paneId: String, token: UUID) {
        mediaWorkObservers[paneId]?.removeValue(forKey: token)
    }

    @discardableResult
    func observeMediaTaskCancelled(paneId: String, _ handler: @escaping (UInt64) -> Void) -> UUID {
        let token = UUID()
        mediaCancelObservers[paneId, default: [:]][token] = handler
        return token
    }

    func removeMediaTaskCancelledObserver(paneId: String, token: UUID) {
        mediaCancelObservers[paneId]?.removeValue(forKey: token)
    }

    // MARK: - Media Participant Registry & Dynamic Tab Resolution

    func registerMediaParticipant(_ participant: any MediaStageDrainParticipant) {
        mediaParticipants[participant.mediaPaneId] = WeakMediaParticipant(participant)
    }

    func unregisterMediaParticipant(paneId: String) {
        mediaParticipants.removeValue(forKey: paneId)
    }

    /// Strongly retains a retiring media participant BEFORE its view controller is removed from the hierarchy (3A-P0-2).
    func retainMediaParticipantForRetirement(paneId: String, participant: (any MediaStageDrainParticipant)? = nil) {
        if let participant {
            retiringMediaParticipants[paneId] = participant
        } else if let current = mediaParticipants[paneId]?.value {
            retiringMediaParticipants[paneId] = current
        }
    }

    func hasMediaStageDriver(paneId: String) -> Bool {
        mediaStageDrivers[paneId] != nil
    }

    /// Resolves the live owning tab ID for a pane across reparenting/reorganization (3A-P1-7).
    func currentTabId(forPaneId paneId: String) -> String? {
        workspaceSnapshot?.tabs.values.first(where: { $0.root.findPane(paneId) != nil })?.tabId
    }

    func clearAudioEventLog() {
        audioEventLog.removeAll()
    }

    // MARK: - Device-Local List Column Preferences Persistence (3A-P1-13)

    private func listColumnPrefsDefaultsKey(forViewId viewId: String) -> String {
        let wsId = workspaceSnapshot?.workspaceId ?? launchConfiguration?.workspaceId ?? "default"
        return "trove.listColumnPrefs.\(wsId).\(viewId)"
    }

    func saveListColumnPreferences(_ prefs: ListColumnPreferences, forViewId viewId: String) {
        guard !prefs.columns.isEmpty, let json = try? UiJson.encode(prefs) else { return }
        UserDefaults.standard.set(json, forKey: listColumnPrefsDefaultsKey(forViewId: viewId))
    }

    func loadListColumnPreferences(forViewId viewId: String) -> ListColumnPreferences? {
        guard let json = UserDefaults.standard.string(forKey: listColumnPrefsDefaultsKey(forViewId: viewId)) else {
            return nil
        }
        return try? UiJson.decode(ListColumnPreferences.self, from: json)
    }

    func registerPendingBatchWorkIds(runCommandId: String, workIds: [String]) {
        let key = runCommandId.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !key.isEmpty, !workIds.isEmpty else { return }
        pendingBatchWorkIdsByRunId[key] = workIds
    }

    // MARK: - Session Acquisition (Per-Pane View / Inspector / MediaStage)

    @discardableResult
    func ensureViewSession(
        sessionId: String,
        viewId: String,
        specJson: String? = nil,
        contextJson: String? = nil
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existing = viewSnapshots[sessionId] {
            return existing
        }
        if viewDrivers[sessionId] == nil {
            if viewId.hasPrefix("batch:") {
                let runId = String(viewId.dropFirst("batch:".count)).trimmingCharacters(in: .whitespacesAndNewlines)
                if let workIds = pendingBatchWorkIdsByRunId[runId], !workIds.isEmpty {
                    return try await openBatchViewSession(
                        sessionId: sessionId,
                        runCommandId: runId,
                        workIds: workIds
                    )
                }
            }
            let effectiveContextJson: String?
            if let contextJson {
                effectiveContextJson = contextJson
            } else if let savedPrefs = loadListColumnPreferences(forViewId: viewId) {
                let payload = ViewOpenContextPayload(listColumnPrefs: savedPrefs)
                effectiveContextJson = try? UiJson.encode(payload)
            } else {
                effectiveContextJson = nil
            }

            let driver: any UiViewDriver
            let openedWithContext: Bool
            if let effectiveContextJson {
                driver = try await appDriver.openViewWithContextDriver(
                    sessionId: sessionId,
                    viewId: viewId,
                    specJson: specJson,
                    contextJson: effectiveContextJson
                )
                openedWithContext = true
            } else {
                driver = try await appDriver.openViewDriver(
                    sessionId: sessionId,
                    viewId: viewId,
                    specJson: specJson
                )
                openedWithContext = false
            }

            attachViewDriver(sessionId: sessionId, driver: driver)

            // 3A-P1-1: Immediately request initial page when opening without context restoration.
            if !openedWithContext, viewSnapshots[sessionId]?.phase == .idle {
                _ = await dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
            }
        }
        return viewSnapshots[sessionId]
    }

    /// Opens a real Rust-backed Works ViewSession strictly scoped to authorized imported batch work IDs (3B-P1-18).
    @discardableResult
    func openBatchViewSession(
        sessionId: String,
        runCommandId: String,
        workIds: [String]
    ) async throws -> ViewSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existingDriver = viewDrivers.removeValue(forKey: sessionId) {
            viewTasks.removeValue(forKey: sessionId)?.forEach { $0.cancel() }
            viewSnapshots.removeValue(forKey: sessionId)
            viewWatermarks.removeValue(forKey: sessionId)
            _ = try? await existingDriver.close()
        }
        let driver = try await appDriver.openBatchViewDriver(
            sessionId: sessionId,
            runCommandId: runCommandId,
            workIds: workIds
        )
        attachViewDriver(sessionId: sessionId, driver: driver)
        if viewSnapshots[sessionId]?.phase == .idle {
            _ = await dispatchView(sessionId: sessionId, .requestPage(direction: .initial))
        }
        return viewSnapshots[sessionId]
    }

    private func attachViewDriver(sessionId: String, driver: any UiViewDriver) {
        viewDrivers[sessionId] = driver
        if let initial = try? driver.snapshot() {
            applyViewEnvelope(sessionId: sessionId, envelope: initial)
        }
        let states = driver.states()
        let stateTask = Task { @MainActor [weak self] in
            do {
                for try await envelope in states {
                    guard let self, !Task.isCancelled else { break }
                    self.applyViewEnvelope(sessionId: sessionId, envelope: envelope)
                }
            } catch {}
        }
        let facts = driver.facts()
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await fact in facts {
                    guard let self, !Task.isCancelled else { break }
                    await self.handleViewFact(sessionId: sessionId, fact: fact)
                }
            } catch {}
        }
        viewTasks[sessionId] = [stateTask, factTask]
    }

    /// Propagates a newly saved `ViewSpec` to every open `ViewSession` showing `viewId` (3B-P1-11).
    func propagateSavedViewDefinition(viewId: String, spec: ViewSpec) async {
        let matchingSessions = viewSnapshots.compactMap { sessionId, snapshot in
            snapshot.viewId == viewId ? sessionId : nil
        }
        for sessionId in matchingSessions {
            _ = await dispatchView(sessionId: sessionId, .saveDefinition(spec: spec))
        }
    }

    @discardableResult
    func ensureInspectorSession(paneId: String) throws -> InspectorSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        if let existing = inspectorSnapshots[paneId] {
            return existing
        }
        if inspectorDrivers[paneId] == nil {
            let driver = try appDriver.openInspectorDriver()
            inspectorDrivers[paneId] = driver
            if let initial = try? driver.snapshot() {
                applyInspectorEnvelope(paneId: paneId, envelope: initial)
            }
            let states = driver.states()
            let stateTask = Task { @MainActor [weak self] in
                do {
                    for try await envelope in states {
                        guard let self, !Task.isCancelled else { break }
                        self.applyInspectorEnvelope(paneId: paneId, envelope: envelope)
                    }
                } catch {}
            }
            // 3A-P0-7: Subscribe to Inspector facts (`write_prepared` / `write_rejected`) so Rust owns write target freezing.
            let facts = driver.facts()
            let factTask = Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        await self.handleInspectorFact(paneId: paneId, fact: fact)
                    }
                } catch {}
            }
            inspectorTasks[paneId] = [stateTask, factTask]
        }
        return inspectorSnapshots[paneId]
    }

    /// Single Rust-owned rating write path for BOTH Inspector UI controls AND player-focused `1`-`5`/`0` keys (3A-P0-7 & 3A-P1-9).
    func requestInspectorRating(
        paneId: String,
        stars: UInt8?,
        activeFilterMayExclude: Bool = false
    ) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        guard let snap = inspectorSnapshots[paneId], snap.canRate else { return }
        let actionKey = stars == nil ? "work.clearRating" : "work.rate"
        var paramsObj: [String: JSONValue] = [
            "active_filter_may_exclude": .bool(activeFilterMayExclude),
        ]
        if let stars {
            paramsObj["stars"] = .uint(UInt64(stars))
        }
        if let prevRating = snap.detail?.rating100 {
            paramsObj["previous_rating100"] = .int(prevRating)
        }
        _ = await dispatchInspector(
            paneId: paneId,
            .prepareWriteAction(actionKey: actionKey, params: .object(paramsObj))
        )
    }

    @discardableResult
    func ensureMediaStageSession(paneId: String) throws -> MediaStageSnapshot? {
        if let existing = mediaStageSnapshots[paneId] {
            return existing
        }
        if mediaStageDrivers[paneId] == nil {
            let driver = try appDriver.openMediaStageDriver(paneId: paneId)
            mediaStageDrivers[paneId] = driver
            if let initial = try? driver.snapshot() {
                applyMediaStageEnvelope(paneId: paneId, envelope: initial)
            }
            let states = driver.states()
            let stateTask = Task { @MainActor [weak self] in
                do {
                    for try await envelope in states {
                        guard let self, !Task.isCancelled else { break }
                        self.applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
                    }
                } catch {}
            }
            let facts = driver.facts()
            let factTask = Task { @MainActor [weak self] in
                do {
                    for try await fact in facts {
                        guard let self, !Task.isCancelled else { break }
                        self.handleMediaStageFact(paneId: paneId, fact: fact)
                    }
                } catch {}
            }
            mediaStageTasks[paneId] = [stateTask, factTask]
        }
        return mediaStageSnapshots[paneId]
    }

    func activeMediaHandle(for paneId: String) -> TroveLibraryMedia? {
        mediaStageDrivers[paneId]?.activeMedia()
    }

    func viewSnapshot(for sessionId: String) -> ViewSnapshot? {
        viewSnapshots[sessionId]
    }

    func inspectorSnapshot(for paneId: String) -> InspectorSnapshot? {
        inspectorSnapshots[paneId]
    }

    func mediaStageSnapshot(for paneId: String) -> MediaStageSnapshot? {
        mediaStageSnapshots[paneId]
    }

    private func applyViewEnvelope(sessionId: String, envelope: UiSnapshotEnvelope) {
        var watermark = viewWatermarks[sessionId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        viewWatermarks[sessionId] = watermark
        guard let decoded = try? UiJson.decode(ViewSnapshot.self, from: envelope.json) else {
            return
        }
        viewSnapshots[sessionId] = decoded
        for observer in viewObservers[sessionId, default: [:]].values {
            observer(decoded)
        }
    }

    private func applyInspectorEnvelope(paneId: String, envelope: UiSnapshotEnvelope) {
        var watermark = inspectorWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        inspectorWatermarks[paneId] = watermark
        guard let decoded = try? UiJson.decode(InspectorSnapshot.self, from: envelope.json) else {
            return
        }
        inspectorSnapshots[paneId] = decoded
        for observer in inspectorObservers[paneId, default: [:]].values {
            observer(decoded)
        }
    }

    private func applyMediaStageEnvelope(paneId: String, envelope: UiSnapshotEnvelope) {
        var watermark = mediaStageWatermarks[paneId] ?? EnvelopeWatermark()
        guard watermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        mediaStageWatermarks[paneId] = watermark
        guard let decoded = try? UiJson.decode(MediaStageSnapshot.self, from: envelope.json) else {
            return
        }
        mediaStageSnapshots[paneId] = decoded
        for observer in mediaStageObservers[paneId, default: [:]].values {
            observer(decoded)
        }
    }

    // MARK: - Typed Intent Dispatchers

    @discardableResult
    func dispatchWorkspace(_ intent: WorkspaceIntent) async -> WorkspaceSnapshot? {
        guard !isClosed else { return workspaceSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await workspaceDriver.dispatchJson(intentJson: json)
            applyWorkspaceEnvelope(envelope)
            return workspaceSnapshot
        } catch {
            recordError(error)
            return workspaceSnapshot
        }
    }

    func computeWorkspaceLayout(width: Double, height: Double, chrome: LayoutChrome? = nil) -> ComputedLayout? {
        do {
            let chromeJson = try chrome.map { try UiJson.encode($0) }
            let json = try workspaceDriver.computeLayoutJson(width: width, height: height, chromeJson: chromeJson)
            return try UiJson.decode(ComputedLayout.self, from: json)
        } catch {
            recordError(error)
            return nil
        }
    }

    @discardableResult
    func dispatchView(sessionId: String, _ intent: ViewIntent) async -> ViewSnapshot? {
        if isClosed || isAuthorizationRevoked {
            if case .close = intent {} else { return viewSnapshots[sessionId] }
        }
        guard let driver = viewDrivers[sessionId] else { return viewSnapshots[sessionId] }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            applyViewEnvelope(sessionId: sessionId, envelope: envelope)
            return viewSnapshots[sessionId]
        } catch {
            recordError(error)
            return viewSnapshots[sessionId]
        }
    }

    @discardableResult
    func dispatchInspector(paneId: String, _ intent: InspectorIntent) async -> InspectorSnapshot? {
        if isClosed || isAuthorizationRevoked {
            if case .clear = intent {} else if case .close = intent {} else { return inspectorSnapshots[paneId] }
        }
        let driver: any UiInspectorDriver
        if let existing = inspectorDrivers[paneId] {
            driver = existing
        } else {
            do {
                _ = try ensureInspectorSession(paneId: paneId)
                guard let opened = inspectorDrivers[paneId] else { return nil }
                driver = opened
            } catch {
                recordError(error)
                return nil
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            applyInspectorEnvelope(paneId: paneId, envelope: envelope)
            return inspectorSnapshots[paneId]
        } catch {
            recordError(error)
            return inspectorSnapshots[paneId]
        }
    }

    @discardableResult
    func dispatchAction(_ intent: ActionIntent) async -> ActionCenterSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return actionCenterSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await actionCenterDriver.dispatchJson(intentJson: json)
            applyActionCenterEnvelope(envelope)
            return actionCenterSnapshot
        } catch {
            recordError(error)
            return actionCenterSnapshot
        }
    }

    @discardableResult
    func dispatchMediaStage(paneId: String, _ intent: MediaStageIntent) async -> MediaStageSnapshot? {
        if isClosed || isAuthorizationRevoked {
            if case .close = intent {} else { return mediaStageSnapshots[paneId] }
        }
        let driver: any UiMediaStageDriver
        if let existing = mediaStageDrivers[paneId] {
            driver = existing
        } else {
            do {
                _ = try ensureMediaStageSession(paneId: paneId)
                guard let opened = mediaStageDrivers[paneId] else { return nil }
                driver = opened
            } catch {
                recordError(error)
                return nil
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchJson(intentJson: json)
            applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    @discardableResult
    func completeMediaStageWork(paneId: String, taskId: UInt64, reply: MediaStageReply) async -> MediaStageSnapshot? {
        guard let driver = mediaStageDrivers[paneId] else { return mediaStageSnapshots[paneId] }
        do {
            let json = try UiJson.encode(reply)
            let envelope = try await driver.completeWorkJson(taskId: taskId, replyJson: json)
            applyMediaStageEnvelope(paneId: paneId, envelope: envelope)
            return mediaStageSnapshots[paneId]
        } catch {
            recordError(error)
            return mediaStageSnapshots[paneId]
        }
    }

    func pendingMediaStageWork(paneId: String) -> [PendingMediaStageWork] {
        guard let driver = mediaStageDrivers[paneId],
              let json = try? driver.pendingWorkJson(),
              let list = try? UiJson.decode([PendingMediaStageWork].self, from: json)
        else {
            return mediaStageSnapshots[paneId]?.pendingWork ?? []
        }
        return list
    }

    @discardableResult
    func dispatchThumbnails(_ intent: ThumbnailIntent) async -> ThumbnailWindowSnapshot? {
        guard !isClosed else { return thumbnailSnapshot }
        if isAuthorizationRevoked {
            switch intent {
            case let .setViewport(_, _, visible, prefetch) where visible.isEmpty && prefetch.isEmpty:
                break
            case .close:
                break
            default:
                return thumbnailSnapshot
            }
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await thumbnailsDriver.dispatchJson(intentJson: json)
            applyThumbnailEnvelope(envelope)
            return thumbnailSnapshot
        } catch {
            recordError(error)
            return thumbnailSnapshot
        }
    }

    /// Aggregates per-pane gallery viewports into the shared `ThumbnailWindowSession` so multiple gallery panes
    /// never overwrite each other's visible/prefetch requests (3A-P1-15).
    func updateGalleryThumbnailViewport(
        paneId: String,
        visible: [ThumbnailRequest],
        prefetch: [ThumbnailRequest]
    ) async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        galleryViewportsByPane[paneId] = (visible: visible, prefetch: prefetch)
        await flushAggregatedGalleryViewport()
    }

    func clearGalleryThumbnailViewport(paneId: String) async {
        guard galleryViewportsByPane.removeValue(forKey: paneId) != nil else { return }
        await flushAggregatedGalleryViewport()
    }

    private func flushAggregatedGalleryViewport() async {
        var combinedVisible: [ThumbnailRequest] = []
        var combinedPrefetch: [ThumbnailRequest] = []
        var seenVisible: Set<ThumbnailKey> = []
        var seenPrefetch: Set<ThumbnailKey> = []
        for paneId in galleryViewportsByPane.keys.sorted() {
            guard let entry = galleryViewportsByPane[paneId] else { continue }
            for req in entry.visible where seenVisible.insert(req.key).inserted {
                combinedVisible.append(req)
            }
            for req in entry.prefetch where !seenVisible.contains(req.key) && seenPrefetch.insert(req.key).inserted {
                combinedPrefetch.append(req)
            }
        }
        aggregatedThumbnailGeneration &+= 1
        _ = await dispatchThumbnails(.setViewport(
            viewportId: "workspace-gallery",
            generation: aggregatedThumbnailGeneration,
            visible: combinedVisible,
            prefetch: combinedPrefetch
        ))
    }

    private func handleThumbnailFact(_ fact: UiFactEvent) {
        if fact.kind == "work.cancel_task" {
            struct CancelPayload: Decodable { let task_id: UInt64 }
            if let payload = try? UiJson.decode(CancelPayload.self, from: fact.json) {
                activeThumbnailTasks.removeValue(forKey: payload.task_id)?.cancel()
            }
            return
        }
        if fact.kind.hasPrefix("work."),
           let pending = try? UiJson.decode(PendingThumbnailWork.self, from: fact.json)
        {
            enqueueThumbnailWork(pending)
        }
    }

    private func enqueueThumbnailWork(_ pending: PendingThumbnailWork) {
        guard !isClosed else { return }
        guard handledThumbnailTaskIds.insert(pending.taskId).inserted else { return }
        let task = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.activeThumbnailTasks.removeValue(forKey: pending.taskId) }
            switch pending.work {
            case let .decodeThumbnail(_, generation, _, request):
                await self.executeDecodeThumbnail(taskId: pending.taskId, generation: generation, request: request)
            case let .releaseLease(leaseId, key):
                self.leaseKeyByLeaseId.removeValue(forKey: leaseId)
                if !self.leaseKeyByLeaseId.values.contains(key) {
                    self.decodedThumbnails.removeValue(forKey: key)
                    for observer in self.thumbnailImageObservers.values {
                        observer(key, nil)
                    }
                }
                await self.completeThumbnailWork(taskId: pending.taskId, reply: .leaseReleased(leaseId: leaseId))
            case let .evictCacheEntry(key):
                self.decodedThumbnails.removeValue(forKey: key)
                for observer in self.thumbnailImageObservers.values {
                    observer(key, nil)
                }
                await self.completeThumbnailWork(taskId: pending.taskId, reply: .cacheEvicted(key: key))
            }
        }
        activeThumbnailTasks[pending.taskId] = task
    }

    private func executeDecodeThumbnail(taskId: UInt64, generation: UInt64, request: ThumbnailRequest) async {
        guard !isClosed, !isAuthorizationRevoked else {
            await completeThumbnailWork(
                taskId: taskId,
                reply: .decodeFailed(
                    key: request.key,
                    generation: generation,
                    error: UiError(code: .unauthenticated, message: "Authorization revoked")
                )
            )
            return
        }
        do {
            let cgImage: CGImage
            let decodedBytes: UInt64
            if let customDecoder = thumbnailDecoder {
                (cgImage, decodedBytes) = try await customDecoder(request)
            } else if let library {
                (cgImage, decodedBytes) = try await decodeLibraryThumbnail(library: library, request: request)
            } else {
                throw UiError(code: .unavailable, message: "No library attached for thumbnail decode")
            }
            guard !Task.isCancelled, !isClosed, !isAuthorizationRevoked else { return }
            let uiImage = UIImage(cgImage: cgImage, scale: 1, orientation: .up)
            let leaseId = "lease-\(taskId)-\(generation)"
            decodedThumbnails[request.key] = uiImage
            leaseKeyByLeaseId[leaseId] = request.key
            await completeThumbnailWork(
                taskId: taskId,
                reply: .decoded(
                    key: request.key,
                    generation: generation,
                    leaseId: leaseId,
                    decodedBytes: decodedBytes,
                    cacheBytes: decodedBytes
                )
            )
            for observer in thumbnailImageObservers.values {
                observer(request.key, uiImage)
            }
        } catch {
            guard !Task.isCancelled else { return }
            let uiErr = (error as? UiError) ?? UiError(code: .internal, message: error.localizedDescription)
            await completeThumbnailWork(
                taskId: taskId,
                reply: .decodeFailed(key: request.key, generation: generation, error: uiErr)
            )
        }
    }

    private func decodeLibraryThumbnail(library: TroveLibrary, request: ThumbnailRequest) async throws -> (CGImage, UInt64) {
        let maxEdge: UInt32
        switch request.key.pixelTier {
        case .small: maxEdge = 160
        case .medium: maxEdge = 320
        case .large: maxEdge = 640
        }
        let openTarget = LibraryMediaOpenTarget(
            itemId: request.fileId,
            entryId: request.fileId,
            displayName: request.fileId,
            expectedHash: request.key.fileHash,
            expectedSize: request.expectedSize,
            mediaType: "image/*"
        )
        let libMedia = try await library.openMediaTarget(target: openTarget)
        do {
            let pipeline = try AppleImagePipeline(media: libMedia.media())
            do {
                try await pipeline.setView(
                    ImageViewport(width: maxEdge, height: maxEdge, zoom: 1, centerX: 0.5, centerY: 0.5)
                )
                guard let cgImage = pipeline.imageView.image?.cgImage else {
                    try? await pipeline.close()
                    try? await libMedia.close()
                    throw UiError(code: .unsupported, message: "Thumbnail decode produced no raster surface")
                }
                let bytes = UInt64(cgImage.bytesPerRow * cgImage.height)
                try? await pipeline.close()
                try? await libMedia.close()
                return (cgImage, bytes)
            } catch {
                try? await pipeline.close()
                try? await libMedia.close()
                throw error
            }
        } catch {
            try? await libMedia.close()
            throw error
        }
    }

    private func completeThumbnailWork(taskId: UInt64, reply: ThumbnailReply) async {
        guard !isClosed else { return }
        guard let json = try? UiJson.encode(reply) else { return }
        if let envelope = try? await thumbnailsDriver.completeWorkJson(taskId: taskId, replyJson: json) {
            applyThumbnailEnvelope(envelope)
        }
    }

    @discardableResult
    func dispatchConnection(_ intent: ConnectionIntent) async -> ConnectionSnapshot? {
        guard !isClosed else { return connectionSnapshot }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await connectionDriver.dispatchJson(intentJson: json)
            applyConnectionEnvelope(envelope)
            return connectionSnapshot
        } catch {
            recordError(error)
            return connectionSnapshot
        }
    }

    // MARK: - Views Catalog & Wave 3B Management / View Editor Hooks

    func reloadViewsCatalog() async {
        guard !isClosed, !isAuthorizationRevoked else { return }
        do {
            let json = try await appDriver.listViewsJson()
            let decoded = try UiJson.decode(ViewListEnvelope.self, from: json)
            viewsCatalog = decoded
            for observer in viewsCatalogObservers.values {
                observer(decoded)
            }
        } catch {
            recordError(error)
        }
    }

    /// Wave 3B handoff: attach local Unix management socket session on top of `TroveUiApp`.
    @discardableResult
    func attachManagementUnix(managementSock: String, workspaceId: String) throws -> TroveUiManagement {
        guard let uiApp else { throw UiHostError.managementUnavailable }
        let handle = try uiApp.attachManagementUnix(managementSock: managementSock, workspaceId: workspaceId)
        attachManagementDriver(handle)
        return handle
    }

    /// Wave 3B handoff: attach paired remote management session on top of `TroveUiApp`.
    @discardableResult
    func attachManagementPaired(managementToken: String, workspaceId: String) throws -> TroveUiManagement {
        guard let uiApp else { throw UiHostError.managementUnavailable }
        let handle = try uiApp.attachManagementPaired(managementToken: managementToken, workspaceId: workspaceId)
        attachManagementDriver(handle)
        return handle
    }

    /// Attaches any `UiManagementDriver` (production `TroveUiManagement` or deterministic test driver),
    /// invalidates any previous attachment generation, clears stale management state, closes the previous
    /// driver, starts streaming its snapshots & facts, and syncs live `JobsBadge` counts to the sidebar (3B-P0-4).
    func attachManagementDriver(_ driver: any UiManagementDriver) {
        let previousDriver = detachManagementStateLocked()
        if let previousDriver {
            Task { @MainActor in
                _ = try? await previousDriver.close()
            }
        }
        installManagementDriver(driver)
    }

    /// Async variant awaiting `previousDriver.close()` before attaching the replacement driver (3B-P0-4).
    func replaceManagementDriver(_ driver: any UiManagementDriver) async {
        await detachManagementSession()
        guard !isClosed, !isAuthorizationRevoked else {
            _ = try? await driver.close()
            return
        }
        installManagementDriver(driver)
    }

    /// Detaches and closes the current management session, immediately clearing cached snapshots & notifying observers (3B-P0-4).
    func detachManagementSession() async {
        let previousDriver = detachManagementStateLocked()
        if let previousDriver {
            _ = try? await previousDriver.close()
        }
    }

    private func detachManagementStateLocked() -> (any UiManagementDriver)? {
        managementAttachmentGeneration &+= 1
        managementTasks.forEach { $0.cancel() }
        managementTasks.removeAll()
        managementWatermark = EnvelopeWatermark()
        let previousDriver = managementDriver
        managementDriver = nil
        managementSnapshot = nil
        lastSyncedJobsBadge = nil
        for observer in managementClearedObservers.values {
            observer()
        }
        return previousDriver
    }

    private func installManagementDriver(_ driver: any UiManagementDriver) {
        let generation = managementAttachmentGeneration
        managementDriver = driver

        if let initial = try? driver.snapshot() {
            applyManagementEnvelope(initial, generation: generation)
        }

        let states = driver.states()
        let stateTask = Task { @MainActor [weak self] in
            do {
                for try await envelope in states {
                    guard let self, !Task.isCancelled, self.managementAttachmentGeneration == generation else { break }
                    self.applyManagementEnvelope(envelope, generation: generation)
                }
            } catch {}
        }
        let facts = driver.facts()
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await _ in facts {
                    guard let self, !Task.isCancelled, self.managementAttachmentGeneration == generation else { break }
                    if let current = try? driver.snapshot() {
                        self.applyManagementEnvelope(current, generation: generation)
                    }
                }
            } catch {}
        }
        managementTasks = [stateTask, factTask]
    }

    /// Returns the attached `UiManagementDriver` or attaches via `launchConfiguration.managementSock` if configured.
    @discardableResult
    func ensureManagementSession() throws -> any UiManagementDriver {
        guard !isClosed, !isAuthorizationRevoked else {
            throw UiHostError.managementUnavailable
        }
        if let existing = managementDriver {
            return existing
        }
        if let config = launchConfiguration, let sock = config.managementSock {
            let driver = try appDriver.attachManagementUnixDriver(
                managementSock: sock,
                workspaceId: config.workspaceId
            )
            attachManagementDriver(driver)
            return driver
        }
        throw UiHostError.managementUnavailable
    }

    private func applyManagementEnvelope(_ envelope: UiSnapshotEnvelope, generation: UInt64) {
        guard generation == managementAttachmentGeneration, !isAuthorizationRevoked else {
            return
        }
        guard managementWatermark.shouldAccept(revision: envelope.revision, generation: envelope.generation) else {
            return
        }
        guard let decoded = try? UiJson.decode(ManagementSnapshot.self, from: envelope.json) else {
            return
        }
        managementSnapshot = decoded
        for observer in managementObservers.values {
            observer(decoded)
        }
        let badge = decoded.activity.badge
        if badge != lastSyncedJobsBadge {
            lastSyncedJobsBadge = badge
            Task { @MainActor [weak self] in
                guard let self, !self.isClosed, self.managementAttachmentGeneration == generation else { return }
                _ = await self.dispatchWorkspace(.updateJobsBadge(badge: badge))
            }
        }
    }

    @discardableResult
    func dispatchSubscription(_ intent: SubscriptionOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchSubscriptionJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchRoute(_ intent: RouteOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchRouteJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchActivity(_ intent: ActivityIntent) async -> ManagementSnapshot? {
        guard !isClosed, !isAuthorizationRevoked else { return nil }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        let generation = managementAttachmentGeneration
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchActivityJson(intentJson: json)
            guard generation == managementAttachmentGeneration else { return managementSnapshot }
            applyManagementEnvelope(envelope, generation: generation)
            return managementSnapshot
        } catch {
            if generation == managementAttachmentGeneration {
                recordError(error)
            }
            return managementSnapshot
        }
    }

    /// Wave 3B handoff: open a `TroveUiViewEditor` session for creating or editing a `trove:view`.
    func openViewEditor(existingViewId: String? = nil, canPublishMounts: Bool? = nil) async throws -> TroveUiViewEditor {
        guard let uiApp else { throw UiHostError.viewEditorUnavailable }
        let allowPublish = canPublishMounts ?? self.canPublishMounts
        return try await uiApp.openViewEditor(existingViewId: existingViewId, canPublishMounts: allowPublish)
    }

    /// Opens a `UiViewEditorDriver` using the injectable factory (for tests) or `appDriver.openViewEditorDriver`.
    func openViewEditorDriver(existingViewId: String? = nil, canPublishMounts: Bool? = nil) async throws -> any UiViewEditorDriver {
        guard !isClosed, !isAuthorizationRevoked else { throw UiHostError.viewEditorUnavailable }
        let allowPublish = canPublishMounts ?? self.canPublishMounts
        if let factory = viewEditorDriverFactory {
            return try await factory(existingViewId, allowPublish)
        }
        return try await appDriver.openViewEditorDriver(existingViewId: existingViewId, canPublishMounts: allowPublish)
    }

    // MARK: - Cross-Session Fact Handling (Ordered Audio, Rating Propagation, Media Open, Auth)

    private func handleWorkspaceFact(_ fact: UiFactEvent) async {
        // Ordered workspace work facts arrive as `work.<tag>` with JSON payload matching WorkspaceWorkDirective.
        if fact.kind.hasPrefix("work.") {
            guard let directive = try? UiJson.decode(WorkspaceWorkDirective.self, from: fact.json) else {
                return
            }
            await executeWorkspaceWorkDirective(directive)
            return
        }
    }

    private func executeWorkspaceWorkDirective(_ directive: WorkspaceWorkDirective) async {
        switch directive {
        case let .muteAudioPane(paneId):
            // 3A-P1-3: Strictly await native libmpv mute completion BEFORE any subsequent apply_audio_state directive!
            audioEventLog.append(.muteAudioPane(paneId: paneId))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.applyMuteAudioImmediately()
            }

        case let .applyAudioState(paneId, volume, effectiveMuted):
            audioEventLog.append(.applyAudioState(paneId: paneId, volume: volume, effectiveMuted: effectiveMuted))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.applyAudioState(volume: volume, effectiveMuted: effectiveMuted)
            }

        case let .stopAudioTrack(paneId):
            audioEventLog.append(.stopAudioTrack(paneId: paneId))
            if let participant = mediaParticipants[paneId]?.value {
                await participant.stopAudioTrackImmediately()
            }

        case let .pauseMediaPane(paneId):
            audioEventLog.append(.pauseMediaPane(paneId: paneId))
            mediaParticipants[paneId]?.value?.pauseMediaFromWorkspace()

        case let .resumeMediaPane(paneId, positionMs):
            // Never auto-resume while app scene is backgrounded or auth revoked.
            guard !isBackgrounded, !isAuthorizationRevoked else { return }
            audioEventLog.append(.resumeMediaPane(paneId: paneId, positionMs: positionMs))
            mediaParticipants[paneId]?.value?.resumeMediaFromWorkspace(positionMs: positionMs)

        case let .openMediaInPane(tabId, paneId, media):
            guard !isAuthorizationRevoked else { return }
            let seqKey = "\(media.rowId)|\(media.fileId)|\(media.expectedHash)"
            if let resolved = pendingMediaSequencesByFileKey.removeValue(forKey: seqKey) {
                mediaParticipants[paneId]?.value?.openMediaSequenceFromWorkspace(
                    resolved.sequence,
                    groupIndex: resolved.groupIndex,
                    memberIndex: resolved.memberIndex,
                    tabId: tabId
                )
            } else {
                mediaParticipants[paneId]?.value?.openMediaBindingFromWorkspace(media, tabId: tabId)
            }

        case let .cloneViewSession(_, toSessionId, context):
            // 3A-P1-8: Restore full cloned view pane context (+ device list column preferences) atomically via Rust.
            let payload = ViewOpenContextPayload(
                layout: context.layout,
                columnPath: context.columnPath,
                queryOverrideJson: context.queryOverrideJson,
                selection: context.selection,
                anchor: context.anchor,
                listColumnPrefs: loadListColumnPreferences(forViewId: context.viewId)
            )
            let contextJson = try? UiJson.encode(payload)
            _ = try? await ensureViewSession(
                sessionId: toSessionId,
                viewId: context.viewId,
                contextJson: contextJson
            )

        case let .drainTabResources(_, paneIds, viewSessionIds, mediaPaneIds):
            await drainSubtreeResources(
                paneIds: paneIds,
                viewSessionIds: viewSessionIds,
                mediaPaneIds: mediaPaneIds
            )

        case let .drainAllSessions(paneIds, viewSessionIds, mediaPaneIds):
            await drainSubtreeResources(
                paneIds: paneIds,
                viewSessionIds: viewSessionIds,
                mediaPaneIds: mediaPaneIds
            )

        case .persistWorkspace, .unknown:
            break
        }
    }

    /// Builds a real ordered `MediaSequence` from a View snapshot so `↑/↓/←/→` navigate Works & members (3A-P1-5).
    private func buildMediaSequence(
        from snapshot: ViewSnapshot,
        activeTarget: MediaOpenTarget
    ) -> PendingResolvedSequence {
        var groups: [WorkMediaGroup] = []
        var activeGroupIdx = 0
        var activeMemberIdx = 0
        var found = false

        for row in snapshot.rows {
            guard let ref = row.mediaRef else { continue }
            let rowTarget = MediaOpenTarget(
                sessionId: snapshot.sessionId,
                queryGeneration: snapshot.generation,
                rowId: row.rowId,
                title: row.title,
                workId: row.workId,
                artifactId: row.binding?.artifactId,
                bindingId: row.binding?.bindingId,
                fileId: ref.fileId,
                expectedHash: ref.expectedHash,
                expectedSize: ref.expectedSize,
                aliasOccurrence: row.binding?.aliasOccurrence,
                mediaKind: ref.mediaKind
            )
            let matchesActive = (row.rowId == activeTarget.rowId)
                || (row.workId != nil && row.workId == activeTarget.workId)
            let targetToUse = matchesActive ? activeTarget : rowTarget

            let workKey = targetToUse.workId ?? row.rowId
            if let existingIdx = groups.firstIndex(where: { $0.workId == workKey }) {
                let g = groups[existingIdx]
                var members = g.members
                if matchesActive {
                    activeGroupIdx = existingIdx
                    activeMemberIdx = members.count
                    found = true
                }
                members.append(targetToUse)
                groups[existingIdx] = WorkMediaGroup(
                    workId: g.workId,
                    title: g.title,
                    rating100: g.rating100,
                    members: members
                )
            } else {
                if matchesActive {
                    activeGroupIdx = groups.count
                    activeMemberIdx = 0
                    found = true
                }
                let rating100: Int64? = row.fields.compactMap { field in
                    if case let .rating100(val) = field.value { return val }
                    return nil
                }.first
                groups.append(WorkMediaGroup(
                    workId: workKey,
                    title: row.title,
                    rating100: rating100,
                    members: [targetToUse]
                ))
            }
        }

        if !found {
            let groupId = activeTarget.workId ?? activeTarget.rowId
            groups.append(WorkMediaGroup(
                workId: groupId,
                title: activeTarget.title,
                rating100: nil,
                members: [activeTarget]
            ))
            activeGroupIdx = groups.count - 1
            activeMemberIdx = 0
        }

        return PendingResolvedSequence(
            sequence: .works(groups: groups),
            groupIndex: activeGroupIdx,
            memberIndex: activeMemberIdx
        )
    }

    private func handleViewFact(sessionId: String, fact: UiFactEvent) async {
        switch fact.kind {
        case "media_open_ready":
            // 3A-P1-2: Decode typed Rust envelope `{ "kind": "media_open_ready", "target": { ... } }`.
            let decodedTarget: MediaOpenTarget?
            if let wrapped = try? UiJson.decode(MediaOpenReadyFact.self, from: fact.json) {
                decodedTarget = wrapped.target
            } else if let direct = try? UiJson.decode(MediaOpenTarget.self, from: fact.json) {
                decodedTarget = direct
            } else {
                decodedTarget = nil
            }
            guard let target = decodedTarget else { return }
            guard let viewSnap = viewSnapshots[sessionId],
                  target.sessionId == sessionId,
                  target.queryGeneration == viewSnap.generation
            else { return }
            guard let ws = workspaceSnapshot else { return }

            let seqKey = "\(target.rowId)|\(target.fileId)|\(target.expectedHash)"
            pendingMediaSequencesByFileKey[seqKey] = buildMediaSequence(from: viewSnap, activeTarget: target)

            for tab in ws.tabs.values {
                if let pane = tab.root.collectPanes().first(where: { $0.viewState?.sessionId == sessionId }) {
                    _ = await dispatchWorkspace(.doubleClickMedia(
                        tabId: tab.tabId,
                        paneId: pane.paneId,
                        media: target.asPaneBinding
                    ))
                    break
                }
            }

        case "authorization_revoked":
            // 3A-P0-1: View-level authorization revocation immediately clears protected surfaces & sessions.
            await handleAuthorizationRevoked(reason: "View authorization revoked")

        case "sort_rejected":
            if let rejected = try? UiJson.decode(SortRejectedFact.self, from: fact.json) {
                recordError(rejected.error)
            }

        default:
            break
        }
    }

    private func handleInspectorFact(paneId: String, fact: UiFactEvent) async {
        guard let event = try? UiJson.decode(InspectorFactEvent.self, from: fact.json) else { return }
        switch event {
        case let .writePrepared(frozen):
            // 3A-P0-7 & 3A-P1-9: Execute ONLY the Rust-frozen target & expectedVersion!
            let ratingInput: WorkRatingInput?
            if frozen.actionKey == "work.clearRating" || frozen.actionKey == "work.clear_rating" {
                ratingInput = .clear
            } else if frozen.actionKey == "work.rate" {
                if case let .object(dict) = frozen.params {
                    if case let .uint(stars) = dict["stars"], stars >= 1 && stars <= 5 {
                        ratingInput = .stars(UInt8(stars))
                    } else if case let .int(stars) = dict["stars"], stars >= 1 && stars <= 5 {
                        ratingInput = .stars(UInt8(stars))
                    } else if case let .int(exact) = dict["rating100"] {
                        ratingInput = .exact(exact)
                    } else if case let .uint(exact) = dict["rating100"] {
                        ratingInput = .exact(Int64(exact))
                    } else {
                        ratingInput = nil
                    }
                } else {
                    ratingInput = nil
                }
            } else {
                ratingInput = nil
            }
            guard let ratingInput else { return }

            var previousRating100 = inspectorSnapshots[paneId]?.detail?.rating100
            var activeFilterMayExclude = false
            if case let .object(dict) = frozen.params {
                if case let .int(prev) = dict["previous_rating100"] {
                    previousRating100 = prev
                } else if case let .uint(prev) = dict["previous_rating100"] {
                    previousRating100 = Int64(prev)
                }
                if case let .bool(mayExclude) = dict["active_filter_may_exclude"] {
                    activeFilterMayExclude = mayExclude
                }
            }

            _ = await dispatchAction(.rateWork(
                commandId: UUIDv7.generate(),
                workId: frozen.targetId,
                bindingId: frozen.bindingId,
                expectedVersion: frozen.expectedVersion,
                previousRating100: previousRating100,
                input: ratingInput,
                activeFilterMayExclude: activeFilterMayExclude
            ))

        case let .writeRejected(actionKey, reason):
            lastErrorMessage = reason
            for observer in inspectorWriteRejectedObservers[paneId, default: [:]].values {
                observer(actionKey, reason)
            }

        case .closed, .unknown:
            break
        }
    }

    private func handleActionCenterFact(_ fact: UiFactEvent) async {
        switch fact.kind {
        case "work_rating_committed":
            guard let committed = try? UiJson.decode(WorkRatingCommittedFact.self, from: fact.json) else { return }
            // Propagate targeted rating update to every open ViewSession without rebuilding scroll position.
            for sessionId in Array(viewDrivers.keys) {
                _ = await dispatchView(
                    sessionId: sessionId,
                    .targetedWorkInvalidated(
                        workId: committed.workId,
                        newRating100: committed.newRating100,
                        removedFromFilter: false
                    )
                )
            }
            // Propagate confirmed rating & OCC version to every open InspectorSession.
            for paneId in Array(inspectorDrivers.keys) {
                _ = await dispatchInspector(
                    paneId: paneId,
                    .workRatingUpdated(
                        workId: committed.workId,
                        newRating100: committed.newRating100,
                        newVersion: committed.confirmedVersion
                    )
                )
            }

        case "conflict_requires_reload":
            guard let conflict = try? UiJson.decode(ConflictRequiresReloadFact.self, from: fact.json) else { return }
            for observer in conflictObservers.values {
                observer(conflict)
            }

        default:
            break
        }
    }

    private func handleConnectionFact(_ fact: UiFactEvent) async {
        if fact.kind == "authorization_revoked" {
            let reason = (try? UiJson.decode([String: String].self, from: fact.json))?["reason"]
                ?? "Authorization revoked"
            await handleAuthorizationRevoked(reason: reason)
        }
    }

    /// 3A-P0-1 & 3B-P0-4: Immediately invalidates ALL views, inspectors, view editors, management state,
    /// thumbnails, and detaches/drains all protected media surfaces on authorization revocation.
    func handleAuthorizationRevoked(reason: String) async {
        isAuthorizationRevoked = true
        pendingMediaSequencesByFileKey.removeAll()

        // 1. Clear views catalog.
        viewsCatalog = .init()
        for observer in viewsCatalogObservers.values {
            observer(viewsCatalog)
        }

        // 2. Immediately push empty permissionDenied snapshots and close all open ViewSessions.
        for (sessionId, existing) in viewSnapshots {
            let revoked = ViewSnapshot(
                sessionId: sessionId,
                viewId: existing.viewId,
                title: existing.title,
                sourceKind: existing.sourceKind,
                generation: existing.generation + 1,
                revision: existing.revision + 1,
                phase: .permissionDenied,
                capabilities: ViewCapabilities(canSearch: false, canRate: false, canEditView: false, canRerandomize: false, supportedLayouts: [existing.layout]),
                layout: existing.layout,
                rows: []
            )
            viewSnapshots[sessionId] = revoked
            for observer in viewObservers[sessionId, default: [:]].values {
                observer(revoked)
            }
        }
        let oldViewDrivers = viewDrivers
        viewDrivers.removeAll()
        viewTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        viewTasks.removeAll()
        viewWatermarks.removeAll()
        for (_, driver) in oldViewDrivers {
            _ = try? await driver.close()
        }

        // 3. Clear and close all InspectorSessions.
        for (paneId, existing) in inspectorSnapshots {
            let revoked = InspectorSnapshot(
                generation: existing.generation + 1,
                phase: .permissionDenied,
                target: nil,
                detail: nil,
                canPreview: false,
                canRate: false,
                ratingDisabledReason: "unauthorized"
            )
            inspectorSnapshots[paneId] = revoked
            for observer in inspectorObservers[paneId, default: [:]].values {
                observer(revoked)
            }
        }
        let oldInspectorDrivers = inspectorDrivers
        inspectorDrivers.removeAll()
        inspectorTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        inspectorTasks.removeAll()
        inspectorWatermarks.removeAll()
        for (_, driver) in oldInspectorDrivers {
            _ = try? await driver.close()
        }

        // 4. Close any open View Editors immediately.
        let editorInvalidators = Array(activeViewEditorInvalidators.values)
        activeViewEditorInvalidators.removeAll()
        for invalidate in editorInvalidators {
            await invalidate()
        }

        // 5. Detach and clear management sessions (3B-P0-4).
        await detachManagementSession()

        // 6. Withdraw all gallery thumbnails and evict all cached decoded UIImages.
        galleryViewportsByPane.removeAll()
        activeThumbnailTasks.values.forEach { $0.cancel() }
        activeThumbnailTasks.removeAll()
        let evictedKeys = Array(decodedThumbnails.keys)
        decodedThumbnails.removeAll()
        leaseKeyByLeaseId.removeAll()
        for key in evictedKeys {
            for observer in thumbnailImageObservers.values {
                observer(key, nil)
            }
        }
        _ = await dispatchThumbnails(.setViewport(
            viewportId: thumbnailSnapshot?.viewportId ?? "revoked",
            generation: (thumbnailSnapshot?.generation ?? 0) + 1,
            visible: [],
            prefetch: []
        ))

        // 7. Immediately detach all protected image/video/comic surfaces and drain active media handles!
        var participantsToDetach: [String: any MediaStageDrainParticipant] = retiringMediaParticipants
        for (paneId, weakRef) in mediaParticipants {
            if let p = weakRef.value {
                participantsToDetach[paneId] = p
            }
        }
        for (_, participant) in participantsToDetach {
            await participant.detachProtectedMediaForAuthRevocation()
        }
        for (paneId, participant) in participantsToDetach {
            retiringMediaParticipants[paneId] = participant
            _ = await participant.drainForClose()
            if let driver = mediaStageDrivers[paneId] {
                _ = try? await driver.close()
            }
            mediaStageDrivers.removeValue(forKey: paneId)
            mediaStageTasks.removeValue(forKey: paneId)?.forEach { $0.cancel() }
            mediaStageSnapshots.removeValue(forKey: paneId)
            mediaStageWatermarks.removeValue(forKey: paneId)
            retiringMediaParticipants.removeValue(forKey: paneId)
        }

        for observer in authRevokedObservers.values {
            observer(reason)
        }
    }

    private func handleMediaStageFact(paneId: String, fact: UiFactEvent) {
        if fact.kind == "work.cancel_task" {
            struct CancelPayload: Decodable { let task_id: UInt64 }
            if let payload = try? UiJson.decode(CancelPayload.self, from: fact.json) {
                for observer in mediaCancelObservers[paneId, default: [:]].values {
                    observer(payload.task_id)
                }
            }
            return
        }
        if fact.kind.hasPrefix("work."),
           let pending = try? UiJson.decode(PendingMediaStageWork.self, from: fact.json)
        {
            for observer in mediaWorkObservers[paneId, default: [:]].values {
                observer(pending)
            }
        }
    }

    // MARK: - Scene Background / Foreground Lifecycle

    /// Called on `sceneDidEnterBackground`: pauses all mounted media stages and withdraws active audio.
    func pauseAllMediaForBackground() async {
        isBackgrounded = true
        for participant in mediaParticipants.values {
            if let p = participant.value {
                p.pauseMediaFromWorkspace()
                await p.applyMuteAudioImmediately()
            }
        }
        for paneId in Array(mediaStageDrivers.keys) {
            _ = await dispatchMediaStage(paneId: paneId, .pause)
        }
    }

    /// Called on `sceneWillEnterForeground` / `sceneDidBecomeActive`:
    /// restores workspace paused (never auto-playing!) and reconciles connection state.
    func restoreFromBackgroundPaused() async {
        isBackgrounded = false
        for participant in mediaParticipants.values {
            participant.value?.pauseMediaFromWorkspace()
        }
        _ = await dispatchAction(.reconcilePending)
    }

    // MARK: - Cooperative Resource Drain & Close

    private func drainSubtreeResources(
        paneIds: [String],
        viewSessionIds: [String],
        mediaPaneIds: [String]
    ) async {
        for mediaPaneId in mediaPaneIds {
            // 3A-P0-2: Hold strong reference until BOTH native drain AND Rust close settle.
            let participant = retiringMediaParticipants[mediaPaneId] ?? mediaParticipants[mediaPaneId]?.value
            if let participant {
                retiringMediaParticipants[mediaPaneId] = participant
                _ = await participant.drainForClose()
            }
            // 3A-P0-4: Retain mediaStageDrivers[mediaPaneId] throughout drainForClose AND driver.close()!
            if let driver = mediaStageDrivers[mediaPaneId] {
                _ = try? await driver.close()
            }
            mediaStageDrivers.removeValue(forKey: mediaPaneId)
            mediaStageTasks.removeValue(forKey: mediaPaneId)?.forEach { $0.cancel() }
            mediaStageSnapshots.removeValue(forKey: mediaPaneId)
            mediaStageWatermarks.removeValue(forKey: mediaPaneId)
            mediaParticipants.removeValue(forKey: mediaPaneId)
            retiringMediaParticipants.removeValue(forKey: mediaPaneId)
        }

        for sessionId in viewSessionIds {
            if let driver = viewDrivers.removeValue(forKey: sessionId) {
                _ = try? await driver.close()
            }
            viewTasks.removeValue(forKey: sessionId)?.forEach { $0.cancel() }
            viewSnapshots.removeValue(forKey: sessionId)
            viewWatermarks.removeValue(forKey: sessionId)
        }

        for paneId in paneIds {
            await clearGalleryThumbnailViewport(paneId: paneId)
            if let driver = inspectorDrivers.removeValue(forKey: paneId) {
                _ = try? await driver.close()
            }
            inspectorTasks.removeValue(forKey: paneId)?.forEach { $0.cancel() }
            inspectorSnapshots.removeValue(forKey: paneId)
            inspectorWatermarks.removeValue(forKey: paneId)
        }
    }

    /// Cooperative shutdown sequence invoked by Catalyst `⌘Q` Quit Trove or teardown (3A-P0-2, 3A-P0-4, 3A-P0-6):
    /// Retains ONE shared `closeTask` so concurrent/repeated calls join the same drain and receive the REAL `UiCloseReport`.
    func closeAll() async -> UiCloseReport {
        if let existing = closeTask {
            return await existing.value
        }
        let task = Task<UiCloseReport, Never> { @MainActor in
            await self.performCloseAll()
        }
        closeTask = task
        return await task.value
    }

    private func performCloseAll() async -> UiCloseReport {
        var errors: [String] = []

        // 0. Cancel active thumbnail decode tasks cleanly.
        activeThumbnailTasks.values.forEach { $0.cancel() }
        activeThumbnailTasks.removeAll()

        // 1. Strongly capture ALL active + retiring media stages BEFORE draining (3A-P0-2),
        //    keeping `mediaStageDrivers` registered and `isClosed == false` while they complete
        //    `StopAudio -> ReleaseSurfaces -> AwaitBackendClose` (3A-P0-4).
        var allParticipants: [String: any MediaStageDrainParticipant] = retiringMediaParticipants
        for (paneId, weakRef) in mediaParticipants {
            if let participant = weakRef.value {
                allParticipants[paneId] = participant
                retiringMediaParticipants[paneId] = participant
            }
        }
        for (paneId, participant) in allParticipants {
            let stageErrors = await participant.drainForClose()
            errors.append(contentsOf: stageErrors.map { "media[\(paneId)]: \($0)" })
        }

        // 2. Close every per-pane media stage driver BEFORE releasing strong participant refs or setting isClosed.
        let stageDriversSnapshot = mediaStageDrivers
        for (paneId, driver) in stageDriversSnapshot {
            do {
                let report = try await driver.close()
                if !report.clean {
                    errors.append(contentsOf: report.errors.map { "mediaDriver[\(paneId)]: \($0)" })
                }
            } catch {
                errors.append("mediaDriver[\(paneId)]: \(error.localizedDescription)")
            }
        }
        mediaStageDrivers.removeAll()
        mediaStageTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        mediaStageTasks.removeAll()
        mediaParticipants.removeAll()
        retiringMediaParticipants.removeAll()
        isClosed = true

        // 3. Close workspace, view, inspector, thumbnail, action center, connection drivers.
        do {
            let closeJson = try UiJson.encode(WorkspaceIntent.closeWorkspace)
            _ = try? await workspaceDriver.dispatchJson(intentJson: closeJson)
            let wsReport = try await workspaceDriver.close()
            if !wsReport.clean { errors.append(contentsOf: wsReport.errors) }
        } catch {
            errors.append("workspace: \(error.localizedDescription)")
        }

        for (sessionId, driver) in viewDrivers {
            do {
                let report = try await driver.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("view[\(sessionId)]: \(error.localizedDescription)")
            }
        }
        viewDrivers.removeAll()
        viewTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        viewTasks.removeAll()

        for (paneId, driver) in inspectorDrivers {
            do {
                let report = try await driver.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("inspector[\(paneId)]: \(error.localizedDescription)")
            }
        }
        inspectorDrivers.removeAll()
        inspectorTasks.values.flatMap { $0 }.forEach { $0.cancel() }
        inspectorTasks.removeAll()

        do {
            let report = try await thumbnailsDriver.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        } catch {
            errors.append("thumbnails: \(error.localizedDescription)")
        }

        do {
            let report = try await actionCenterDriver.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        } catch {
            errors.append("actionCenter: \(error.localizedDescription)")
        }

        do {
            let report = try await connectionDriver.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        } catch {
            errors.append("connection: \(error.localizedDescription)")
        }

        // Stop management observation streams WITHOUT cancelling running backend jobs!
        let mgmt = detachManagementStateLocked()
        if let mgmt {
            do {
                let report = try await mgmt.close()
                if !report.clean { errors.append(contentsOf: report.errors) }
            } catch {
                errors.append("management: \(error.localizedDescription)")
            }
        }

        coreTasks.forEach { $0.cancel() }
        coreTasks.removeAll()

        // 4. Close TroveUiApp and owned TroveLibrary.
        do {
            let appReport = try await appDriver.close()
            if !appReport.clean { errors.append(contentsOf: appReport.errors) }
        } catch {
            errors.append("uiApp: \(error.localizedDescription)")
        }

        if let library {
            do {
                let libReport = try await library.close()
                if let first = libReport.firstError {
                    errors.append("library: \(first)")
                }
                for cleanupErr in libReport.cleanupErrors {
                    errors.append("libraryCleanup: \(cleanupErr)")
                }
            } catch {
                errors.append("library: \(error.localizedDescription)")
            }
        }

        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }

    private func recordError(_ error: Error) {
        let message = error.localizedDescription
        lastErrorMessage = message
        onErrorPresented?(message)
    }
}
