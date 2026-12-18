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
/// ordered audio ownership transitions, background pausing, and multi-phase cooperative close drain.
@MainActor
protocol MediaStageDrainParticipant: AnyObject {
    var mediaPaneId: String { get }
    func applyMuteAudioImmediately()
    func applyAudioState(volume: Float, effectiveMuted: Bool)
    func stopAudioTrackImmediately()
    func pauseMediaFromWorkspace()
    func resumeMediaFromWorkspace(positionMs: UInt64)
    func openMediaBindingFromWorkspace(_ binding: MediaPaneBinding, tabId: String)
    func drainForClose() async -> [String]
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
    private var isClosing = false

    private(set) var managementDriver: (any UiManagementDriver)?
    private var managementWatermark = EnvelopeWatermark()
    private var managementTasks: [Task<Void, Never>] = []
    private var lastSyncedJobsBadge: JobsBadge?

    /// Optional injectable factory for `UiViewEditorDriver` (production defaults to `appDriver.openViewEditorDriver`).
    var viewEditorDriverFactory: ((String?, Bool) async throws -> any UiViewEditorDriver)?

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
    private var managementObservers: [UUID: (ManagementSnapshot) -> Void] = [:]
    private var viewsCatalogObservers: [UUID: (ViewListEnvelope) -> Void] = [:]
    private var conflictObservers: [UUID: (ConflictRequiresReloadFact) -> Void] = [:]
    private var authRevokedObservers: [UUID: (String) -> Void] = [:]
    private var viewObservers: [String: [UUID: (ViewSnapshot) -> Void]] = [:]
    private var inspectorObservers: [String: [UUID: (InspectorSnapshot) -> Void]] = [:]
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
        for observer in connectionObservers.values {
            observer(decoded)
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

    // MARK: - Media Participant Registry

    func registerMediaParticipant(_ participant: any MediaStageDrainParticipant) {
        mediaParticipants[participant.mediaPaneId] = WeakMediaParticipant(participant)
    }

    func unregisterMediaParticipant(paneId: String) {
        mediaParticipants.removeValue(forKey: paneId)
    }

    func clearAudioEventLog() {
        audioEventLog.removeAll()
    }

    // MARK: - Session Acquisition (Per-Pane View / Inspector / MediaStage)

    @discardableResult
    func ensureViewSession(sessionId: String, viewId: String, specJson: String? = nil) async throws -> ViewSnapshot? {
        if let existing = viewSnapshots[sessionId] {
            return existing
        }
        if viewDrivers[sessionId] == nil {
            let driver = try await appDriver.openViewDriver(sessionId: sessionId, viewId: viewId, specJson: specJson)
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
        return viewSnapshots[sessionId]
    }

    @discardableResult
    func ensureInspectorSession(paneId: String) throws -> InspectorSnapshot? {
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
            inspectorTasks[paneId] = [stateTask]
        }
        return inspectorSnapshots[paneId]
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
        guard !isClosed, let driver = viewDrivers[sessionId] else { return viewSnapshots[sessionId] }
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
        guard !isClosed else { return inspectorSnapshots[paneId] }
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
        guard !isClosed else { return actionCenterSnapshot }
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
        if isClosed {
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
        guard !isClosed else { return }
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
    /// starts streaming its snapshots & facts, and syncs live `JobsBadge` counts to the sidebar.
    func attachManagementDriver(_ driver: any UiManagementDriver) {
        managementTasks.forEach { $0.cancel() }
        managementTasks.removeAll()
        managementWatermark = EnvelopeWatermark()
        managementDriver = driver

        if let initial = try? driver.snapshot() {
            applyManagementEnvelope(initial)
        }

        let states = driver.states()
        let stateTask = Task { @MainActor [weak self] in
            do {
                for try await envelope in states {
                    guard let self, !Task.isCancelled else { break }
                    self.applyManagementEnvelope(envelope)
                }
            } catch {}
        }
        let facts = driver.facts()
        let factTask = Task { @MainActor [weak self] in
            do {
                for try await _ in facts {
                    guard let self, !Task.isCancelled else { break }
                    if let current = try? driver.snapshot() {
                        self.applyManagementEnvelope(current)
                    }
                }
            } catch {}
        }
        managementTasks = [stateTask, factTask]
    }

    /// Returns the attached `UiManagementDriver` or attaches via `launchConfiguration.managementSock` if configured.
    @discardableResult
    func ensureManagementSession() throws -> any UiManagementDriver {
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

    private func applyManagementEnvelope(_ envelope: UiSnapshotEnvelope) {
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
                guard let self, !self.isClosed else { return }
                _ = await self.dispatchWorkspace(.updateJobsBadge(badge: badge))
            }
        }
    }

    @discardableResult
    func dispatchSubscription(_ intent: SubscriptionOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed else { return managementSnapshot }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchSubscriptionJson(intentJson: json)
            applyManagementEnvelope(envelope)
            return managementSnapshot
        } catch {
            recordError(error)
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchRoute(_ intent: RouteOpsIntent) async -> ManagementSnapshot? {
        guard !isClosed else { return managementSnapshot }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchRouteJson(intentJson: json)
            applyManagementEnvelope(envelope)
            return managementSnapshot
        } catch {
            recordError(error)
            return managementSnapshot
        }
    }

    @discardableResult
    func dispatchActivity(_ intent: ActivityIntent) async -> ManagementSnapshot? {
        guard !isClosed else { return managementSnapshot }
        guard let driver = try? ensureManagementSession() else {
            recordError(UiHostError.managementUnavailable)
            return managementSnapshot
        }
        do {
            let json = try UiJson.encode(intent)
            let envelope = try await driver.dispatchActivityJson(intentJson: json)
            applyManagementEnvelope(envelope)
            return managementSnapshot
        } catch {
            recordError(error)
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
            // Strictly execute mute BEFORE any subsequent apply_audio_state directive.
            audioEventLog.append(.muteAudioPane(paneId: paneId))
            mediaParticipants[paneId]?.value?.applyMuteAudioImmediately()

        case let .applyAudioState(paneId, volume, effectiveMuted):
            audioEventLog.append(.applyAudioState(paneId: paneId, volume: volume, effectiveMuted: effectiveMuted))
            mediaParticipants[paneId]?.value?.applyAudioState(volume: volume, effectiveMuted: effectiveMuted)

        case let .stopAudioTrack(paneId):
            audioEventLog.append(.stopAudioTrack(paneId: paneId))
            mediaParticipants[paneId]?.value?.stopAudioTrackImmediately()

        case let .pauseMediaPane(paneId):
            audioEventLog.append(.pauseMediaPane(paneId: paneId))
            mediaParticipants[paneId]?.value?.pauseMediaFromWorkspace()

        case let .resumeMediaPane(paneId, positionMs):
            // Never auto-resume while app scene is backgrounded.
            guard !isBackgrounded else { return }
            audioEventLog.append(.resumeMediaPane(paneId: paneId, positionMs: positionMs))
            mediaParticipants[paneId]?.value?.resumeMediaFromWorkspace(positionMs: positionMs)

        case let .openMediaInPane(tabId, paneId, media):
            mediaParticipants[paneId]?.value?.openMediaBindingFromWorkspace(media, tabId: tabId)

        case let .cloneViewSession(_, toSessionId, context):
            _ = try? await ensureViewSession(sessionId: toSessionId, viewId: context.viewId)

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

    private func handleViewFact(sessionId: String, fact: UiFactEvent) async {
        if fact.kind == "media_open_ready",
           let target = try? UiJson.decode(MediaOpenTarget.self, from: fact.json)
        {
            guard let ws = workspaceSnapshot else { return }
            // Locate the tab & pane owning this view session.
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
            // Clear inspectors, withdraw thumbnails, and halt active media stages immediately.
            for paneId in Array(inspectorDrivers.keys) {
                _ = await dispatchInspector(paneId: paneId, .clear)
            }
            _ = await dispatchThumbnails(.setViewport(
                viewportId: thumbnailSnapshot?.viewportId ?? "revoked",
                generation: (thumbnailSnapshot?.generation ?? 0) + 1,
                visible: [],
                prefetch: []
            ))
            for participant in mediaParticipants.values {
                participant.value?.stopAudioTrackImmediately()
                participant.value?.pauseMediaFromWorkspace()
            }
            for observer in authRevokedObservers.values {
                observer(reason)
            }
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
            participant.value?.pauseMediaFromWorkspace()
            participant.value?.applyMuteAudioImmediately()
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
            if let participant = mediaParticipants[mediaPaneId]?.value {
                _ = await participant.drainForClose()
            }
            if let driver = mediaStageDrivers.removeValue(forKey: mediaPaneId) {
                _ = try? await driver.close()
            }
            mediaStageTasks.removeValue(forKey: mediaPaneId)?.forEach { $0.cancel() }
            mediaStageSnapshots.removeValue(forKey: mediaPaneId)
            mediaStageWatermarks.removeValue(forKey: mediaPaneId)
            mediaParticipants.removeValue(forKey: mediaPaneId)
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
            if let driver = inspectorDrivers.removeValue(forKey: paneId) {
                _ = try? await driver.close()
            }
            inspectorTasks.removeValue(forKey: paneId)?.forEach { $0.cancel() }
            inspectorSnapshots.removeValue(forKey: paneId)
            inspectorWatermarks.removeValue(forKey: paneId)
        }
    }

    /// Cooperative shutdown sequence invoked by Catalyst `⌘Q` Quit Trove or teardown:
    /// 1. Drains all mounted `MediaStageViewController` players/surfaces and acknowledges Rust close phases.
    /// 2. Dispatches `WorkspaceIntent.closeWorkspace` and closes all child sessions.
    /// 3. Closes `TroveUiApp` and `TroveLibrary` and returns aggregated `UiCloseReport`.
    func closeAll() async -> UiCloseReport {
        if isClosed || isClosing {
            return UiCloseReport(clean: true, errors: [])
        }
        isClosing = true

        var errors: [String] = []

        // 1. Drain all mounted media stages first (StopAudio -> ReleaseSurfaces -> AwaitBackendClose).
        for (paneId, weakRef) in mediaParticipants {
            if let participant = weakRef.value {
                let stageErrors = await participant.drainForClose()
                errors.append(contentsOf: stageErrors.map { "media[\(paneId)]: \($0)" })
            }
        }
        mediaParticipants.removeAll()
        isClosed = true

        // 2. Close every per-pane media stage driver.
        for (paneId, driver) in mediaStageDrivers {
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
        managementTasks.forEach { $0.cancel() }
        managementTasks.removeAll()
        if let mgmt = managementDriver {
            managementDriver = nil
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
