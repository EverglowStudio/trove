import QuartzCore
import TroveFfiApple
import UIKit
import WeftMediaApple

/// Commit at the end of the drag. Playback reports must not move the thumb under the pointer.
@MainActor
final class MediaSeekSlider: UISlider {
    var onCommit: ((UInt64) -> Void)?

    init() {
        super.init(frame: .zero)
        accessibilityIdentifier = "trove.video-seek"
        accessibilityLabel = "Playback position"
        isContinuous = false
        isEnabled = false
        addTarget(self, action: #selector(commit), for: .valueChanged)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    func resetTarget() {
        cancelTracking(with: nil)
        isEnabled = false
        value = 0
    }

    func display(positionMs: UInt64, durationMs: UInt64) {
        guard !isTracking, durationMs > 0 else { return }
        maximumValue = Float(durationMs)
        value = Float(min(positionMs, durationMs))
        isEnabled = true
    }

    @objc private func commit() {
        guard isEnabled, value.isFinite, value >= 0, value < Float(UInt64.max) else { return }
        onCommit?(UInt64(value))
    }
}


/// Pure UIKit Media Stage hosting native `VideoSurface.SurfaceView` (`CAMetalLayer` + `MPVVideoBackend`),
/// `ImageStageView` (`ImagePresentation`), and `ComicStageView` (`ComicPresentation`).
/// Supports independent dual simultaneous libmpv playback coordinated by Rust `TroveUiWorkspace`
/// audio ownership facts and executes real multi-phase cooperative close drain.
@MainActor
final class MediaStageViewController: UIViewController, MediaStageDrainParticipant {
    let host: UiHostController
    /// Mutable owning tab ID updated whenever this pane reparents across tabs (3A-P1-7).
    var tabId: String
    let paneId: String

    var mediaPaneId: String { paneId }
    var resolvedTabId: String { host.currentTabId(forPaneId: paneId) ?? tabId }

    /// Stable video surface instance preserved across drag-to-split / merge tree reorganizations (B01/B05).
    let videoSurfaceView = VideoSurface.SurfaceView()

    private(set) var currentSnapshot: MediaStageSnapshot?
    private(set) var videoBackend: MPVVideoBackend?
    private(set) var videoBridge: TroveVideoBridge?
    private(set) var mediaSession: TroveMediaSession?
    private(set) var libraryMedia: TroveLibraryMedia?
    private(set) var imagePresentation: ImagePresentation?
    private(set) var comicPresentation: ComicPresentation?

    /// Retained unacknowledged backend resources kept alive when MPV close is unacknowledged so Rust never deadlocks (3A-P0-5).
    private(set) var unacknowledgedRetainedResources: [AnyObject] = []
    /// Test hook verifying unacknowledged MPV close skips Rust reader close and yields non-clean UiCloseReport.
    var simulateUnacknowledgedBackendCloseForTesting: Bool = false

    /// Auditable lifecycle counters & audio state for contract verification (B01, B04, B05, close drain).
    private(set) var backendOpenCount: Int = 0
    private(set) var appliedVolume: Float = 1.0
    private(set) var effectiveMuted: Bool = true
    private(set) var audioStoppedCount: Int = 0
    private(set) var retiredNativeGenerations: [UInt64] = []
    private(set) var acknowledgedClosePhases: [String] = []
    private(set) var isMaximized: Bool = false
    private(set) var isPinned: Bool = false

    private var stageToken: UUID?
    private var workToken: UUID?
    private var cancelToken: UUID?
    private var workspaceToken: UUID?

    private var mediaStateStream: UniFfiStream<MediaState>?
    private var mediaStateTask: Task<Void, Never>?
    private var backendRequestStream: UniFfiStream<BackendRequest>?
    private var backendRequestTask: Task<Void, Never>?

    // Single task-ID-deduplicated serialized work executor (3A-P0-4).
    private var processedWorkTaskIds: Set<UInt64> = []
    private var activeTasksById: [UInt64: Task<Void, Never>] = [:]
    private var workChainTask: Task<Void, Never>?

    // Generation-safe serialized native attachment (3A-P1-6).
    private var attachTask: Task<Void, Never>?
    private var expectedAttachGeneration: UInt64 = 0
    private var mountedMediaGeneration: UInt64 = 0

    // Idempotent shared close drain (3A-P0-6).
    private var drainTask: Task<[String], Never>?
    private var accumulatedDrainErrors: [String] = []
    private var finishedObservingClose = false
    private var closePhaseContinuations: [CheckedContinuation<Void, Never>] = []
    var isWaitingForTerminalClose: Bool { !closePhaseContinuations.isEmpty }

    // Persisted media restore, media-kind workspace sync, + player-focused inspector sync (3A-P1-8, 3A-P1-9, B04/B05, P1-6/P1-7).
    private var hasRestoredPersistedBinding = false
    private var isRestoringPersistedBinding = false
    private(set) var pendingInitialSeekMs: UInt64?
    private var pendingInitialSeekFileId: String?
    private var dispatchedInitialSeekGeneration: UInt64?
    /// Monotonic epoch incremented on every explicit user seek so stale pre-seek playback observations
    /// (e.g. a late `83_000 ms` callback arriving after explicit `Seek(0)`) can NEVER clobber it (P1-5).
    private(set) var explicitSeekEpoch: UInt64 = 0
    private var pendingExplicitSeekTargetMs: UInt64?
    private var pendingExplicitSeekGeneration: UInt64?
    private var preSeekBackendGeneration: UInt64?
    private var lastSyncedInspectorTargetKey: String?
    private var previousMediaKind: MediaItemKind?
    private var lastWorkspaceStageSyncKey: String?

    // Native sub-stages
    private let stageCanvas = UIView()
    private var imageStageView: ImageStageView?
    private(set) var comicReaderView: ComicReaderView?

    // Floating chrome (media starts flush at pane top edge!)
    private let topOverlayBar = UIView()
    private let titleLabel = UILabel()
    private let pinButton = UIButton(type: .system)
    private let maximizeButton = UIButton(type: .system)

    private let bottomOverlayBar = UIView()
    private let leadingTransportSpace = UIView()
    private let trailingTransportSpace = UIView()
    private let prevWorkButton = UIButton(type: .system)
    private let prevItemButton = UIButton(type: .system)
    private let playPauseButton = UIButton(type: .system)
    private let nextItemButton = UIButton(type: .system)
    private let nextWorkButton = UIButton(type: .system)
    private let positionLabel = UILabel()
    private let seekSlider = MediaSeekSlider()
    private let muteButton = UIButton(type: .system)
    private let volumeSlider = UISlider()

    private let boundaryPill = UILabel()
    private let errorOverlay = UIView()
    private let errorMessageLabel = UILabel()
    private let retryButton = UIButton(type: .system)

    init(host: UiHostController, tabId: String, paneId: String) {
        self.host = host
        self.tabId = tabId
        self.paneId = paneId
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    deinit {
        attachTask?.cancel()
        mediaStateTask?.cancel()
        backendRequestTask?.cancel()
        activeTasksById.values.forEach { $0.cancel() }
        let host = self.host
        let paneId = self.paneId
        let sTok = stageToken
        let wTok = workToken
        let cTok = cancelToken
        let wsTok = workspaceToken
        Task { @MainActor in
            host.unbindMediaStageFromWorkspace(paneId: paneId)
            host.unregisterMediaParticipant(paneId: paneId)
            if let sTok { host.removeMediaStageObserver(paneId: paneId, token: sTok) }
            if let wTok { host.removeMediaWorkObserver(paneId: paneId, token: wTok) }
            if let cTok { host.removeMediaTaskCancelledObserver(paneId: paneId, token: cTok) }
            if let wsTok { host.removeWorkspaceObserver(wsTok) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        // The canvas and overlays stay black even when the surrounding workspace is light.
        overrideUserInterfaceStyle = .dark
        view.backgroundColor = .black
        view.accessibilityIdentifier = "trove.media-stage.\(paneId)"

        buildHierarchy()

        // Tap anywhere on the stage to focus this media pane and claim audio ownership via Rust.
        let focusTap = UITapGestureRecognizer(target: self, action: #selector(handleStageTapped))
        focusTap.cancelsTouchesInView = false
        stageCanvas.addGestureRecognizer(focusTap)

        host.registerMediaParticipant(self)
        _ = try? host.ensureMediaStageSession(paneId: paneId)
        host.bindMediaStageToWorkspace(
            paneId: paneId,
            tabId: resolvedTabId,
            activateAudioOnTransition: true
        )

        stageToken = host.observeMediaStage(paneId: paneId) { [weak self] snapshot in
            self?.applyStageSnapshot(snapshot)
        }
        workToken = host.observeMediaWork(paneId: paneId) { [weak self] pending in
            self?.enqueuePendingWork(pending)
        }
        cancelToken = host.observeMediaTaskCancelled(paneId: paneId) { [weak self] taskId in
            self?.activeTasksById.removeValue(forKey: taskId)?.cancel()
        }
        workspaceToken = host.observeWorkspace { [weak self] ws in
            self?.syncPaneWorkspaceFlags(ws)
        }
    }

    // MARK: - Local File Attach Helper (Supports Real Dual libmpv Testing & Fixture Playback)

    /// Attaches a real `TroveMediaSession.openFile(path:)` + `TroveVideoBridge` + `MPVVideoBackend`
    /// onto `videoSurfaceView`'s `CAMetalLayer` without touching any external daemon.
    func attachLocalFileSession(url: URL, autoPlay: Bool = false) async throws {
        attachTask?.cancel()
        if let prev = attachTask { await prev.value }
        expectedAttachGeneration &+= 1
        let gen = expectedAttachGeneration
        releaseAllNativeSurfaces()
        _ = await teardownLocalBackend(closeRustMediaIfOwned: true)
        let opened = try await TroveMediaSession.openFile(path: url.path)
        guard expectedAttachGeneration == gen else {
            _ = try? await opened.close()
            return
        }
        let hint = MediaFileHint(name: url.lastPathComponent, mediaType: nil)
        try await attachMediaSession(opened, hint: hint, autoPlay: autoPlay, expectedGeneration: gen)
    }

    /// Attaches an already-opened `TroveMediaSession` (e.g. from `TroveLibraryMedia.media()`) safely for `expectedGeneration` (3A-P1-6).
    func attachMediaSession(
        _ opened: TroveMediaSession,
        hint: MediaFileHint,
        autoPlay: Bool,
        expectedGeneration: UInt64? = nil
    ) async throws {
        let gen = expectedGeneration ?? expectedAttachGeneration
        // Always clear any obsolete subviews before mounting replacement media (3A-P1-6).
        releaseAllNativeSurfaces()

        let route = try await opened.selectReader(hint: hint, explicitVideo: nil)
        guard expectedAttachGeneration == gen, !Task.isCancelled else {
            return
        }
        mediaSession = opened

        switch route {
        case .video:
            let bridge = TroveVideoBridge(session: opened) { [weak self] error in
                self?.reportRuntimeError(error, mediaGeneration: gen)
            }
            let backend = MPVVideoBackend(bridge: bridge)
            let requests = try opened.attachBackend()

            guard expectedAttachGeneration == gen, !Task.isCancelled else {
                try? await requests.close()
                _ = await backend.waitUntilClosed()
                return
            }

            videoBridge = bridge
            videoBackend = backend
            backendOpenCount += 1
            videoSurfaceView.isHidden = false
            videoSurfaceView.setVideoLayer(backend.layer)

            // Apply current effective audio state directly to libmpv immediately (3A-P1-3).
            _ = await backend.setAudio(muted: effectiveMuted, volume: Double(appliedVolume))

            backendRequestStream = requests
            backendRequestTask = Task { @MainActor [weak self] in
                do {
                    for try await request in requests {
                        guard let self, !Task.isCancelled, self.expectedAttachGeneration == gen else { break }
                        backend.apply(try bridge.request(request))
                    }
                } catch {
                    if let self, !Task.isCancelled, self.expectedAttachGeneration == gen {
                        self.reportRuntimeError(error, mediaGeneration: gen)
                        if let closeReq = try? opened.command(command: .close),
                           let mapped = try? bridge.request(closeReq)
                        {
                            backend.apply(mapped)
                        }
                    }
                }
            }

            let stateUpdates = opened.states()
            mediaStateStream = stateUpdates
            mediaStateTask = Task { @MainActor [weak self] in
                do {
                    var reportedCapabilities = false
                    for try await state in stateUpdates {
                        guard let self, !Task.isCancelled, self.expectedAttachGeneration == gen else { break }
                        if !reportedCapabilities, let capabilities = state.capabilities {
                            reportedCapabilities = true
                            _ = await self.host.dispatchMediaStage(
                                paneId: self.paneId,
                                .observeBackendReady(
                                    mediaGeneration: gen,
                                    durationMs: capabilities.durationUs.map { $0 / 1_000 }
                                )
                            )
                            guard !Task.isCancelled, self.expectedAttachGeneration == gen,
                                  opened.snapshot().generation == state.generation else { continue }
                        }
                        await self.handleMediaSessionState(state, mediaGeneration: gen)
                    }
                } catch {
                    if let self, !Task.isCancelled, self.expectedAttachGeneration == gen {
                        self.reportRuntimeError(error, mediaGeneration: gen)
                    }
                }
            }

            // Rust issues the restore seek once native capabilities arrive. Keep the initial load paused.
            let effectiveRestoreSeekMs = pendingInitialSeekMs ?? currentSnapshot?.restorePendingPositionMs
            if autoPlay, effectiveRestoreSeekMs == nil, !Task.isCancelled, !host.isAuthorizationRevoked {
                _ = try? opened.command(command: .play)
            } else {
                _ = try? opened.command(command: .pause)
            }

        case .image:
            videoSurfaceView.isHidden = true
            let driver = libraryMedia == nil ? nil : host.imageStage(for: paneId)
            let presentation = try ImagePresentation(media: opened, stage: driver) { [weak self] error in
                self?.reportRuntimeError(error)
            }
            guard expectedAttachGeneration == gen, !Task.isCancelled else {
                try? await presentation.close()
                return
            }
            imagePresentation = presentation
            let stage = ImageStageView(presentation: presentation)
            stage.translatesAutoresizingMaskIntoConstraints = false
            stageCanvas.addSubview(stage)
            NSLayoutConstraint.activate([
                stage.topAnchor.constraint(equalTo: stageCanvas.topAnchor),
                stage.leadingAnchor.constraint(equalTo: stageCanvas.leadingAnchor),
                stage.trailingAnchor.constraint(equalTo: stageCanvas.trailingAnchor),
                stage.bottomAnchor.constraint(equalTo: stageCanvas.bottomAnchor),
            ])
            imageStageView = stage

        case let .comic(format):
            // 3A-P1-16: Mount reactive `ComicReaderView` (subscribes to ComicPresentation updates & exposes navigation).
            videoSurfaceView.isHidden = true
            let presentation = ComicPresentation(media: opened, format: format) { [weak self] error in
                self?.reportRuntimeError(error)
            }
            guard expectedAttachGeneration == gen, !Task.isCancelled else {
                try? await presentation.close()
                return
            }
            comicPresentation = presentation
            let reader = ComicReaderView(presentation: presentation, minStageHeight: 200)
            reader.translatesAutoresizingMaskIntoConstraints = false
            stageCanvas.addSubview(reader)
            NSLayoutConstraint.activate([
                reader.topAnchor.constraint(equalTo: topOverlayBar.bottomAnchor),
                reader.leadingAnchor.constraint(equalTo: stageCanvas.leadingAnchor),
                reader.trailingAnchor.constraint(equalTo: stageCanvas.trailingAnchor),
                reader.bottomAnchor.constraint(equalTo: bottomOverlayBar.topAnchor),
            ])
            comicReaderView = reader

        case .source:
            videoSurfaceView.isHidden = false
        }
    }

    // MARK: - MediaStageDrainParticipant (Strict Rust Audio Ownership & Close Drain)

    func applyMuteAudioImmediately() async {
        effectiveMuted = true
        updateAudioControlsAppearance()
        // 3A-P1-3: Await real libmpv `"mute"` completion BEFORE returning so old player mutes strictly before new player unmutes!
        if let backend = videoBackend {
            _ = await backend.setAudio(muted: true, volume: Double(appliedVolume))
        }
    }

    func applyAudioState(volume: Float, effectiveMuted: Bool) async {
        guard !host.isAuthorizationRevoked else { return }
        appliedVolume = max(0.0, min(1.0, volume))
        // Respect manual user_muted precedence strictly.
        let manualMuted = currentSnapshot?.userMuted ?? false
        let resolvedMuted = manualMuted ? true : effectiveMuted
        self.effectiveMuted = resolvedMuted
        if !volumeSlider.isTracking { volumeSlider.value = appliedVolume }
        updateAudioControlsAppearance()
        if let backend = videoBackend {
            _ = await backend.setAudio(muted: resolvedMuted, volume: Double(appliedVolume))
        }
    }

    func stopAudioTrackImmediately() async {
        audioStoppedCount += 1
        effectiveMuted = true
        updateAudioControlsAppearance()
        if let backend = videoBackend {
            _ = await backend.setAudio(muted: true, volume: Double(appliedVolume))
        }
        _ = try? mediaSession?.command(command: .pause)
    }

    func pauseMediaFromWorkspace() {
        _ = try? mediaSession?.command(command: .pause)
    }

    func resumeMediaFromWorkspace(positionMs: UInt64) {
        if positionMs > 0 {
            _ = try? mediaSession?.command(command: .seek(positionUs: positionMs * 1_000))
        }
        _ = try? mediaSession?.command(command: .play)
    }

    func openMediaBindingFromWorkspace(_ binding: MediaPaneBinding, tabId: String) {
        self.tabId = tabId
        hasRestoredPersistedBinding = true
        let target = MediaOpenTarget(
            sessionId: "workspace-\(tabId)",
            queryGeneration: 1,
            rowId: binding.rowId,
            title: binding.title,
            workId: binding.workId,
            artifactId: binding.artifactId,
            bindingId: binding.bindingId,
            fileId: binding.fileId,
            expectedHash: binding.expectedHash,
            expectedSize: binding.expectedSize,
            aliasOccurrence: binding.aliasOccurrence,
            mediaKind: binding.mediaKind
        )
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .openTarget(target: target))
        }
    }

    func openMediaSequenceFromWorkspace(
        _ sequence: MediaSequence,
        groupIndex: Int,
        memberIndex: Int,
        tabId: String
    ) {
        self.tabId = tabId
        Task { @MainActor in
            _ = await host.dispatchMediaStage(
                paneId: paneId,
                .openSequence(sequence: sequence, groupIndex: groupIndex, memberIndex: memberIndex)
            )
        }
    }

    /// Invalidate every surface synchronously before the host awaits audio shutdown.
    func detachProtectedMediaForAuthRevocation() {
        attachTask?.cancel()
        expectedAttachGeneration &+= 1
        currentSnapshot = nil
        releaseAllNativeSurfaces()
        titleLabel.text = "Authorization Revoked"
        errorOverlay.isHidden = false
        errorMessageLabel.text = "Authorization revoked"
        retryButton.isHidden = true
    }

    /// Executes real multi-phase cooperative close drain via ONE single task-ID-deduplicated executor (3A-P0-4, P0-5, P0-6).
    /// Concurrent/repeated callers join the exact same retained `drainTask` and receive real accumulated errors.
    func drainForClose() async -> [String] {
        if let existing = drainTask {
            return await existing.value
        }
        let task = Task<[String], Never> { @MainActor in
            await self.performDrainForClose()
        }
        drainTask = task
        return await task.value
    }

    private func performDrainForClose() async -> [String] {
        host.unbindMediaStageFromWorkspace(paneId: paneId)
        attachTask?.cancel()
        if let pendingAttach = attachTask {
            await pendingAttach.value
        }
        expectedAttachGeneration &+= 1

        let hasDriver = host.hasMediaStageDriver(paneId: paneId)
        if hasDriver {
            let closeSnap = await host.dispatchMediaStage(paneId: paneId, .close)
            // The automatic binding has already been detached. Flush the final
            // resume point before the workspace is saved, even on immediate quit.
            if closeSnap?.positionIsExplicit == true, closeSnap?.positionMs == 0 {
                _ = await host.syncMediaStageToWorkspace(paneId: paneId, tabId: resolvedTabId, activateAudio: false)
            }
            // Enqueue any pending work emitted synchronously by `.close`.
            if let closeSnap {
                for item in closeSnap.pendingWork {
                    enqueuePendingWork(item)
                }
            }
            for item in host.pendingMediaStageWork(paneId: paneId) {
                enqueuePendingWork(item)
            }

            // An empty pendingWork during DrainingReads is not terminal. Keep servicing native work
            // until the closed snapshot arrives or Rust ends this driver's state stream.
            await waitForTerminalClosePhaseIfNeeded()
        }

        // Wait for any serialized work task to complete.
        if let chain = workChainTask {
            await chain.value
        }

        // Final safety cleanup only if native surfaces or local backend are still mounted.
        releaseAllNativeSurfaces()
        if videoBackend != nil || imagePresentation != nil || comicPresentation != nil || mediaSession != nil {
            let (ack, err) = await teardownLocalBackend(closeRustMediaIfOwned: libraryMedia == nil)
            if !ack, err == nil {
                accumulatedDrainErrors.append("mpv backend close unacknowledged")
            } else if let err {
                accumulatedDrainErrors.append(err)
            }
        }
        return accumulatedDrainErrors
    }

    func receiveMediaDrainProgress(phase: MediaStageClosePhase, pendingWork: [PendingMediaStageWork]) {
        for pending in pendingWork {
            enqueuePendingWork(pending)
        }
        if case .closed = phase {
            finishCloseObservation()
        }
    }

    func mediaStageStatesEnded() {
        finishCloseObservation()
    }

    private func finishCloseObservation() {
        // Both signals can precede waiter registration, even after the UI snapshot was cleared.
        finishedObservingClose = true
        resumeClosePhaseWaiters()
    }

    private func waitForTerminalClosePhaseIfNeeded() async {
        guard host.hasMediaStageDriver(paneId: paneId), !finishedObservingClose else { return }
        // An idle driver did not start a drain. A revoked UI snapshot cannot establish that.
        if !host.isAuthorizationRevoked, currentSnapshot?.closePhase == .idle { return }
        await withCheckedContinuation { continuation in
            closePhaseContinuations.append(continuation)
        }
    }

    private func resumeClosePhaseWaiters() {
        guard !closePhaseContinuations.isEmpty else { return }
        let waiters = closePhaseContinuations
        closePhaseContinuations.removeAll()
        for cont in waiters {
            cont.resume()
        }
    }

    // MARK: - Keyboard Action Hooks (Dispatched by WorkspaceRootViewController)

    func performTogglePlayPause() {
        guard let snapshot = currentSnapshot, snapshot.currentTarget?.mediaKind.supportsAudio == true else { return }
        let action = snapshot.playPauseAction
        let currentTab = resolvedTabId
        Task { @MainActor [weak self] in
            guard let self, self.currentSnapshot?.hasSameActiveTarget(as: snapshot) == true,
                  !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
            if snapshot.playbackIntent == .paused {
                _ = await self.host.dispatchWorkspace(.activateAudioPane(tabId: currentTab, paneId: self.paneId))
                guard self.currentSnapshot?.hasSameActiveTarget(as: snapshot) == true else { return }
            }
            _ = await self.host.dispatchMediaStage(paneId: self.paneId, action)
        }
    }

    func performNavigatePrevWork() {
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .navigatePrevWork)
        }
    }

    func performNavigateNextWork() {
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .navigateNextWork)
        }
    }

    func performNavigatePrevItem() {
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .navigatePrevItem)
        }
    }

    func performNavigateNextItem() {
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .navigateNextItem)
        }
    }

    // MARK: - UI Construction

    private func buildHierarchy() {
        stageCanvas.translatesAutoresizingMaskIntoConstraints = false
        stageCanvas.backgroundColor = .black
        view.addSubview(stageCanvas)

        // Video surface starts flush at pane top edge and fills stageCanvas.
        videoSurfaceView.translatesAutoresizingMaskIntoConstraints = false
        stageCanvas.addSubview(videoSurfaceView)

        // Top floating overlay bar
        topOverlayBar.translatesAutoresizingMaskIntoConstraints = false
        topOverlayBar.backgroundColor = UIColor.black.withAlphaComponent(0.65)
        view.addSubview(topOverlayBar)

        titleLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        titleLabel.textColor = .white
        titleLabel.lineBreakMode = .byTruncatingTail
        titleLabel.text = "Media Stage"
        titleLabel.translatesAutoresizingMaskIntoConstraints = false
        titleLabel.accessibilityIdentifier = "trove.media.title"

        pinButton.setImage(UIImage(systemName: "pin"), for: .normal)
        pinButton.tintColor = .white
        pinButton.accessibilityIdentifier = "trove.media.pin"
        pinButton.accessibilityLabel = "Pin Player"
        pinButton.addTarget(self, action: #selector(handlePinTapped), for: .touchUpInside)
        pinButton.translatesAutoresizingMaskIntoConstraints = false

        maximizeButton.setImage(UIImage(systemName: "arrow.up.left.and.arrow.down.right"), for: .normal)
        maximizeButton.tintColor = .white
        maximizeButton.accessibilityIdentifier = "trove.media.maximize"
        maximizeButton.accessibilityLabel = "Maximize Pane"
        maximizeButton.addTarget(self, action: #selector(handleMaximizeTapped), for: .touchUpInside)
        maximizeButton.translatesAutoresizingMaskIntoConstraints = false

        topOverlayBar.addSubview(titleLabel)
        topOverlayBar.addSubview(pinButton)
        topOverlayBar.addSubview(maximizeButton)

        // Bottom floating transport bar
        bottomOverlayBar.translatesAutoresizingMaskIntoConstraints = false
        bottomOverlayBar.backgroundColor = UIColor.black.withAlphaComponent(0.55)
        view.addSubview(bottomOverlayBar)

        configureTransportButton(prevWorkButton, symbol: "backward.end.fill", id: "trove.media.prev-work", action: #selector(handlePrevWork))
        configureTransportButton(prevItemButton, symbol: "chevron.left", id: "trove.media.prev-item", action: #selector(handlePrevItem))
        configureTransportButton(playPauseButton, symbol: "play.fill", id: "trove.video-play", action: #selector(handlePlayPause))
        configureTransportButton(nextItemButton, symbol: "chevron.right", id: "trove.media.next-item", action: #selector(handleNextItem))
        configureTransportButton(nextWorkButton, symbol: "forward.end.fill", id: "trove.media.next-work", action: #selector(handleNextWork))

        positionLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        positionLabel.textColor = .white
        positionLabel.text = "0:00"
        positionLabel.accessibilityIdentifier = "trove.video-position"

        seekSlider.onCommit = { [weak self] targetMs in
            guard let snapshot = self?.currentSnapshot,
                  snapshot.currentTarget?.mediaKind.supportsAudio == true else { return }
            Task { @MainActor [weak self] in
                guard let self, self.currentSnapshot?.hasSameActiveTarget(as: snapshot) == true,
                      !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
                _ = await self.performExplicitUserSeek(targetMs: targetMs)
            }
        }

        muteButton.setImage(UIImage(systemName: "speaker.slash.fill"), for: .normal)
        muteButton.tintColor = .white
        muteButton.accessibilityIdentifier = "trove.media.mute"
        muteButton.addTarget(self, action: #selector(handleMuteTapped), for: .touchUpInside)

        volumeSlider.isContinuous = false
        volumeSlider.accessibilityLabel = "Volume"
        volumeSlider.minimumValue = 0
        volumeSlider.maximumValue = 1
        volumeSlider.value = 1
        volumeSlider.accessibilityIdentifier = "trove.media.volume"
        let volumeWidth = volumeSlider.widthAnchor.constraint(equalToConstant: 72)
        volumeWidth.priority = .defaultHigh
        volumeWidth.isActive = true
        volumeSlider.addTarget(self, action: #selector(handleVolumeChanged), for: .valueChanged)

        let transportStack = UIStackView(arrangedSubviews: [
            prevWorkButton,
            prevItemButton,
            playPauseButton,
            nextItemButton,
            nextWorkButton,
            positionLabel,
            seekSlider,
            muteButton,
            volumeSlider,
        ])
        // Center the remaining navigation controls when a still image has no timeline.
        transportStack.insertArrangedSubview(leadingTransportSpace, at: 0)
        transportStack.addArrangedSubview(trailingTransportSpace)
        leadingTransportSpace.widthAnchor.constraint(equalTo: trailingTransportSpace.widthAnchor).isActive = true
        seekSlider.setContentHuggingPriority(.defaultLow, for: .horizontal)
        transportStack.axis = .horizontal
        transportStack.alignment = .center
        transportStack.spacing = 6
        transportStack.translatesAutoresizingMaskIntoConstraints = false
        bottomOverlayBar.addSubview(transportStack)

        // Boundary pill
        boundaryPill.font = .systemFont(ofSize: 12, weight: .semibold)
        boundaryPill.textColor = .white
        boundaryPill.backgroundColor = UIColor.black.withAlphaComponent(0.75)
        boundaryPill.layer.cornerRadius = 12
        boundaryPill.clipsToBounds = true
        boundaryPill.textAlignment = .center
        boundaryPill.isHidden = true
        boundaryPill.translatesAutoresizingMaskIntoConstraints = false
        boundaryPill.accessibilityIdentifier = "trove.media.boundary-notice"
        view.addSubview(boundaryPill)

        // In-place error overlay (keeps current target in place with Retry; never skips to next Work!)
        errorOverlay.backgroundColor = UIColor.black.withAlphaComponent(0.78)
        errorOverlay.layer.cornerRadius = 10
        errorOverlay.isHidden = true
        errorOverlay.translatesAutoresizingMaskIntoConstraints = false
        errorOverlay.accessibilityIdentifier = "trove.media.error-overlay"
        view.addSubview(errorOverlay)

        errorMessageLabel.font = .systemFont(ofSize: 13, weight: .medium)
        errorMessageLabel.textColor = .white
        errorMessageLabel.numberOfLines = 0
        errorMessageLabel.textAlignment = .center
        errorMessageLabel.translatesAutoresizingMaskIntoConstraints = false

        var retryConfig = UIButton.Configuration.filled()
        retryConfig.title = "Retry"
        retryButton.configuration = retryConfig
        retryButton.accessibilityIdentifier = "trove.media.retry"
        retryButton.addTarget(self, action: #selector(handleRetryTapped), for: .touchUpInside)
        retryButton.translatesAutoresizingMaskIntoConstraints = false

        let errStack = UIStackView(arrangedSubviews: [errorMessageLabel, retryButton])
        errStack.axis = .vertical
        errStack.alignment = .center
        errStack.spacing = 10
        errStack.translatesAutoresizingMaskIntoConstraints = false
        errorOverlay.addSubview(errStack)

        NSLayoutConstraint.activate([
            stageCanvas.topAnchor.constraint(equalTo: view.topAnchor),
            stageCanvas.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            stageCanvas.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            stageCanvas.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            videoSurfaceView.topAnchor.constraint(equalTo: stageCanvas.topAnchor),
            videoSurfaceView.leadingAnchor.constraint(equalTo: stageCanvas.leadingAnchor),
            videoSurfaceView.trailingAnchor.constraint(equalTo: stageCanvas.trailingAnchor),
            videoSurfaceView.bottomAnchor.constraint(equalTo: stageCanvas.bottomAnchor),

            topOverlayBar.topAnchor.constraint(equalTo: view.topAnchor),
            topOverlayBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            topOverlayBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            topOverlayBar.heightAnchor.constraint(equalToConstant: 36),

            titleLabel.leadingAnchor.constraint(equalTo: topOverlayBar.leadingAnchor, constant: 10),
            titleLabel.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            titleLabel.trailingAnchor.constraint(lessThanOrEqualTo: pinButton.leadingAnchor, constant: -8),

            pinButton.trailingAnchor.constraint(equalTo: maximizeButton.leadingAnchor, constant: -6),
            pinButton.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            pinButton.widthAnchor.constraint(equalToConstant: 28),
            pinButton.heightAnchor.constraint(equalToConstant: 28),

            maximizeButton.trailingAnchor.constraint(equalTo: topOverlayBar.trailingAnchor, constant: -8),
            maximizeButton.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            maximizeButton.widthAnchor.constraint(equalToConstant: 28),
            maximizeButton.heightAnchor.constraint(equalToConstant: 28),

            bottomOverlayBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            bottomOverlayBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            bottomOverlayBar.bottomAnchor.constraint(equalTo: view.bottomAnchor),
            bottomOverlayBar.heightAnchor.constraint(equalToConstant: 44),

            transportStack.leadingAnchor.constraint(equalTo: bottomOverlayBar.leadingAnchor, constant: 10),
            transportStack.trailingAnchor.constraint(equalTo: bottomOverlayBar.trailingAnchor, constant: -10),
            transportStack.topAnchor.constraint(equalTo: bottomOverlayBar.topAnchor),
            transportStack.bottomAnchor.constraint(equalTo: bottomOverlayBar.bottomAnchor),

            boundaryPill.centerXAnchor.constraint(equalTo: view.centerXAnchor),
            boundaryPill.bottomAnchor.constraint(equalTo: bottomOverlayBar.topAnchor, constant: -12),
            boundaryPill.heightAnchor.constraint(equalToConstant: 24),

            errorOverlay.centerXAnchor.constraint(equalTo: view.centerXAnchor),
            errorOverlay.centerYAnchor.constraint(equalTo: view.centerYAnchor),
            errorOverlay.widthAnchor.constraint(lessThanOrEqualTo: view.widthAnchor, multiplier: 0.8),

            errStack.topAnchor.constraint(equalTo: errorOverlay.topAnchor, constant: 16),
            errStack.bottomAnchor.constraint(equalTo: errorOverlay.bottomAnchor, constant: -16),
            errStack.leadingAnchor.constraint(equalTo: errorOverlay.leadingAnchor, constant: 16),
            errStack.trailingAnchor.constraint(equalTo: errorOverlay.trailingAnchor, constant: -16),
        ])
    }

    private func configureTransportButton(_ button: UIButton, symbol: String, id: String, action: Selector) {
        button.setImage(UIImage(systemName: symbol), for: .normal)
        button.tintColor = .white
        button.accessibilityIdentifier = id
        button.addTarget(self, action: action, for: .touchUpInside)
        let width = button.widthAnchor.constraint(equalToConstant: 26)
        width.priority = .defaultHigh
        width.isActive = true
        button.heightAnchor.constraint(equalToConstant: 26).isActive = true
    }

    // MARK: - Snapshot & Work Execution

    private func applyStageSnapshot(_ snapshot: MediaStageSnapshot) {
        if snapshot.mediaGeneration != currentSnapshot?.mediaGeneration ||
            snapshot.currentTarget?.fileId != currentSnapshot?.currentTarget?.fileId {
            volumeSlider.cancelTracking(with: nil)
            seekSlider.resetTarget()
        }
        currentSnapshot = snapshot
        let timed = snapshot.currentTarget?.mediaKind.supportsAudio == true
        for control in [playPauseButton, positionLabel, seekSlider, muteButton, volumeSlider] as [UIView] {
            if control.isHidden == timed { control.isHidden = !timed }
        }
        if leadingTransportSpace.isHidden != timed {
            leadingTransportSpace.isHidden = timed
            trailingTransportSpace.isHidden = timed
        }

        titleLabel.text = snapshot.currentTarget?.title ?? "Media Stage"

        // The button cancels a pending play even while the restore seek is in flight.
        let wantsPlay = snapshot.playbackIntent == .playing
        playPauseButton.setImage(UIImage(systemName: wantsPlay ? "pause.fill" : "play.fill"), for: .normal)
        playPauseButton.accessibilityIdentifier = wantsPlay ? "trove.video-pause" : "trove.video-play"
        if case let .error(err) = snapshot.playbackState {
            errorOverlay.isHidden = false
            errorMessageLabel.text = err.message
            retryButton.isHidden = !err.canRetryInPlace
        } else {
            errorOverlay.isHidden = true
        }

        if snapshot.loadingBoundary {
            boundaryPill.isHidden = false
            boundaryPill.text = "  Loading more…  "
        } else if let notice = snapshot.boundaryNotice {
            boundaryPill.isHidden = false
            boundaryPill.text = notice == .startOfSequence ? "  Start of sequence  " : "  End of sequence  "
        } else {
            boundaryPill.isHidden = true
        }

        let effectivePosMs = snapshot.restorePendingPositionMs ?? snapshot.positionMs
        let posSec = Double(effectivePosMs) / 1000.0
        positionLabel.text = Self.formatTime(seconds: posSec)
        if timed, let dur = snapshot.durationMs {
            seekSlider.display(positionMs: effectivePosMs, durationMs: dur)
        }

        if snapshot.userMuted {
            effectiveMuted = true
        }
        appliedVolume = snapshot.volume
        if !volumeSlider.isTracking { volumeSlider.value = snapshot.volume }
        updateAudioControlsAppearance()

        // B05 + S3A P1-5: Keep restored seek armed across delayed open, open failure, and `SeekCompleted`
        // until real player playback observes the restored timestamp (via `restorePositionSettled`) or
        // the user explicitly seeks / switches targets.
        syncRestoreGuardFromSnapshot(snapshot)

        // B04/B05: Sync active target binding, mediaKind (image <-> video), pause position, and audio ownership
        // back to Rust `WorkspaceSession` without clobbering an in-flight persisted position restore.
        syncStageStateToWorkspace(snapshot)

        // 3A-P1-9: Keep a per-pane InspectorSession synced to the active media target so player-focused
        // rating shortcuts (`1`-`5`/`0`) prepare exact OCC expected_version & previous_rating100 via Rust.
        syncPlayerInspectorTarget(snapshot.currentTarget)

        // Feed snapshot.pendingWork into the single deduplicated host-work executor (3A-P0-4).
        receiveMediaDrainProgress(phase: snapshot.closePhase, pendingWork: snapshot.pendingWork)

        // 3A-P1-6: Generation-safe serialized attachment when Rust attaches a new live `TroveLibraryMedia`.
        if let activeGen = snapshot.activeMediaGeneration,
           activeGen != mountedMediaGeneration,
           case .idle = snapshot.closePhase,
           !host.isAuthorizationRevoked,
           let liveMedia = host.activeMediaHandle(for: paneId)
        {
            mountedMediaGeneration = activeGen
            expectedAttachGeneration = activeGen
            let shouldAutoPlay = snapshot.playbackIntent == .playing && pendingInitialSeekMs == nil
            let previousAttach = attachTask
            previousAttach?.cancel()
            attachTask = Task { @MainActor [weak self] in
                guard let self else { return }
                if let previousAttach {
                    await previousAttach.value
                }
                guard self.expectedAttachGeneration == activeGen, !Task.isCancelled else { return }
                self.releaseAllNativeSurfaces()
                _ = await self.teardownLocalBackend(closeRustMediaIfOwned: false)
                guard self.expectedAttachGeneration == activeGen, !Task.isCancelled else { return }
                self.libraryMedia = liveMedia
                let info = liveMedia.info()
                let hint = MediaFileHint(info: info)
                do {
                    try await self.attachMediaSession(
                        liveMedia.media(),
                        hint: hint,
                        autoPlay: shouldAutoPlay,
                        expectedGeneration: activeGen
                    )
                } catch {
                    guard self.expectedAttachGeneration == activeGen, !Task.isCancelled else { return }
                    self.reportRuntimeError(error, mediaGeneration: activeGen)
                }
            }
        }
    }

    /// Synchronizes Swift's local restore guard (`pendingInitialSeekMs`) with Rust's snapshot state
    /// WITHOUT prematurely disarming on `SeekCompleted` or non-player snapshot updates (B05 / S3A P1-5).
    private func syncRestoreGuardFromSnapshot(_ snapshot: MediaStageSnapshot) {
        if let explicitGen = pendingExplicitSeekGeneration, explicitGen != snapshot.mediaGeneration {
            pendingExplicitSeekTargetMs = nil
            pendingExplicitSeekGeneration = nil
            preSeekBackendGeneration = nil
        }

        if snapshot.positionIsExplicit || snapshot.playbackState == .ended {
            // A seek, a validated reset or EOF disarms restore protection.
            clearPendingInitialSeek()
            return
        }

        guard let currentTarget = snapshot.currentTarget else {
            if snapshot.restorePendingPositionMs == nil && !isRestoringPersistedBinding {
                clearPendingInitialSeek()
            }
            return
        }

        if let targetFileId = pendingInitialSeekFileId, currentTarget.fileId != targetFileId {
            // User navigated to a different item -> disarm previous restore guard.
            clearPendingInitialSeek()
        }

        if let rustPending = snapshot.restorePendingPositionMs, rustPending > 0 {
            if pendingInitialSeekMs == nil || pendingInitialSeekFileId != currentTarget.fileId {
                pendingInitialSeekMs = rustPending
                pendingInitialSeekFileId = currentTarget.fileId
                dispatchedInitialSeekGeneration = nil
            }
        }
    }

    private static func reachedRestoredPosition(observedMs: UInt64, targetMs: UInt64) -> Bool {
        guard observedMs > 0 else { return false }
        if observedMs >= targetMs { return true }
        let toleranceMs: UInt64 = 500
        return targetMs > toleranceMs && observedMs >= (targetMs - toleranceMs)
    }

    private static func reachedExplicitSeekTarget(observedMs: UInt64, targetMs: UInt64) -> Bool {
        let toleranceMs: UInt64 = 1_500
        let diff = observedMs >= targetMs ? (observedMs - targetMs) : (targetMs - observedMs)
        return diff <= toleranceMs
    }

    private func clearPendingInitialSeek() {
        pendingInitialSeekMs = nil
        pendingInitialSeekFileId = nil
        dispatchedInitialSeekGeneration = nil
    }

    private func syncStageStateToWorkspace(_ snapshot: MediaStageSnapshot) {
        guard snapshot.closePhase == .idle, !isRestoringPersistedBinding,
              pendingInitialSeekMs == nil,
              snapshot.restorePendingPositionMs == nil,
              let target = snapshot.currentTarget,
              !host.isClosed,
              !host.isAuthorizationRevoked
        else {
            return
        }
        let currentKind = target.mediaKind
        let transitionedToAudio = (previousMediaKind != nil && !previousMediaKind!.supportsAudio && currentKind.supportsAudio)
        previousMediaKind = currentKind

        let currentTab = resolvedTabId
        let isPlaying = (snapshot.playbackState == .playing)
        let ended = snapshot.playbackState == .ended
        let syncKey = "\(currentTab)|\(snapshot.mediaGeneration)|\(target.fileId)|\(target.rowId)|\(currentKind.rawValue)|\(snapshot.positionMs)|\(isPlaying)|\(ended)|\(snapshot.positionIsExplicit)"
        guard syncKey != lastWorkspaceStageSyncKey || transitionedToAudio else { return }
        lastWorkspaceStageSyncKey = syncKey

        Task { @MainActor [weak self] in
            guard let self, !self.host.isClosed, !self.host.isAuthorizationRevoked,
                  self.currentSnapshot?.hasSameActiveTarget(as: snapshot) == true else { return }
            _ = await self.host.syncMediaStageToWorkspace(
                paneId: self.paneId,
                tabId: currentTab,
                activateAudio: transitionedToAudio
            )
        }
    }

    private func syncPlayerInspectorTarget(_ target: MediaOpenTarget?) {
        let key = target.map { "\($0.rowId)|\($0.workId ?? "")|\($0.bindingId ?? "")|\($0.fileId)" }
        guard key != lastSyncedInspectorTargetKey else { return }
        lastSyncedInspectorTargetKey = key
        Task { @MainActor [weak self] in
            guard let self, !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
            if let target {
                _ = try? self.host.ensureInspectorSession(paneId: self.paneId)
                let inspTarget = InspectorTarget(
                    rowId: target.rowId,
                    itemId: target.workId ?? target.fileId,
                    workId: target.workId,
                    artifactId: target.artifactId,
                    bindingId: target.bindingId,
                    fileId: target.fileId,
                    expectedHash: target.expectedHash,
                    expectedSize: target.expectedSize
                )
                _ = await self.host.dispatchInspector(paneId: self.paneId, .select(target: inspTarget))
            } else {
                _ = await self.host.dispatchInspector(paneId: self.paneId, .clear)
            }
        }
    }

    /// Single task-ID-deduplicated serialized work executor fed by both `facts()` and `snapshot.pendingWork` (3A-P0-3, P0-4, P0-5).
    private func enqueuePendingWork(_ pending: PendingMediaStageWork) {
        guard processedWorkTaskIds.insert(pending.taskId).inserted else { return }
        let prior = workChainTask
        let task = Task { @MainActor [weak self] in
            if let prior { await prior.value }
            guard let self, !Task.isCancelled else { return }
            defer { self.activeTasksById.removeValue(forKey: pending.taskId) }
            await self.executePendingWork(pending)
        }
        activeTasksById[pending.taskId] = task
        workChainTask = task
    }

    private func executePendingWork(_ pending: PendingMediaStageWork) async {
        // Also fence work queued by facts before revocation while an earlier task was running.
        guard !host.isAuthorizationRevoked || pending.isNativeDrainWork else { return }
        switch pending.work {
        case let .retireNativeMedia(_, generation):
            // 3A-P0-3: Release ALL native image/comic/video leases & subviews BEFORE Rust closes `prev_media`!
            attachTask?.cancel()
            if let priorAttach = attachTask {
                await priorAttach.value
            }
            if expectedAttachGeneration <= generation {
                expectedAttachGeneration = generation &+ 1
            }
            releaseAllNativeSurfaces()
            let (acknowledged, errMsg) = await teardownLocalBackend(closeRustMediaIfOwned: false)
            retiredNativeGenerations.append(generation)
            let retireErr: String?
            if !acknowledged {
                retireErr = errMsg ?? "native backend retirement unacknowledged"
            } else {
                retireErr = errMsg
            }
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                taskId: pending.taskId,
                reply: .nativeMediaRetired(generation: generation, error: retireErr)
            )

        case .stopAudio:
            await stopAudioTrackImmediately()
            acknowledgedClosePhases.append("stop_audio")
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                taskId: pending.taskId,
                reply: .audioStopped(error: nil)
            )

        case .releaseSurfaces:
            releaseAllNativeSurfaces()
            acknowledgedClosePhases.append("release_surfaces")
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                taskId: pending.taskId,
                reply: .surfacesReleased(error: nil)
            )

        case .awaitBackendClose:
            // 3A-P0-5: Report exact `acknowledged` status so Rust skips blocking CloseRustReader if MPV didn't ack!
            let (acknowledged, errMsg) = await teardownLocalBackend(closeRustMediaIfOwned: libraryMedia == nil)
            if let errMsg {
                accumulatedDrainErrors.append(errMsg)
            } else if !acknowledged {
                accumulatedDrainErrors.append("mpv backend close unacknowledged")
            }
            acknowledgedClosePhases.append("await_backend_close")
            let uiErr: UiError?
            if !acknowledged {
                uiErr = UiError(
                    code: .failedPrecondition,
                    message: errMsg ?? "mpv backend close unacknowledged"
                )
            } else {
                uiErr = errMsg.map { UiError(code: .internal, message: $0) }
            }
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                taskId: pending.taskId,
                reply: .backendClosed(acknowledged: acknowledged, error: uiErr)
            )

        case let .setPlayback(_, _, playing):
            // 3A-P1-4: Rust `TroveUiMediaStage` already executes playback on `TroveLibraryMedia`.
            // Only forward directly to local `mediaSession` in standalone local-file mode (`libraryMedia == nil`).
            if libraryMedia == nil {
                if playing {
                    _ = try? mediaSession?.command(command: .play)
                } else {
                    _ = try? mediaSession?.command(command: .pause)
                }
            }

        case let .seekMedia(_, _, targetMs):
            if libraryMedia == nil {
                _ = try? mediaSession?.command(command: .seek(positionUs: targetMs * 1_000))
            }

        case let .applyAudio(_, volume, userMuted):
            await applyAudioState(volume: volume, effectiveMuted: userMuted ? true : effectiveMuted)

        case .openMedia, .drainReads, .closeRustReader:
            break
        }
    }

    private func syncPaneWorkspaceFlags(_ ws: WorkspaceSnapshot) {
        // 3A-P1-7: Locate owning tab dynamically across reparenting!
        guard let owningTab = ws.tabs.values.first(where: { $0.root.findPane(paneId) != nil }) else {
            return
        }
        if tabId != owningTab.tabId {
            tabId = owningTab.tabId
            host.bindMediaStageToWorkspace(
                paneId: paneId,
                tabId: owningTab.tabId,
                activateAudioOnTransition: true
            )
        }
        isMaximized = (owningTab.maximizedPaneId == paneId)
        maximizeButton.setImage(
            UIImage(systemName: isMaximized ? "arrow.down.right.and.arrow.up.left" : "arrow.up.left.and.arrow.down.right"),
            for: .normal
        )
        if let pane = owningTab.root.findPane(paneId), let mediaState = pane.mediaState {
            isPinned = mediaState.playerPinned
            pinButton.setImage(UIImage(systemName: isPinned ? "pin.fill" : "pin"), for: .normal)
            pinButton.tintColor = isPinned ? .systemYellow : .white

            // B05 + S3A P1-5: Restore persisted media binding PAUSED at its exact saved position (e.g. 01:23)
            // using Rust `MediaStageIntent.restoreTarget` (NEVER `.openTarget` + explicit user `.seek`)!
            // Keep `pendingInitialSeekMs` armed across delayed open, open failure, and `SeekCompleted`
            // until the real player observes the restored position and calls `restorePositionSettled`!
            if !hasRestoredPersistedBinding,
               currentSnapshot?.currentTarget == nil,
               let binding = mediaState.binding,
               !host.hasPendingMediaOpen(for: binding),
               !host.hasOpenedSequence(for: paneId)
            {
                hasRestoredPersistedBinding = true
                isRestoringPersistedBinding = true
                previousMediaKind = binding.mediaKind
                let savedPos = mediaState.positionMs
                if savedPos > 0 {
                    pendingInitialSeekMs = savedPos
                    pendingInitialSeekFileId = binding.fileId
                    dispatchedInitialSeekGeneration = nil
                }
                let currentTab = owningTab.tabId
                Task { @MainActor [weak self] in
                    guard let self, !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
                    let target = MediaOpenTarget(
                        sessionId: "workspace-\(currentTab)",
                        queryGeneration: 1,
                        rowId: binding.rowId,
                        title: binding.title,
                        workId: binding.workId,
                        artifactId: binding.artifactId,
                        bindingId: binding.bindingId,
                        fileId: binding.fileId,
                        expectedHash: binding.expectedHash,
                        expectedSize: binding.expectedSize,
                        aliasOccurrence: binding.aliasOccurrence,
                        mediaKind: binding.mediaKind
                    )
                    _ = await self.host.dispatchMediaStage(
                        paneId: self.paneId,
                        .restoreTarget(target: target, positionMs: savedPos)
                    )
                    self.isRestoringPersistedBinding = false
                    if let snap = self.currentSnapshot {
                        self.syncRestoreGuardFromSnapshot(snap)
                        if self.pendingInitialSeekMs == nil && snap.restorePendingPositionMs == nil {
                            self.syncStageStateToWorkspace(snap)
                        }
                    }
                }
            }
        }
    }

    private func handleMediaSessionState(_ state: MediaState, mediaGeneration gen: UInt64) async {
        guard gen == expectedAttachGeneration,
              currentSnapshot?.mediaGeneration == gen,
              !isRestoringPersistedBinding,
              let observedUs = state.observedPositionUs
        else { return }
        let posMs = observedUs / 1_000
        if let explicitTarget = pendingExplicitSeekTargetMs,
           pendingExplicitSeekGeneration == nil || pendingExplicitSeekGeneration == gen
        {
            // A position near the requested time can still belong to the previous seek.
            if let previous = preSeekBackendGeneration, state.generation <= previous { return }
            guard Self.reachedExplicitSeekTarget(observedMs: posMs, targetMs: explicitTarget) else {
                // P1-5: Discard stale pre-seek playback observation (e.g. 83_000 ms after explicit Seek(0))!
                return
            }
            pendingExplicitSeekTargetMs = nil
            pendingExplicitSeekGeneration = nil
            preSeekBackendGeneration = nil
        }
        let activeRestoreTargetMs = pendingInitialSeekMs ?? currentSnapshot?.restorePendingPositionMs
        if let seekMs = activeRestoreTargetMs, seekMs > 0, currentSnapshot?.positionIsExplicit != true {
            guard Self.reachedRestoredPosition(observedMs: posMs, targetMs: seekMs) else {
                // Transient 0 or pre-seek player observation before restore seek settles: ignore!
                return
            }
        }
        let durMs = state.capabilities?.durationUs.map { $0 / 1_000 }
        if state.phase == .ended {
            guard mediaSession?.snapshot().generation == state.generation,
                  currentSnapshot?.playbackState != .ended
            else { return }
            _ = await host.dispatchMediaStage(
                paneId: paneId,
                .observeEnded(
                    mediaGeneration: gen, backendGeneration: state.generation,
                    positionMs: posMs, durationMs: durMs
                )
            )
            return
        }
        guard currentSnapshot?.playbackState != .ended else { return }
        positionLabel.text = Self.formatTime(seconds: Double(posMs) / 1000.0)
        if let durMs {
            seekSlider.display(positionMs: posMs, durationMs: durMs)
        }
        // Consume the stream in order so an earlier tick cannot overtake EOF.
        await processPlaybackObservation(
            mediaGeneration: gen,
            expectedFileId: currentSnapshot?.currentTarget?.fileId,
            positionMs: posMs,
            durationMs: durMs,
            isPlaying: state.phase == .playing,
            capturedExplicitSeekEpoch: explicitSeekEpoch
        )
    }

    /// Re-verifies `mediaGeneration`, `currentTarget`, and `explicitSeekEpoch` both BEFORE and AFTER
    /// every `await` so late playback observations from a prior item or prior seek epoch can NEVER
    /// overwrite a newer media binding or an explicit user seek (P1-5 / P1-7), and disarms restored
    /// pause protection ONLY after the real player reaches the restored position (B05 / S3A P1-5).
    func processPlaybackObservation(
        mediaGeneration: UInt64,
        expectedFileId: String?,
        positionMs: UInt64,
        durationMs: UInt64?,
        isPlaying: Bool,
        capturedExplicitSeekEpoch: UInt64? = nil
    ) async {
        guard !host.isClosed, !host.isAuthorizationRevoked else { return }
        guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
        guard !isRestoringPersistedBinding else { return }
        let entrySeekEpoch = capturedExplicitSeekEpoch ?? explicitSeekEpoch
        guard explicitSeekEpoch == entrySeekEpoch else { return }
        guard let beforeSnap = currentSnapshot,
              beforeSnap.mediaGeneration == mediaGeneration, beforeSnap.closePhase == .idle, beforeSnap.playbackState != .ended,
              let beforeTarget = beforeSnap.currentTarget
        else { return }
        if let expectedFileId, beforeTarget.fileId != expectedFileId {
            return
        }

        // P1-5: Discard stale pre-seek observations arriving after an explicit user seek (e.g. Seek(0))!
        if let explicitTarget = pendingExplicitSeekTargetMs,
           pendingExplicitSeekGeneration == nil || pendingExplicitSeekGeneration == mediaGeneration
        {
            guard Self.reachedExplicitSeekTarget(observedMs: positionMs, targetMs: explicitTarget) else {
                return
            }
            pendingExplicitSeekTargetMs = nil
            pendingExplicitSeekGeneration = nil
            preSeekBackendGeneration = nil
        }

        // B05 + S3A P1-5: While restore protection is armed, ignore transient 0 / pre-seek observations.
        // ONLY once real playback reaches the restored timestamp (within tolerance) call `restorePositionSettled`
        // and clear `pendingInitialSeekMs`!
        let activeRestoreTargetMs = pendingInitialSeekMs ?? beforeSnap.restorePendingPositionMs
        if let seekMs = activeRestoreTargetMs, seekMs > 0, !beforeSnap.positionIsExplicit {
            guard Self.reachedRestoredPosition(observedMs: positionMs, targetMs: seekMs) else {
                return
            }
            let settledSnap = await host.notifyMediaStageRestorePositionSettled(
                paneId: paneId,
                mediaGeneration: mediaGeneration,
                positionMs: positionMs
            )

            // Re-verify epoch, generation & active target AFTER the first suspension!
            guard !host.isClosed, !host.isAuthorizationRevoked else { return }
            guard explicitSeekEpoch == entrySeekEpoch else { return }
            guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
            guard let afterSnap = settledSnap ?? currentSnapshot,
                  afterSnap.hasSameActiveTarget(as: beforeSnap), afterSnap.playbackState != .ended,
                  let afterTarget = afterSnap.currentTarget
            else { return }

            clearPendingInitialSeek()
            // If an explicit user seek (e.g. to `0`) took over while awaiting, NEVER overwrite it!
            guard !afterSnap.positionIsExplicit else { return }

            if durationMs != nil {
                _ = await host.dispatchMediaStage(
                    paneId: paneId,
                    .observePosition(mediaGeneration: mediaGeneration, positionMs: positionMs, durationMs: durationMs)
                )
                // P1-5: Strictly re-verify epoch, explicit seek flag, generation & target AFTER second suspension!
                guard !host.isClosed, !host.isAuthorizationRevoked else { return }
                guard explicitSeekEpoch == entrySeekEpoch else { return }
                guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
                guard let latestSnap = currentSnapshot,
                      !latestSnap.positionIsExplicit,
                      latestSnap.hasSameActiveTarget(as: beforeSnap), latestSnap.playbackState != .ended
                else { return }
            }
            _ = await host.dispatchWorkspace(.updateMediaStageState(
                tabId: resolvedTabId,
                paneId: paneId,
                binding: afterTarget.asPaneBinding,
                mediaKind: afterTarget.mediaKind,
                positionMs: positionMs,
                isPlaying: isPlaying,
                activateAudio: false,
                positionIsExplicit: false,
                restorePending: false
            ))
            return
        }

        _ = await host.dispatchMediaStage(
            paneId: paneId,
            .observePosition(mediaGeneration: mediaGeneration, positionMs: positionMs, durationMs: durationMs)
        )

        // P1-5 / P1-7: Strictly re-verify seek epoch, generation & active target AFTER the suspension!
        guard !host.isClosed, !host.isAuthorizationRevoked else { return }
        guard explicitSeekEpoch == entrySeekEpoch else { return }
        guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
        guard let afterSnap = currentSnapshot,
              afterSnap.hasSameActiveTarget(as: beforeSnap), afterSnap.playbackState != .ended,
              let afterTarget = afterSnap.currentTarget
        else { return }

        _ = await host.dispatchWorkspace(.updateMediaStageState(
            tabId: resolvedTabId,
            paneId: paneId,
            binding: afterTarget.asPaneBinding,
            mediaKind: afterTarget.mediaKind,
            positionMs: positionMs,
            isPlaying: isPlaying,
            activateAudio: false,
            positionIsExplicit: afterSnap.positionIsExplicit,
            restorePending: afterSnap.restorePendingPositionMs != nil
        ))
    }

    /// Explicit user seek (including to `0 ms`), disarming any pending restore guard, advancing
    /// `explicitSeekEpoch` + `pendingExplicitSeekTargetMs` so stale pre-seek observations (e.g. `83_000 ms`
    /// arriving after `Seek(0)`) are discarded, and persisting `position_is_explicit = true` (B05 / P1-5).
    @discardableResult
    func performExplicitUserSeek(targetMs: UInt64) async -> MediaStageSnapshot? {
        guard let origin = currentSnapshot, origin.closePhase == .idle,
              let target = origin.currentTarget, !host.isClosed, !host.isAuthorizationRevoked else { return nil }
        explicitSeekEpoch &+= 1
        let myEpoch = explicitSeekEpoch
        preSeekBackendGeneration = mediaSession?.snapshot().generation
        pendingExplicitSeekTargetMs = targetMs
        pendingExplicitSeekGeneration = origin.mediaGeneration
        clearPendingInitialSeek()
        seekSlider.value = Float(targetMs)
        positionLabel.text = Self.formatTime(seconds: Double(targetMs) / 1000.0)
        let updated = await host.dispatchMediaStage(paneId: paneId, .seek(targetMs: targetMs))
        // dispatchMediaStage may return the latest snapshot after navigation, not
        // the one that acknowledged this gesture. Never retag the pending seek.
        guard explicitSeekEpoch == myEpoch, !host.isClosed, !host.isAuthorizationRevoked,
              let snap = updated, snap.hasSameActiveTarget(as: origin), currentSnapshot == snap,
              snap.positionIsExplicit, snap.positionMs == targetMs, snap.playbackState != .ended
        else { return nil }
        _ = await host.dispatchWorkspace(.updateMediaStageState(
            tabId: resolvedTabId,
            paneId: paneId,
            binding: target.asPaneBinding,
            mediaKind: target.mediaKind,
            positionMs: snap.positionMs,
            isPlaying: snap.playbackState == .playing,
            activateAudio: false,
            positionIsExplicit: true,
            restorePending: false
        ))
        return snap
    }

    private func reportRuntimeError(_ error: Error, mediaGeneration: UInt64? = nil) {
        let gen = mediaGeneration ?? currentSnapshot?.mediaGeneration ?? 1
        let message: String
        if let failure = error as? MediaError {
            switch failure {
            case .Stale, .Closed, .Cancelled: return
            case .SourceChanged: message = "This file has changed. Open it again to load the current version."
            case .InvalidInput: message = "The player couldn’t load this media position. Try opening the file again."
            case .Unsupported: message = "This media format isn’t supported."
            default: message = "The player couldn’t read this file. Try again."
            }
        } else {
            message = error.localizedDescription
        }
        let stageErr = MediaStageError(
            kind: .unavailable,
            message: message,
            errorId: nil,
            canRetryInPlace: true
        )
        Task { @MainActor [weak self] in
            guard let self else { return }
            _ = await self.host.dispatchMediaStage(
                paneId: self.paneId,
                .observeError(mediaGeneration: gen, error: stageErr)
            )
        }
    }

    private func updateAudioControlsAppearance() {
        let icon = effectiveMuted || appliedVolume <= 0.001 ? "speaker.slash.fill" : "speaker.wave.2.fill"
        muteButton.setImage(UIImage(systemName: icon), for: .normal)
        muteButton.tintColor = effectiveMuted ? .systemOrange : .white
    }

    // MARK: - Surface & Backend Cleanup

    private func releaseAllNativeSurfaces() {
        videoSurfaceView.setVideoLayer(nil)
        imageStageView?.removeFromSuperview()
        imageStageView = nil
        comicReaderView?.removeFromSuperview()
        comicReaderView = nil
    }

    /// Tears down native renderers & video backend.
    /// - Parameter closeRustMediaIfOwned: `true` for local files owned directly by Swift (`libraryMedia == nil`);
    ///   `false` during `RetireNativeMedia` or Rust-owned `TroveLibraryMedia` where Rust closes `prev_media`/`CloseRustReader`.
    /// - Returns: `(acknowledged, errorMessage)`. If `acknowledged == false`, unacknowledged resources are retained
    ///   and Rust reader close is NEVER invoked (3A-P0-5).
    @discardableResult
    private func teardownLocalBackend(closeRustMediaIfOwned: Bool) async -> (acknowledged: Bool, error: String?) {
        var firstError: String?

        // 1. Follow the exact Rust + libmpv close drain contract:
        //    send .close -> apply directly to MPVVideoBackend -> await backend.waitUntilClosed()
        //    BEFORE closing the session so Rust receives BackendEvent.closed without deadlocking.
        if let session = mediaSession, let backend = videoBackend, let bridge = videoBridge {
            if let closeReq = try? session.command(command: .close),
               let mapped = try? bridge.request(closeReq)
            {
                backend.apply(mapped)
            }
        }

        var backendAcknowledged = !simulateUnacknowledgedBackendCloseForTesting
        if let backend = videoBackend {
            let result = await backend.waitUntilClosed()
            if !result.acknowledged {
                backendAcknowledged = false
                if firstError == nil {
                    firstError = "Video backend did not acknowledge close (drained=\(result.result.drained), firstError=\(String(describing: result.result.firstError)))"
                }
            }
        }
        if !backendAcknowledged && firstError == nil {
            firstError = "mpv backend close unacknowledged"
        }

        if let reqStream = backendRequestStream {
            try? await reqStream.close()
        }
        backendRequestTask?.cancel()
        if let task = backendRequestTask { _ = await task.value }
        backendRequestTask = nil
        backendRequestStream = nil

        if let stStream = mediaStateStream {
            try? await stStream.close()
        }
        mediaStateTask?.cancel()
        if let task = mediaStateTask { _ = await task.value }
        mediaStateTask = nil
        mediaStateStream = nil

        if let img = imagePresentation {
            do { try await img.close() }
            catch { if firstError == nil { firstError = error.localizedDescription } }
            imagePresentation = nil
        }
        if let comic = comicPresentation {
            do { try await comic.close() }
            catch { if firstError == nil { firstError = error.localizedDescription } }
            comicPresentation = nil
        }

        videoSurfaceView.setVideoLayer(nil)

        if !backendAcknowledged {
            // 3A-P0-5: RETAIN unacknowledged backend + session handles instead of discarding or blocking on session.close()!
            if let backend = videoBackend { unacknowledgedRetainedResources.append(backend) }
            if let bridge = videoBridge { unacknowledgedRetainedResources.append(bridge) }
            if let session = mediaSession { unacknowledgedRetainedResources.append(session) }
            if let libMedia = libraryMedia { unacknowledgedRetainedResources.append(libMedia) }
            videoBackend = nil
            videoBridge = nil
            mediaSession = nil
            libraryMedia = nil
            return (acknowledged: false, error: firstError)
        }

        videoBackend = nil
        videoBridge = nil

        if closeRustMediaIfOwned {
            if let session = mediaSession {
                do { _ = try await session.close() }
                catch { if firstError == nil { firstError = error.localizedDescription } }
            }
            if let libMedia = libraryMedia {
                do { _ = try await libMedia.close() }
                catch { if firstError == nil { firstError = error.localizedDescription } }
            }
        }
        mediaSession = nil
        libraryMedia = nil

        return (acknowledged: true, error: firstError)
    }

    // MARK: - Button Actions

    @objc private func handleStageTapped() {
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.focusPane(tabId: currentTab, paneId: paneId))
            _ = await host.dispatchWorkspace(.activateAudioPane(tabId: currentTab, paneId: paneId))
        }
    }

    @objc private func handlePinTapped() {
        let next = !isPinned
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setPlayerPinned(tabId: currentTab, paneId: paneId, pinned: next))
        }
    }

    @objc private func handleMaximizeTapped() {
        let currentTab = resolvedTabId
        Task { @MainActor in
            if isMaximized {
                _ = await host.dispatchWorkspace(.restoreMaximizedPane(tabId: currentTab))
            } else {
                _ = await host.dispatchWorkspace(.maximizePane(tabId: currentTab, paneId: paneId))
            }
        }
    }

    @objc private func handlePlayPause() { performTogglePlayPause() }
    @objc private func handlePrevWork() { performNavigatePrevWork() }
    @objc private func handleNextWork() { performNavigateNextWork() }
    @objc private func handlePrevItem() { performNavigatePrevItem() }
    @objc private func handleNextItem() { performNavigateNextItem() }

    @objc private func handleMuteTapped() {
        let nextMuted = !effectiveMuted
        let currentTab = resolvedTabId
        Task { @MainActor in
            // Workspace unmute transfers audio ownership. Its callback must see the new manual setting.
            guard let stage = await host.dispatchMediaStage(paneId: paneId, .setUserMuted(muted: nextMuted)),
                  stage.userMuted == nextMuted, !host.isClosed, !host.isAuthorizationRevoked,
                  currentTab == resolvedTabId else { return }
            _ = await host.dispatchWorkspace(.setMediaUserMuted(tabId: currentTab, paneId: paneId, muted: nextMuted))
        }
    }

    @objc private func handleVolumeChanged() {
        let vol = volumeSlider.value
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setMediaVolume(tabId: currentTab, paneId: paneId, volume: vol))
            _ = await host.dispatchMediaStage(paneId: paneId, .setVolume(volume: vol))
        }
    }

    @objc private func handleRetryTapped() {
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .retryCurrent)
        }
    }

    private static func formatTime(seconds: Double) -> String {
        guard seconds.isFinite && seconds >= 0 else { return "0:00" }
        let total = Int(seconds)
        let m = total / 60
        let s = total % 60
        return String(format: "%d:%02d", m, s)
    }
}
