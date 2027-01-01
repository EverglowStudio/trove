import QuartzCore
import TroveFfiApple
import UIKit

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


/// Resize-safe `CAGradientLayer`-backed scrim view for unobtrusive dark Media Stage HUD bars.
@MainActor
private final class GradientScrimView: UIView {
    let gradientLayer = CAGradientLayer()

    init(topAlpha: CGFloat, bottomAlpha: CGFloat) {
        super.init(frame: .zero)
        backgroundColor = .clear
        let midAlpha = max(topAlpha, bottomAlpha) * 0.42
        gradientLayer.colors = [
            UIColor.black.withAlphaComponent(topAlpha).cgColor,
            UIColor.black.withAlphaComponent(midAlpha).cgColor,
            UIColor.black.withAlphaComponent(bottomAlpha).cgColor,
        ]
        gradientLayer.locations = topAlpha > bottomAlpha ? [0.0, 0.55, 1.0] : [0.0, 0.45, 1.0]
        gradientLayer.startPoint = CGPoint(x: 0.5, y: 0.0)
        gradientLayer.endPoint = CGPoint(x: 0.5, y: 1.0)
        layer.insertSublayer(gradientLayer, at: 0)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError("init(coder:) has not been implemented") }

    override func layoutSubviews() {
        super.layoutSubviews()
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        gradientLayer.frame = bounds
        CATransaction.commit()
    }
}

/// Rust owns playback, progress and audio focus across panes. The native surface
/// stays mounted when the workspace reparents a pane.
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
    private(set) var videoBackend: NativeVideoBackend?
    private(set) var mediaSession: TroveMediaSession?
    private(set) var libraryMedia: TroveLibraryMedia?
    private(set) var imagePresentation: ImagePresentation?
    private(set) var comicPresentation: ComicPresentation?

    /// Keep the reader alive until the native backend has acknowledged close.
    private(set) var unacknowledgedRetainedResources: [AnyObject] = []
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
    private(set) var currentControlsSpec: MediaStageControlsSpec?
    private(set) var isHudVisible: Bool = true
    var stillZoomFactor: Double { imageStageView?.presentation.pipeline.snapshot().viewport?.zoom ?? 1 }
    private(set) var comicReadingDirection: ComicDirection = .leftToRight
    private(set) var comicSpreadEnabled: Bool = false
    private(set) var displayedRating100: Int64?
    /// Optional delay override (ms) for fast deterministic auto-hide HUD contract tests.
    var hudAutoHideOverrideDelayMsForTesting: UInt64?

    private var stageToken: UUID?
    private var workToken: UUID?
    private var cancelToken: UUID?
    private var workspaceToken: UUID?
    private var actionCenterToken: UUID?
    private var targetStatusToken: UUID?
    private var hudAutoHideTask: Task<Void, Never>?

    private var navigationInstanceId: String?
    private var pendingNavigation: ArraySlice<(openId: String, intent: MediaStageIntent)> = []
    private(set) var navigationTask: Task<Void, Never>?

    private var mediaStateStream: UniFfiStream<MediaState>?
    private var mediaStateTask: Task<Void, Never>?

    // Single task-ID-deduplicated serialized work executor (3A-P0-4).
    private var activeTasksById: [HostTask: Task<Void, Never>] = [:]
    private var workChainTask: Task<Void, Never>?

    // Generation-safe serialized native attachment (3A-P1-6).
    private var attachTask: Task<Void, Never>?
    private var expectedAttachGeneration: UInt64 = 0
    private var mountedMediaGeneration: UInt64 = 0

    private var retiring = false
    private var accumulatedDrainErrors: [String] = []
    private var backendCleanup: Task<(acknowledged: Bool, error: String?), Never>?

    // Persisted media restore, media-kind workspace sync, + player-focused inspector sync (Sink 8: owned by Rust MediaStageSession).
    private var hasRestoredPersistedBinding = false
    private var isRestoringPersistedBinding = false
    /// Authoritative pending initial restore position read directly from Rust `MediaStageSnapshot.restorePendingPositionMs` (Sink 8).
    var pendingInitialSeekMs: UInt64? { currentSnapshot?.restorePendingPositionMs }
    /// Monotonic seek epoch combining Rust's `MediaStageSnapshot.explicitSeekEpoch` with local gesture sequencing (Sink 8).
    private var localSeekGestureEpoch: UInt64 = 0
    var explicitSeekEpoch: UInt64 { max(localSeekGestureEpoch, currentSnapshot?.explicitSeekEpoch ?? 0) }
    private var reportedFirstFrameGeneration: UInt64 = 0
    private var preSeekBackendGeneration: UInt64?
    private var lastSyncedInspectorTargetKey: String?
    private var previousMediaKind: MediaItemKind?
    private var lastWorkspaceStageSyncKey: String?

    // Native sub-stages
    private let stageCanvas = UIView()
    private let stageDoubleTap = UITapGestureRecognizer()
    private var imageStageView: ImageStageView? {
        didSet { if oldValue !== imageStageView { resetStageDoubleTap() } }
    }
    private(set) var comicReaderView: ComicReaderView?

    // Floating chrome (media starts flush at pane top edge!)
    private let topOverlayBar = GradientScrimView(topAlpha: 0.65, bottomAlpha: 0.0)
    private let titleLabel = UILabel()
    private let topRatingContainer = UIStackView()
    private var topStarButtons: [UIButton] = []
    private let topClearRatingButton = UIButton(type: .system)
    private let pinButton = UIButton(type: .system)
    private let maximizeButton = UIButton(type: .system)

    private let bottomOverlayBar = GradientScrimView(topAlpha: 0.0, bottomAlpha: 0.65)
    private let transportBackdrop = UIVisualEffectView(effect: UIBlurEffect(style: .systemUltraThinMaterialDark))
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

    // Dedicated still-image zoom controls (shown when `controlsSpec.showStillZoomControls == true`)
    private let stillZoomControlsContainer = UIStackView()
    private let zoomFitButton = UIButton(type: .system)
    private let zoomActualButton = UIButton(type: .system)
    private let zoomOutButton = UIButton(type: .system)
    private let zoomPercentLabel = UILabel()
    private let zoomInButton = UIButton(type: .system)
    private let zoomResetButton = UIButton(type: .system)

    // Dedicated comic page controls (shown when `controlsSpec.showComicPageControls == true`)
    private let comicControlsContainer = UIStackView()
    private let comicPrevPageButton = UIButton(type: .system)
    private let comicPageIndicatorLabel = UILabel()
    private let comicNextPageButton = UIButton(type: .system)
    private let comicDirectionButton = UIButton(type: .system)
    private let comicSpreadButton = UIButton(type: .system)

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
        hudAutoHideTask?.cancel()
        attachTask?.cancel()
        mediaStateTask?.cancel()
        activeTasksById.values.forEach { $0.cancel() }
        let host = self.host
        let paneId = self.paneId
        let sTok = stageToken
        let wTok = workToken
        let cTok = cancelToken
        let wsTok = workspaceToken
        let aTok = actionCenterToken
        let tsTok = targetStatusToken
        Task { @MainActor in
            host.unregisterMediaParticipant(paneId: paneId)
            if let sTok { host.removeMediaStageObserver(paneId: paneId, token: sTok) }
            if let wTok { host.removeMediaWorkObserver(paneId: paneId, token: wTok) }
            if let cTok { host.removeMediaTaskCancelledObserver(paneId: paneId, token: cTok) }
            if let wsTok { host.removeWorkspaceObserver(wsTok) }
            if let aTok { host.removeActionCenterObserver(aTok) }
            if let tsTok { host.removeTargetStatusObserver(tsTok) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        // The canvas and overlays stay black even when the surrounding workspace is light.
        overrideUserInterfaceStyle = .dark
        view.backgroundColor = .black
        view.accessibilityIdentifier = "trove.media-stage.\(paneId)"

        buildHierarchy()

        // Tap anywhere on the stage to focus this media pane, wake HUD, and claim audio ownership via Rust.
        let focusTap = UITapGestureRecognizer(target: self, action: #selector(handleStageTapped))
        focusTap.cancelsTouchesInView = false
        stageCanvas.addGestureRecognizer(focusTap)

        stageDoubleTap.addTarget(self, action: #selector(handleStageDoubleTapped))
        stageDoubleTap.numberOfTapsRequired = 2
        stageDoubleTap.cancelsTouchesInView = false
        stageCanvas.addGestureRecognizer(stageDoubleTap)

        // Pointer hover wakes the auto-hiding HUD immediately and resets the idle timer.
        let hover = UIHoverGestureRecognizer(target: self, action: #selector(handleStageHover(_:)))
        view.addGestureRecognizer(hover)

        host.registerMediaParticipant(self)
        _ = try? host.ensureMediaStageSession(paneId: paneId)

        stageToken = host.observeMediaStage(paneId: paneId) { [weak self] snapshot in
            self?.applyStageSnapshot(snapshot)
        }
        workToken = host.observeMediaWork(paneId: paneId) { [weak self] pending in
            self?.enqueuePendingWork(pending)
        }
        cancelToken = host.observeMediaTaskCancelled(paneId: paneId) { [weak self] taskId in
            guard let self else { return }
            for (key, task) in activeTasksById where key.taskId == taskId { task.cancel() }
        }
        workspaceToken = host.observeWorkspace { [weak self] ws in
            self?.syncPaneWorkspaceFlags(ws)
        }
        actionCenterToken = host.observeActionCenter { [weak self] _ in
            self?.refreshTopRatingStars()
        }
        targetStatusToken = host.observeTargetStatus { [weak self] _ in
            self?.refreshTopRatingStars()
        }
    }

    // MARK: - Local File Attach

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
            // Commit pending main-thread UIKit/Catalyst layer layout before the native
            // Metal presenter opens a CoreAnimation transaction on a worker thread.
            view.window?.layoutIfNeeded()
            CATransaction.flush()
            let backend = try await NativeVideoBackend.open(session: opened, surface: videoSurfaceView) { [weak self] error in
                guard let self, self.expectedAttachGeneration == gen else { return }
                self.reportRuntimeError(error, mediaGeneration: gen)
            }
            guard expectedAttachGeneration == gen, !Task.isCancelled, !host.isAuthorizationRevoked else {
                try await backend.close().requireSuccess()
                return
            }
            videoBackend = backend
            backendOpenCount += 1
            guard await backend.setAudio(muted: effectiveMuted, volume: Double(appliedVolume)),
                  expectedAttachGeneration == gen, !Task.isCancelled, !host.isAuthorizationRevoked,
                  videoBackend === backend else { return }
            videoSurfaceView.isHidden = false
            backend.mount()

            let stateUpdates = opened.states()
            mediaStateStream = stateUpdates
            mediaStateTask = Task { @MainActor [weak self] in
                do {
                    var reportedCapabilities = false
                    for try await state in stateUpdates {
                        guard let self, !Task.isCancelled, self.expectedAttachGeneration == gen else { break }
                        if let failure = state.error ?? state.closeResult?.firstError {
                            self.reportRuntimeError(failure, mediaGeneration: gen)
                            break
                        }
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

            // Rust issues the restore seek once native capabilities arrive (Sink 8). Keep initial load paused if restore pending.
            if autoPlay, currentSnapshot?.restorePendingPositionMs == nil, !Task.isCancelled, !host.isAuthorizationRevoked {
                _ = try? opened.command(command: .play)
            } else {
                _ = try? opened.command(command: .pause)
            }

        case .image:
            videoSurfaceView.isHidden = true
            let adjacentSource = libraryMedia == nil ? nil : host.adjacentImageSource(for: paneId, expectedMediaGeneration: gen)
            let presentation = try ImagePresentation(media: opened, adjacentSource: adjacentSource) { [weak self] error in
                guard let self, self.expectedAttachGeneration == gen else { return }
                self.reportRuntimeError(error, mediaGeneration: gen)
            }
            guard expectedAttachGeneration == gen, !Task.isCancelled else {
                try? await presentation.close()
                return
            }
            imagePresentation = presentation
            let stage = ImageStageView(presentation: presentation) { [weak self, weak presentation] label in
                guard let self, let presentation, self.imageStageView?.presentation === presentation else { return }
                self.zoomPercentLabel.text = label
            }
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
        // Finish muting the previous pane before another pane becomes audible.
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

    func openMediaSequenceFromWorkspace(
        _ sequence: MediaSequence,
        groupIndex: Int,
        memberIndex: Int,
        tabId: String
    ) async {
        guard !retiring, !host.isClosed, !host.isAuthorizationRevoked else { return }
        pendingNavigation.removeAll()
        self.tabId = tabId
        hasRestoredPersistedBinding = true
        _ = await host.dispatchMediaStage(
            paneId: paneId,
            .openSequence(sequence: sequence, groupIndex: groupIndex, memberIndex: memberIndex)
        )
    }

    func installInFlightAttachTaskForTesting(_ task: Task<Void, Never>) {
        attachTask = task
    }

    /// Invalidate every surface synchronously before the host awaits audio shutdown.
    func detachProtectedMediaForAuthRevocation() {
        retiring = true
        pendingNavigation.removeAll()
        attachTask?.cancel()
        expectedAttachGeneration &+= 1
        currentSnapshot = nil
        pauseMediaFromWorkspace()
        releaseAllNativeSurfaces()
        titleLabel.text = "Authorization Revoked"
        errorOverlay.isHidden = false
        errorMessageLabel.text = "Authorization revoked"
        retryButton.isHidden = true
    }

    /// Rust starts its close deadline independently of the native work queue.
    /// Keep processing stage directives while the driver owns that deadline.
    func beginMediaClose() {
        retiring = true
        pendingNavigation.removeAll()
        attachTask?.cancel()
        expectedAttachGeneration &+= 1
        for item in host.pendingMediaStageWork(paneId: paneId) {
            enqueuePendingWork(item)
        }
    }

    /// A lost receipt or a stopped stream must not make shutdown join a
    /// suspended command chain. The cleanup task retains the native resources
    /// until the backend actually answers, even after this pane is removed.
    func finishMediaClose() -> [String] {
        releaseAllNativeSurfaces()
        if videoBackend != nil || imagePresentation != nil || comicPresentation != nil ||
            mediaSession != nil || libraryMedia != nil || backendCleanup != nil {
            accumulatedDrainErrors.append("Native media cleanup still pending after driver close")
            _ = startBackendCleanup(closeRustMediaIfOwned: libraryMedia == nil)
        }
        return accumulatedDrainErrors
    }

    func receiveMediaDrainProgress(pendingWork: [PendingMediaStageWork]) {
        for pending in pendingWork {
            enqueuePendingWork(pending)
        }
    }

    // MARK: - Keyboard Action Hooks (Dispatched by WorkspaceRootViewController)

    func performTogglePlayPause() {
        registerHudInteraction()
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

    func performToggleMute() {
        registerHudInteraction()
        handleMuteTapped()
    }

    func performToggleMaximize() {
        registerHudInteraction()
        handleMaximizeTapped()
    }

    func performNavigatePrevWork() { enqueueNavigation(MediaStageIntent.navigatePrevWork) }
    func performNavigateNextWork() { enqueueNavigation(MediaStageIntent.navigateNextWork) }
    func performNavigatePrevItem() { enqueueNavigation(MediaStageIntent.navigatePrevItem) }
    func performNavigateNextItem() { enqueueNavigation(MediaStageIntent.navigateNextItem) }

    // Order relative inputs before crossing the async coordinator boundary. Rust alone
    // advances the cursor, including at sequence boundaries and across work changes.
    private func enqueueNavigation(_ makeIntent: (String) -> MediaStageIntent) {
        guard !retiring, !host.isClosingWorkspace, !host.isClosed, !host.isAuthorizationRevoked,
              let origin = currentSnapshot, origin.closePhase == .idle, origin.currentTarget != nil,
              let instanceId = navigationInstanceId else { return }
        registerHudInteraction()
        pendingNavigation.append((origin.openId, makeIntent(origin.openId)))
        guard navigationTask == nil else { return }
        navigationTask = Task { @MainActor [weak self, host, paneId] in
            defer {
                self?.pendingNavigation.removeAll()
                self?.navigationTask = nil
            }
            while let next = self?.pendingNavigation.popFirst() {
                guard self?.retiring == false, !host.isClosingWorkspace, !host.isClosed, !host.isAuthorizationRevoked,
                      host.hasMediaStageDriver(paneId: paneId),
                      host.currentTabId(forPaneId: paneId) != nil,
                      let live = host.mediaStageSnapshot(for: paneId),
                      live.closePhase == .idle, live.openId == next.openId,
                      (try? host.coordinatorDriver.mediaStageInstanceId(paneId: paneId)) == instanceId
                else { return }
                _ = await host.dispatchMediaStage(paneId: paneId, next.intent)
            }
        }
    }

    /// Executes a still-image zoom action from `MediaStageControlsSpec.stillZoomActions`.
    func performStillZoomAction(_ action: StillZoomAction) {
        registerHudInteraction()
        guard let stage = imageStageView else { return }
        switch action {
        case .fitToWindow, .resetZoom: stage.fit()
        case .actualSize100: stage.actualSize()
        case .zoomIn: stage.zoomBy(1.25)
        case .zoomOut: stage.zoomBy(1 / 1.25)
        }
    }

    /// Executes a comic page or reading-direction action from `MediaStageControlsSpec.comicActions`.
    func performComicAction(_ action: ComicControlAction) {
        registerHudInteraction()
        switch action {
        case .previousPage:
            comicPresentation?.turn(.backward)
        case .nextPage:
            comicPresentation?.turn(.forward)
        case .toggleSpreadMode:
            comicSpreadEnabled.toggle()
            let mode: ComicMode = comicSpreadEnabled ? .doublePage : .paged
            comicPresentation?.layout(mode, direction: comicReadingDirection)
        case .toggleReadingDirection:
            comicReadingDirection = (comicReadingDirection == .leftToRight) ? .rightToLeft : .leftToRight
            let mode: ComicMode = comicSpreadEnabled ? .doublePage : .paged
            comicPresentation?.layout(mode, direction: comicReadingDirection)
        }
        updateComicControlsAppearance()
    }

    /// Reveals the floating top and bottom gradient HUD immediately and reschedules auto-hide if eligible.
    func registerHudInteraction() {
        setHudVisible(true, animated: false)
        scheduleHudAutoHideIfEligible()
    }

    /// Forces the auto-hide transition immediately when eligible (also used in deterministic XCTests).
    func evaluateHudAutoHideEligibilityNow() {
        if shouldAutoHideHudNow() {
            setHudVisible(false, animated: false)
        } else {
            setHudVisible(true, animated: false)
        }
    }

    private func shouldAutoHideHudNow() -> Bool {
        guard let spec = currentControlsSpec, spec.hudAutoHideMs != nil else { return false }
        guard errorOverlay.isHidden else { return false }
        guard !seekSlider.isTracking && !volumeSlider.isTracking else { return false }
        if spec.showPlaybackTransport {
            let playing = currentSnapshot?.playbackIntent == .playing || currentSnapshot?.playbackState == .playing
            return playing
        }
        return true
    }

    private func scheduleHudAutoHideIfEligible() {
        hudAutoHideTask?.cancel()
        hudAutoHideTask = nil
        guard let spec = currentControlsSpec, let rustDelayMs = spec.hudAutoHideMs else {
            setHudVisible(true, animated: false)
            return
        }
        guard shouldAutoHideHudNow() else {
            setHudVisible(true, animated: false)
            return
        }
        let delayMs = hudAutoHideOverrideDelayMsForTesting ?? UInt64(rustDelayMs)
        hudAutoHideTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: delayMs * 1_000_000)
            guard let self, !Task.isCancelled else { return }
            if self.shouldAutoHideHudNow() {
                self.setHudVisible(false, animated: true)
            }
        }
    }

    private func setHudVisible(_ visible: Bool, animated: Bool) {
        isHudVisible = visible
        let targetAlpha: CGFloat = visible ? 1.0 : 0.0
        topOverlayBar.isUserInteractionEnabled = visible
        bottomOverlayBar.isUserInteractionEnabled = visible
        if animated && view.window != nil {
            UIView.animate(withDuration: 0.22) {
                self.topOverlayBar.alpha = targetAlpha
                self.bottomOverlayBar.alpha = targetAlpha
            }
        } else {
            topOverlayBar.alpha = targetAlpha
            bottomOverlayBar.alpha = targetAlpha
        }
    }

    @discardableResult
    func triggerTopBarRating(stars: UInt8) -> Bool {
        registerHudInteraction()
        guard !host.isReadOnlyEnforced,
              let target = currentSnapshot?.currentTarget,
              let workId = target.workId, !workId.isEmpty
        else { return false }
        let targetStars: UInt8? = (stars == 0) ? nil : stars
        let previous = displayedRating100
        Task { @MainActor [weak self] in
            guard let self else { return }
            let ok = await self.host.rateFrozenMediaStageTarget(
                paneId: self.paneId,
                target: target,
                stars: targetStars,
                previousRating100: previous,
                toggleClearOnSameStar: true
            )
            if ok {
                self.refreshTopRatingStars()
            }
        }
        return true
    }

    // MARK: - UI Construction

    private func buildHierarchy() {
        stageCanvas.translatesAutoresizingMaskIntoConstraints = false
        stageCanvas.backgroundColor = .black
        view.addSubview(stageCanvas)

        // Video surface starts flush at pane top edge and fills stageCanvas.
        videoSurfaceView.translatesAutoresizingMaskIntoConstraints = false
        stageCanvas.addSubview(videoSurfaceView)

        // Top floating gradient scrim overlay
        topOverlayBar.translatesAutoresizingMaskIntoConstraints = false
        topOverlayBar.accessibilityIdentifier = "trove.media.top-scrim"
        view.addSubview(topOverlayBar)

        titleLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        titleLabel.textColor = .white
        titleLabel.lineBreakMode = .byTruncatingTail
        titleLabel.text = "Media Stage"
        titleLabel.layer.shadowColor = UIColor.black.cgColor
        titleLabel.layer.shadowOpacity = 0.65
        titleLabel.layer.shadowRadius = 2
        titleLabel.layer.shadowOffset = CGSize(width: 0, height: 1)
        titleLabel.translatesAutoresizingMaskIntoConstraints = false
        titleLabel.accessibilityIdentifier = "trove.media.title"

        // Top bar warm gold 5-star rating + clear controls (frozen to displayed work, respects read-only).
        topRatingContainer.axis = .horizontal
        topRatingContainer.alignment = .center
        topRatingContainer.spacing = 2
        topRatingContainer.backgroundColor = UIColor.black.withAlphaComponent(0.32)
        topRatingContainer.layer.cornerRadius = 14
        topRatingContainer.layer.borderWidth = 0.5
        topRatingContainer.layer.borderColor = UIColor.white.withAlphaComponent(0.18).cgColor
        topRatingContainer.layoutMargins = UIEdgeInsets(top: 0, left: 6, bottom: 0, right: 6)
        topRatingContainer.isLayoutMarginsRelativeArrangement = true
        topRatingContainer.translatesAutoresizingMaskIntoConstraints = false
        topRatingContainer.accessibilityIdentifier = "trove.media.top-rating"
        topRatingContainer.isHidden = true

        let starCfg = UIImage.SymbolConfiguration(pointSize: 12, weight: .medium)
        for star in 1...5 {
            let btn = UIButton(type: .system)
            btn.tag = star
            btn.setImage(UIImage(systemName: "star", withConfiguration: starCfg), for: .normal)
            btn.tintColor = UIColor.white.withAlphaComponent(0.55)
            btn.accessibilityIdentifier = "trove.media.star.\(star)"
            btn.accessibilityLabel = "Rate \(star) stars"
            btn.addTarget(self, action: #selector(handleTopStarTapped(_:)), for: .touchUpInside)
            btn.widthAnchor.constraint(equalToConstant: 22).isActive = true
            btn.heightAnchor.constraint(equalToConstant: 24).isActive = true
            topStarButtons.append(btn)
            topRatingContainer.addArrangedSubview(btn)
        }
        topClearRatingButton.setImage(
            UIImage(systemName: "star.slash", withConfiguration: UIImage.SymbolConfiguration(pointSize: 11, weight: .medium)),
            for: .normal
        )
        topClearRatingButton.tintColor = UIColor.white.withAlphaComponent(0.75)
        topClearRatingButton.accessibilityIdentifier = "trove.media.rating-clear"
        topClearRatingButton.accessibilityLabel = "Clear Rating"
        topClearRatingButton.toolTip = "Clear Rating"
        topClearRatingButton.addTarget(self, action: #selector(handleTopClearRatingTapped), for: .touchUpInside)
        topClearRatingButton.widthAnchor.constraint(equalToConstant: 22).isActive = true
        topClearRatingButton.heightAnchor.constraint(equalToConstant: 24).isActive = true
        topClearRatingButton.isHidden = true
        topRatingContainer.addArrangedSubview(topClearRatingButton)

        configureTopHudButton(pinButton, symbol: "pin", id: "trove.media.pin", label: "Pin Player", action: #selector(handlePinTapped))
        configureTopHudButton(
            maximizeButton,
            symbol: "arrow.up.left.and.arrow.down.right",
            id: "trove.media.maximize",
            label: "Maximize Pane",
            action: #selector(handleMaximizeTapped)
        )

        topOverlayBar.addSubview(titleLabel)
        topOverlayBar.addSubview(topRatingContainer)
        topOverlayBar.addSubview(pinButton)
        topOverlayBar.addSubview(maximizeButton)

        // Bottom floating gradient scrim + translucent dark HUD capsule
        bottomOverlayBar.translatesAutoresizingMaskIntoConstraints = false
        bottomOverlayBar.accessibilityIdentifier = "trove.media.bottom-scrim"
        view.addSubview(bottomOverlayBar)

        transportBackdrop.translatesAutoresizingMaskIntoConstraints = false
        transportBackdrop.layer.cornerRadius = 16
        transportBackdrop.layer.cornerCurve = .continuous
        transportBackdrop.clipsToBounds = true
        transportBackdrop.layer.borderWidth = 0.5
        transportBackdrop.layer.borderColor = UIColor.white.withAlphaComponent(0.16).cgColor
        bottomOverlayBar.addSubview(transportBackdrop)

        configureTransportButton(prevWorkButton, symbol: "backward.end.fill", id: "trove.media.prev-work", action: #selector(handlePrevWork))
        configureTransportButton(prevItemButton, symbol: "chevron.left", id: "trove.media.prev-item", action: #selector(handlePrevItem))
        configureTransportButton(playPauseButton, symbol: "play.fill", id: "trove.video-play", action: #selector(handlePlayPause))
        configureTransportButton(nextItemButton, symbol: "chevron.right", id: "trove.media.next-item", action: #selector(handleNextItem))
        configureTransportButton(nextWorkButton, symbol: "forward.end.fill", id: "trove.media.next-work", action: #selector(handleNextWork))

        positionLabel.font = .monospacedDigitSystemFont(ofSize: 11.5, weight: .medium)
        positionLabel.textColor = .white
        positionLabel.text = "0:00"
        positionLabel.accessibilityIdentifier = "trove.video-position"

        seekSlider.tintColor = .white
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
        volumeSlider.tintColor = .white
        volumeSlider.accessibilityIdentifier = "trove.media.volume"
        let volumeWidth = volumeSlider.widthAnchor.constraint(equalToConstant: 72)
        volumeWidth.priority = .defaultHigh
        volumeWidth.isActive = true
        volumeSlider.addTarget(self, action: #selector(handleVolumeChanged), for: .valueChanged)
        seekSlider.addTarget(self, action: #selector(handleScrubberTouchBegan), for: .touchDown)
        seekSlider.addTarget(self, action: #selector(handleScrubberTouchEnded), for: [.touchUpInside, .touchUpOutside, .touchCancel])

        // Still-image zoom controls (driven by Rust `presentationMediaStageControlsJson`)
        stillZoomControlsContainer.axis = .horizontal
        stillZoomControlsContainer.alignment = .center
        stillZoomControlsContainer.spacing = 4
        stillZoomControlsContainer.isHidden = true
        stillZoomControlsContainer.accessibilityIdentifier = "trove.media.still-zoom-controls"

        configureHudPillButton(zoomFitButton, title: "Fit", symbol: nil, id: "trove.media.zoom.fit", action: #selector(handleZoomFit))
        configureHudPillButton(zoomActualButton, title: "100%", symbol: nil, id: "trove.media.zoom.actual", action: #selector(handleZoomActual))
        configureTransportButton(zoomOutButton, symbol: "minus.magnifyingglass", id: "trove.media.zoom.out", action: #selector(handleZoomOut))
        zoomPercentLabel.font = .monospacedDigitSystemFont(ofSize: 11, weight: .semibold)
        zoomPercentLabel.textColor = .white
        zoomPercentLabel.text = "Fit"
        zoomPercentLabel.accessibilityIdentifier = "trove.media.zoom.label"
        configureTransportButton(zoomInButton, symbol: "plus.magnifyingglass", id: "trove.media.zoom.in", action: #selector(handleZoomIn))
        configureTransportButton(zoomResetButton, symbol: "arrow.counterclockwise", id: "trove.media.zoom.reset", action: #selector(handleZoomReset))
        for view in [zoomFitButton, zoomActualButton, zoomOutButton, zoomPercentLabel, zoomInButton, zoomResetButton] as [UIView] {
            stillZoomControlsContainer.addArrangedSubview(view)
        }

        // Comic page navigation controls (driven by Rust `presentationMediaStageControlsJson`)
        comicControlsContainer.axis = .horizontal
        comicControlsContainer.alignment = .center
        comicControlsContainer.spacing = 4
        comicControlsContainer.isHidden = true
        comicControlsContainer.accessibilityIdentifier = "trove.media.comic-controls"

        configureTransportButton(comicPrevPageButton, symbol: "chevron.left.circle", id: "trove.media.comic.prev-page", action: #selector(handleComicPrevPage))
        comicPageIndicatorLabel.font = .monospacedDigitSystemFont(ofSize: 11.5, weight: .semibold)
        comicPageIndicatorLabel.textColor = .white
        comicPageIndicatorLabel.text = "Page 1"
        comicPageIndicatorLabel.accessibilityIdentifier = "trove.media.comic.page-indicator"
        configureTransportButton(comicNextPageButton, symbol: "chevron.right.circle", id: "trove.media.comic.next-page", action: #selector(handleComicNextPage))
        configureHudPillButton(comicDirectionButton, title: "LTR", symbol: nil, id: "trove.media.comic.direction", action: #selector(handleComicDirectionToggle))
        configureHudPillButton(comicSpreadButton, title: "1P", symbol: nil, id: "trove.media.comic.spread", action: #selector(handleComicSpreadToggle))
        for view in [comicPrevPageButton, comicPageIndicatorLabel, comicNextPageButton, comicDirectionButton, comicSpreadButton] as [UIView] {
            comicControlsContainer.addArrangedSubview(view)
        }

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
            comicControlsContainer,
            stillZoomControlsContainer,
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
        transportBackdrop.contentView.addSubview(transportStack)

        // Boundary pill
        boundaryPill.font = .systemFont(ofSize: 12, weight: .semibold)
        boundaryPill.textColor = .white
        boundaryPill.backgroundColor = UIColor(white: 0.08, alpha: 0.82)
        boundaryPill.layer.cornerRadius = 12
        boundaryPill.layer.borderWidth = 0.5
        boundaryPill.layer.borderColor = UIColor.white.withAlphaComponent(0.18).cgColor
        boundaryPill.clipsToBounds = true
        boundaryPill.textAlignment = .center
        boundaryPill.isHidden = true
        boundaryPill.translatesAutoresizingMaskIntoConstraints = false
        boundaryPill.accessibilityIdentifier = "trove.media.boundary-notice"
        view.addSubview(boundaryPill)

        // In-place error overlay (keeps current target in place with Retry; never skips to next Work!)
        errorOverlay.backgroundColor = UIColor(white: 0.08, alpha: 0.88)
        errorOverlay.layer.cornerRadius = 12
        errorOverlay.layer.borderWidth = 0.5
        errorOverlay.layer.borderColor = UIColor.white.withAlphaComponent(0.16).cgColor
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
            topOverlayBar.heightAnchor.constraint(equalToConstant: 44),

            titleLabel.leadingAnchor.constraint(equalTo: topOverlayBar.leadingAnchor, constant: 12),
            titleLabel.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            titleLabel.trailingAnchor.constraint(lessThanOrEqualTo: topRatingContainer.leadingAnchor, constant: -8),

            topRatingContainer.trailingAnchor.constraint(equalTo: pinButton.leadingAnchor, constant: -8),
            topRatingContainer.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            topRatingContainer.heightAnchor.constraint(equalToConstant: 28),

            pinButton.trailingAnchor.constraint(equalTo: maximizeButton.leadingAnchor, constant: -6),
            pinButton.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            pinButton.widthAnchor.constraint(equalToConstant: 28),
            pinButton.heightAnchor.constraint(equalToConstant: 28),

            maximizeButton.trailingAnchor.constraint(equalTo: topOverlayBar.trailingAnchor, constant: -10),
            maximizeButton.centerYAnchor.constraint(equalTo: topOverlayBar.centerYAnchor),
            maximizeButton.widthAnchor.constraint(equalToConstant: 28),
            maximizeButton.heightAnchor.constraint(equalToConstant: 28),

            bottomOverlayBar.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            bottomOverlayBar.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            bottomOverlayBar.bottomAnchor.constraint(equalTo: view.bottomAnchor),
            bottomOverlayBar.heightAnchor.constraint(equalToConstant: 52),

            transportBackdrop.leadingAnchor.constraint(equalTo: bottomOverlayBar.leadingAnchor, constant: 10),
            transportBackdrop.trailingAnchor.constraint(equalTo: bottomOverlayBar.trailingAnchor, constant: -10),
            transportBackdrop.bottomAnchor.constraint(equalTo: bottomOverlayBar.bottomAnchor, constant: -8),
            transportBackdrop.heightAnchor.constraint(equalToConstant: 36),

            transportStack.leadingAnchor.constraint(equalTo: transportBackdrop.contentView.leadingAnchor, constant: 10),
            transportStack.trailingAnchor.constraint(equalTo: transportBackdrop.contentView.trailingAnchor, constant: -10),
            transportStack.topAnchor.constraint(equalTo: transportBackdrop.contentView.topAnchor),
            transportStack.bottomAnchor.constraint(equalTo: transportBackdrop.contentView.bottomAnchor),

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

    private func configureTopHudButton(
        _ button: UIButton,
        symbol: String,
        id: String,
        label: String,
        action: Selector
    ) {
        let cfg = UIImage.SymbolConfiguration(pointSize: 12.5, weight: .semibold)
        button.setImage(UIImage(systemName: symbol, withConfiguration: cfg), for: .normal)
        button.tintColor = .white
        button.backgroundColor = UIColor.black.withAlphaComponent(0.32)
        button.layer.cornerRadius = 14
        button.layer.borderWidth = 0.5
        button.layer.borderColor = UIColor.white.withAlphaComponent(0.18).cgColor
        button.accessibilityIdentifier = id
        button.accessibilityLabel = label
        button.toolTip = label
        button.addTarget(self, action: action, for: .touchUpInside)
        button.translatesAutoresizingMaskIntoConstraints = false
    }

    private func configureHudPillButton(
        _ button: UIButton,
        title: String,
        symbol: String?,
        id: String,
        action: Selector
    ) {
        var cfg = UIButton.Configuration.plain()
        cfg.title = title
        if let symbol {
            cfg.image = UIImage(systemName: symbol, withConfiguration: UIImage.SymbolConfiguration(pointSize: 11, weight: .semibold))
            cfg.imagePadding = 3
        }
        cfg.baseForegroundColor = .white
        cfg.background.backgroundColor = UIColor.white.withAlphaComponent(0.14)
        cfg.cornerStyle = .capsule
        cfg.contentInsets = NSDirectionalEdgeInsets(top: 3, leading: 7, bottom: 3, trailing: 7)
        cfg.titleTextAttributesTransformer = UIConfigurationTextAttributesTransformer { incoming in
            var attrs = incoming
            attrs.font = .monospacedDigitSystemFont(ofSize: 11, weight: .semibold)
            return attrs
        }
        button.configuration = cfg
        button.accessibilityIdentifier = id
        button.addTarget(self, action: action, for: .touchUpInside)
    }

    private func configureTransportButton(_ button: UIButton, symbol: String, id: String, action: Selector) {
        let cfg = UIImage.SymbolConfiguration(pointSize: 13, weight: .semibold)
        button.setImage(UIImage(systemName: symbol, withConfiguration: cfg), for: .normal)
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
        let previous = currentSnapshot
        if navigationInstanceId == nil {
            navigationInstanceId = try? host.coordinatorDriver.mediaStageInstanceId(paneId: paneId)
        }
        if snapshot.closePhase != .idle || snapshot.openId != previous?.openId {
            pendingNavigation.removeAll()
        }
        if snapshot.mediaGeneration != previous?.mediaGeneration ||
            snapshot.currentTarget?.fileId != previous?.currentTarget?.fileId {
            volumeSlider.cancelTracking(with: nil)
            seekSlider.resetTarget()
            resetStageDoubleTap()
        }
        currentSnapshot = snapshot
        // The workspace can publish a freshly opened pane before its stage
        // observation attaches. Wait for the initial Rust snapshot to restore.
        if snapshot.currentTarget != nil {
            hasRestoredPersistedBinding = true
        } else if previous == nil, let workspace = host.workspaceSnapshot {
            syncPaneWorkspaceFlags(workspace)
        }
        let mediaKind = snapshot.currentTarget?.mediaKind ?? .other
        let hasRateableWork = (snapshot.currentTarget?.workId?.isEmpty == false)
        let controlsSpec = host.mediaStageControls(
            for: mediaKind,
            isFullscreen: isMaximized,
            canRate: hasRateableWork
        )
        currentControlsSpec = controlsSpec

        let timed = controlsSpec.showPlaybackTransport
        playPauseButton.isHidden = !controlsSpec.showPlaybackTransport
        positionLabel.isHidden = !controlsSpec.showTimelineScrubber
        seekSlider.isHidden = !controlsSpec.showTimelineScrubber
        muteButton.isHidden = !controlsSpec.showAudioControls
        volumeSlider.isHidden = !controlsSpec.showAudioControls
        stillZoomControlsContainer.isHidden = !controlsSpec.showStillZoomControls
        comicControlsContainer.isHidden = !controlsSpec.showComicPageControls
        topRatingContainer.isHidden = !controlsSpec.showTopRatingStars

        let hasCenterTimeline = controlsSpec.showTimelineScrubber
        if leadingTransportSpace.isHidden != hasCenterTimeline {
            leadingTransportSpace.isHidden = hasCenterTimeline
            trailingTransportSpace.isHidden = hasCenterTimeline
        }

        refreshTopRatingStars()
        updateComicControlsAppearance()
        scheduleHudAutoHideIfEligible()
        if previous?.playbackIntent != snapshot.playbackIntent, libraryMedia == nil {
            _ = try? mediaSession?.command(command: snapshot.playbackIntent == .playing ? .play : .pause)
        }
        if previous?.volume != snapshot.volume || previous?.userMuted != snapshot.userMuted
            || previous?.effectiveMuted != snapshot.effectiveMuted || previous?.audioOwner != snapshot.audioOwner
        {
            Task { @MainActor [weak self] in
                guard let self, currentSnapshot?.mediaGeneration == snapshot.mediaGeneration else { return }
                guard currentSnapshot?.audioOwner == snapshot.audioOwner,
                      currentSnapshot?.effectiveMuted == snapshot.effectiveMuted,
                      currentSnapshot?.volume == snapshot.volume else { return }
                await applyAudioState(volume: snapshot.volume, effectiveMuted: snapshot.effectiveMuted)
            }
        }

        titleLabel.text = snapshot.currentTarget.map {
            host.workspaceBinding(for: $0, tabId: resolvedTabId, paneId: paneId).title
        } ?? "Media Stage"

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

        let effectivePosMs = snapshot.targetPositionMs
        let posSec = Double(effectivePosMs) / 1000.0
        positionLabel.text = Self.formatTime(seconds: posSec)
        if timed, let dur = snapshot.durationMs {
            seekSlider.display(positionMs: effectivePosMs, durationMs: dur)
        }

        if snapshot.userMuted || !snapshot.audioOwner {
            effectiveMuted = true
        }
        appliedVolume = snapshot.volume
        if !volumeSlider.isTracking { volumeSlider.value = snapshot.volume }
        updateAudioControlsAppearance()

        if previous?.mediaGeneration != snapshot.mediaGeneration {
            preSeekBackendGeneration = nil
        }

        // B04/B05: Sync active target binding, mediaKind (image <-> video), pause position, and audio ownership
        // back to Rust `WorkspaceSession` without clobbering an in-flight persisted position restore.
        syncStageStateToWorkspace(snapshot)

        // 3A-P1-9: Keep a per-pane InspectorSession synced to the active media target so player-focused
        // rating shortcuts (`1`-`5`/`0`) prepare exact OCC expected_version & previous_rating100 via Rust.
        syncPlayerInspectorTarget(snapshot.currentTarget)

        // Feed snapshot.pendingWork into the single deduplicated host-work executor (3A-P0-4).
        for pending in snapshot.pendingWork {
            enqueuePendingWork(pending)
        }
        // 3A-P1-6: Generation-safe serialized attachment when Rust attaches a new live `TroveLibraryMedia`.
        if !retiring, let activeGen = snapshot.activeMediaGeneration,
           activeGen != mountedMediaGeneration,
           case .idle = snapshot.closePhase,
           !host.isAuthorizationRevoked,
           let liveMedia = host.activeMediaHandle(for: paneId, expectedMediaGeneration: activeGen)
        {
            mountedMediaGeneration = activeGen
            expectedAttachGeneration = activeGen
            let shouldAutoPlay = snapshot.playbackIntent == .playing && snapshot.restorePendingPositionMs == nil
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
    }

    /// Single task-ID-deduplicated serialized work executor fed by both `facts()` and `snapshot.pendingWork` (3A-P0-3, P0-4, P0-5).
    private func enqueuePendingWork(_ pending: PendingMediaStageWork) {
        guard activeTasksById[pending.identity] == nil else { return }
        let prior = workChainTask
        let task = Task { @MainActor [weak self] in
            if let prior { await prior.value }
            guard let self else { return }
            defer { self.activeTasksById.removeValue(forKey: pending.identity) }
            guard !Task.isCancelled, await host.shouldExecuteMediaWork(paneId: paneId, task: pending.identity) else { return }
            await self.executePendingWork(pending)
        }
        activeTasksById[pending.identity] = task
        workChainTask = task
    }

    private func executePendingWork(_ pending: PendingMediaStageWork) async {
        // Also fence work queued by facts before revocation while an earlier task was running.
        guard !host.isAuthorizationRevoked || pending.isNativeDrainWork else { return }
        switch pending.work {
        case let .retireNativeMedia(_, generation):
            // 3A-P0-3: Release ALL native image/comic/video leases & subviews BEFORE Rust closes `prev_media`!
            let priorAttach = attachTask
            attachTask = nil
            priorAttach?.cancel()
            if let priorAttach {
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
                task: pending.identity,
                reply: .nativeMediaRetired(generation: generation, error: retireErr)
            )

        case .stopAudio:
            await stopAudioTrackImmediately()
            acknowledgedClosePhases.append("stop_audio")
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                task: pending.identity,
                reply: .audioStopped(error: nil)
            )

        case .releaseSurfaces:
            releaseAllNativeSurfaces()
            acknowledgedClosePhases.append("release_surfaces")
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                task: pending.identity,
                reply: .surfacesReleased(error: nil)
            )

        case .awaitBackendClose:
            // Cancel and drain any in-flight attachTask BEFORE tearing down local backend or acknowledging close.
            let inFlightAttach = attachTask
            attachTask = nil
            inFlightAttach?.cancel()
            if let inFlightAttach {
                await inFlightAttach.value
            }
            // A missing acknowledgement must prevent a blocking reader close.
            let (acknowledged, errMsg) = await teardownLocalBackend(closeRustMediaIfOwned: libraryMedia == nil)
            if let errMsg {
                accumulatedDrainErrors.append(errMsg)
            } else if !acknowledged {
                accumulatedDrainErrors.append(Self.closeFailure)
            }
            acknowledgedClosePhases.append("await_backend_close")
            let uiErr: UiError?
            if !acknowledged {
                uiErr = UiError(
                    code: .failedPrecondition,
                    message: errMsg ?? Self.closeFailure
                )
            } else {
                uiErr = errMsg.map { UiError(code: .internal, message: $0) }
            }
            _ = await host.completeMediaStageWork(
                paneId: paneId,
                task: pending.identity,
                reply: .backendClosed(acknowledged: acknowledged, error: uiErr)
            )

        case let .setPlayback(_, _, playing):
            // 3A-P1-4: Rust coordinator media stage already executes playback on `TroveLibraryMedia`.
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
            pendingNavigation.removeAll()
            return
        }
        if tabId != owningTab.tabId {
            tabId = owningTab.tabId
        }
        if let existingTab = owningTab.maximizedPaneId {
            isMaximized = (existingTab == paneId)
        } else {
            isMaximized = false
        }
        if let snapshot = currentSnapshot {
            let mediaKind = snapshot.currentTarget?.mediaKind ?? .other
            let hasRateableWork = (snapshot.currentTarget?.workId?.isEmpty == false)
            let updatedSpec = host.mediaStageControls(
                for: mediaKind,
                isFullscreen: isMaximized,
                canRate: hasRateableWork
            )
            if updatedSpec != currentControlsSpec {
                currentControlsSpec = updatedSpec
                scheduleHudAutoHideIfEligible()
            }
        }
        maximizeButton.setImage(
            UIImage(systemName: isMaximized ? "arrow.down.right.and.arrow.up.left" : "arrow.up.left.and.arrow.down.right"),
            for: .normal
        )
        if let pane = owningTab.root.findPane(paneId), let mediaState = pane.mediaState {
            if !host.isAuthorizationRevoked, let binding = mediaState.binding,
               currentSnapshot?.currentTarget?.asPaneBinding.matchesTarget(binding) == true {
                titleLabel.text = binding.title
            }
            isPinned = mediaState.playerPinned
            let cfg = UIImage.SymbolConfiguration(pointSize: 12.5, weight: .semibold)
            pinButton.setImage(UIImage(systemName: isPinned ? "pin.fill" : "pin", withConfiguration: cfg), for: .normal)
            pinButton.tintColor = isPinned ? InspectorViewController.warmGoldStarColor : .white

            // B05 + S3A P1-5: Restore persisted media binding PAUSED at its exact saved position (e.g. 01:23)
            // using Rust `MediaStageIntent.restoreTarget` (NEVER `.openTarget` + explicit user `.seek`)!
            // Keep `pendingInitialSeekMs` armed across delayed open, open failure, and `SeekCompleted`
            // until the real player observes the restored position and calls `restorePositionSettled`!
            if !hasRestoredPersistedBinding,
               let currentSnapshot, currentSnapshot.currentTarget == nil,
               let binding = mediaState.binding
            {
                hasRestoredPersistedBinding = true
                isRestoringPersistedBinding = true
                previousMediaKind = binding.mediaKind
                let savedPos = mediaState.positionMs
                let currentTab = owningTab.tabId
                Task { @MainActor [weak self] in
                    guard let self, !self.host.isClosed, !self.host.isAuthorizationRevoked else { return }
                    let target = binding.workspaceTarget(tabId: currentTab)
                    _ = await self.host.dispatchMediaStage(
                        paneId: self.paneId,
                        .restoreTarget(target: target, positionMs: savedPos)
                    )
                    self.isRestoringPersistedBinding = false
                    if let snap = self.currentSnapshot, snap.restorePendingPositionMs == nil {
                        self.syncStageStateToWorkspace(snap)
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
        if reportedFirstFrameGeneration != gen, currentSnapshot?.firstFrameRendered != true {
            reportedFirstFrameGeneration = gen
            _ = await host.dispatchMediaStage(paneId: paneId, .firstFrameRendered(mediaGeneration: gen))
        }
        let posMs = observedUs / 1_000
        if let previous = preSeekBackendGeneration {
            if state.generation <= previous { return }
            preSeekBackendGeneration = nil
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

    /// Forwards playback observations to Rust `MediaStageSession`, relying strictly on Rust's
    /// restore-position gate, `explicitSeekEpoch`, and `targetPositionMs` (Sink 8) without
    /// duplicating playback-restore state in Swift.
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

        // Sink 8: If Rust's `restorePendingPositionMs` is active, settle ONLY when the player
        // reaches the restored timestamp (`>= target - 500ms`), delegating gating to Rust!
        if let seekMs = beforeSnap.restorePendingPositionMs, seekMs > 0, !beforeSnap.positionIsExplicit {
            let toleranceMs: UInt64 = 500
            let reached = positionMs > 0 && (positionMs >= seekMs || (seekMs > toleranceMs && positionMs >= seekMs - toleranceMs))
            guard reached else { return }
            let settledSnap = await host.notifyMediaStageRestorePositionSettled(
                paneId: paneId,
                mediaGeneration: mediaGeneration,
                positionMs: positionMs
            )

            guard !host.isClosed, !host.isAuthorizationRevoked else { return }
            guard explicitSeekEpoch == entrySeekEpoch else { return }
            guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
            guard let afterSnap = settledSnap ?? currentSnapshot,
                  afterSnap.hasSameActiveTarget(as: beforeSnap), afterSnap.playbackState != .ended,
                  let afterTarget = afterSnap.currentTarget,
                  !afterSnap.positionIsExplicit
            else { return }

            if durationMs != nil {
                _ = await host.dispatchMediaStage(
                    paneId: paneId,
                    .observePosition(mediaGeneration: mediaGeneration, positionMs: positionMs, durationMs: durationMs)
                )
                guard !host.isClosed, !host.isAuthorizationRevoked else { return }
                guard explicitSeekEpoch == entrySeekEpoch else { return }
                guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
                guard let latestSnap = currentSnapshot,
                      !latestSnap.positionIsExplicit,
                      latestSnap.hasSameActiveTarget(as: beforeSnap), latestSnap.playbackState != .ended
                else { return }
            }
            let currentTab = resolvedTabId
            _ = await host.dispatchWorkspace(.updateMediaStageState(
                tabId: currentTab,
                paneId: paneId,
                mediaGeneration: afterSnap.mediaGeneration,
                binding: host.workspaceBinding(for: afterTarget, tabId: currentTab, paneId: paneId),
                mediaKind: afterTarget.mediaKind,
                positionMs: positionMs,
                isPlaying: isPlaying,
                activateAudio: false,
                positionIsExplicit: false,
                restorePending: false
            ))
            return
        }

        let updated = await host.dispatchMediaStage(
            paneId: paneId,
            .observePosition(mediaGeneration: mediaGeneration, positionMs: positionMs, durationMs: durationMs)
        )

        guard !host.isClosed, !host.isAuthorizationRevoked else { return }
        guard explicitSeekEpoch == entrySeekEpoch else { return }
        guard expectedAttachGeneration == 0 || expectedAttachGeneration == mediaGeneration else { return }
        guard let afterSnap = updated ?? currentSnapshot,
              afterSnap.hasSameActiveTarget(as: beforeSnap), afterSnap.playbackState != .ended,
              let afterTarget = afterSnap.currentTarget
        else { return }

        let currentTab = resolvedTabId
        _ = await host.dispatchWorkspace(.updateMediaStageState(
            tabId: currentTab,
            paneId: paneId,
            mediaGeneration: afterSnap.mediaGeneration,
            binding: host.workspaceBinding(for: afterTarget, tabId: currentTab, paneId: paneId),
            mediaKind: afterTarget.mediaKind,
            positionMs: afterSnap.targetPositionMs,
            isPlaying: isPlaying,
            activateAudio: false,
            positionIsExplicit: afterSnap.positionIsExplicit,
            restorePending: afterSnap.restorePendingPositionMs != nil
        ))
    }

    /// Explicit user seek (including to `0 ms`), advancing Rust's `explicitSeekEpoch` +
    /// `position_is_explicit = true` directly (Sink 8 / B05 / P1-5).
    @discardableResult
    func performExplicitUserSeek(targetMs: UInt64) async -> MediaStageSnapshot? {
        guard let origin = currentSnapshot, origin.closePhase == .idle,
              let target = origin.currentTarget, !host.isClosed, !host.isAuthorizationRevoked else { return nil }
        localSeekGestureEpoch = explicitSeekEpoch + 1
        let myEpoch = localSeekGestureEpoch
        preSeekBackendGeneration = mediaSession?.snapshot().generation
        seekSlider.value = Float(targetMs)
        positionLabel.text = Self.formatTime(seconds: Double(targetMs) / 1000.0)
        let updated = await host.dispatchMediaStage(paneId: paneId, .seek(targetMs: targetMs))
        guard explicitSeekEpoch == myEpoch, !host.isClosed, !host.isAuthorizationRevoked,
              let snap = updated, snap.hasSameActiveTarget(as: origin), currentSnapshot == snap,
              snap.positionIsExplicit, snap.positionMs == targetMs, snap.playbackState != .ended
        else { return nil }
        let currentTab = resolvedTabId
        _ = await host.dispatchWorkspace(.updateMediaStageState(
            tabId: currentTab,
            paneId: paneId,
            mediaGeneration: snap.mediaGeneration,
            binding: host.workspaceBinding(for: target, tabId: currentTab, paneId: paneId),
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
            case .Busy where imagePresentation != nil:
                message = "There isn’t enough memory to preview this image."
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

    private static let closeFailure = "Native video backend close unacknowledged"

    private func releaseAllNativeSurfaces() {
        videoBackend?.stopDrawing()
        videoSurfaceView.setVideoLayer(nil)
        imageStageView?.removeFromSuperview()
        imageStageView = nil
        zoomPercentLabel.text = "Fit"
        comicReaderView?.removeFromSuperview()
        comicReaderView = nil
    }

    @discardableResult
    private func teardownLocalBackend(closeRustMediaIfOwned: Bool) async -> (acknowledged: Bool, error: String?) {
        await startBackendCleanup(closeRustMediaIfOwned: closeRustMediaIfOwned).value
    }

    private func startBackendCleanup(closeRustMediaIfOwned: Bool) -> Task<(acknowledged: Bool, error: String?), Never> {
        if let backendCleanup { return backendCleanup }
        let owner = Task { @MainActor [self] in
            defer { backendCleanup = nil }
            return await performBackendCleanup(closeRustMediaIfOwned: closeRustMediaIfOwned)
        }
        backendCleanup = owner
        return owner
    }

    /// Tears down native renderers & video backend.
    /// - Parameter closeRustMediaIfOwned: `true` for local files owned directly by Swift (`libraryMedia == nil`);
    ///   `false` during `RetireNativeMedia` or Rust-owned `TroveLibraryMedia` where Rust closes `prev_media`/`CloseRustReader`.
    /// - Returns: `(acknowledged, errorMessage)`. If `acknowledged == false`, unacknowledged resources are retained
    ///   and Rust reader close is NEVER invoked (3A-P0-5).
    @discardableResult
    private func performBackendCleanup(closeRustMediaIfOwned: Bool) async -> (acknowledged: Bool, error: String?) {
        var firstError: String?

        // Presenter.close drains the same Rust session, including its reader.
        // A returned report acknowledges the drain even when cleanup failed.
        var backendAcknowledged = !simulateUnacknowledgedBackendCloseForTesting
        if let backend = videoBackend {
            do {
                let report = try await backend.close()
                do { try report.requireSuccess() }
                catch { firstError = error.localizedDescription }
            } catch {
                backendAcknowledged = false
                firstError = error.localizedDescription
            }
        }

        if !backendAcknowledged && firstError == nil { firstError = Self.closeFailure }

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
            if let session = mediaSession { unacknowledgedRetainedResources.append(session) }
            if let libMedia = libraryMedia { unacknowledgedRetainedResources.append(libMedia) }
            videoBackend = nil
            mediaSession = nil
            libraryMedia = nil
            return (acknowledged: false, error: firstError)
        }

        if videoBackend != nil { mediaSession = nil }
        videoBackend = nil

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

    private func refreshTopRatingStars() {
        guard let target = currentSnapshot?.currentTarget,
              let workId = target.workId, !workId.isEmpty
        else {
            displayedRating100 = nil
            topRatingContainer.isHidden = true
            return
        }
        let rating: Int64? = {
            if let ctx = host.resolveWorkRatingContext(workId: workId) {
                return ctx.previousRating100
            }
            if let insp = host.inspectorSnapshot(for: paneId), insp.resolvedWorkId == workId {
                return insp.detail?.rating100
            }
            if let tabs = host.workspaceSnapshot?.tabs.values {
                for tab in tabs {
                    for pane in tab.root.collectPanes() {
                        if case let .view(vs) = pane.kind,
                           let row = host.viewSnapshot(for: vs.sessionId)?.rows.first(where: { $0.workId == workId })
                        {
                            return row.effectiveRating100
                        }
                    }
                }
            }
            return nil
        }()
        displayedRating100 = rating
        let filledStars: Int
        if let score = rating, score > 0 {
            filledStars = min(5, max(0, Int((score + 10) / 20)))
        } else {
            filledStars = 0
        }
        let interactive = !host.isReadOnlyEnforced
        let filledCfg = UIImage.SymbolConfiguration(pointSize: 12, weight: .semibold)
        let emptyCfg = UIImage.SymbolConfiguration(pointSize: 12, weight: .regular)
        for (idx, button) in topStarButtons.enumerated() {
            let filled = (idx + 1) <= filledStars
            button.setImage(
                UIImage(systemName: filled ? "star.fill" : "star", withConfiguration: filled ? filledCfg : emptyCfg),
                for: .normal
            )
            button.tintColor = filled ? InspectorViewController.warmGoldStarColor : UIColor.white.withAlphaComponent(0.55)
            button.isEnabled = interactive
            button.alpha = interactive ? 1.0 : 0.45
        }
        topClearRatingButton.isHidden = (rating == nil)
        topClearRatingButton.isEnabled = interactive && rating != nil
        topClearRatingButton.alpha = topClearRatingButton.isEnabled ? 1.0 : 0.45
    }

    private func updateComicControlsAppearance() {
        if let state = comicPresentation?.state, !state.closed {
            let pages = state.visible.map { String($0 + 1) }.joined(separator: "·")
            comicPageIndicatorLabel.text = "\(pages) / \(state.pageCount)"
            comicPrevPageButton.isEnabled = state.canTurnBackward
            comicNextPageButton.isEnabled = state.canTurnForward
            comicReadingDirection = state.direction
            comicSpreadEnabled = (state.mode == .doublePage)
        } else {
            comicPageIndicatorLabel.text = "Page 1"
            comicPrevPageButton.isEnabled = true
            comicNextPageButton.isEnabled = true
        }
        comicDirectionButton.configuration?.title = (comicReadingDirection == .rightToLeft) ? "RTL" : "LTR"
        comicSpreadButton.configuration?.title = comicSpreadEnabled ? "2P" : "1P"
    }

    // MARK: - Button Actions

    @objc private func handleStageTapped() {
        registerHudInteraction()
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.focusPane(tabId: currentTab, paneId: paneId))
            _ = await host.dispatchWorkspace(.activateAudioPane(tabId: currentTab, paneId: paneId))
        }
    }

    private func resetStageDoubleTap() {
        // Two taps must belong to the same target and surface.
        stageDoubleTap.isEnabled = false
        stageDoubleTap.isEnabled = true
    }

    @objc private func handleStageDoubleTapped() {
        registerHudInteraction()
        // An image owns the gesture even between native surfaces. Local files can
        // also have a mounted image without a workspace target.
        if currentSnapshot?.currentTarget?.mediaKind == .image || imageStageView != nil {
            guard let stage = imageStageView else { return }
            performStillZoomAction(stage.isFitting ? .actualSize100 : .fitToWindow)
            return
        }
        if currentControlsSpec?.supportsDoubleClickMaximize == true {
            handleMaximizeTapped()
        }
    }

    @objc private func handleStageHover(_ gesture: UIHoverGestureRecognizer) {
        switch gesture.state {
        case .began, .changed:
            registerHudInteraction()
        case .ended, .cancelled:
            scheduleHudAutoHideIfEligible()
        default:
            break
        }
    }

    @objc private func handleScrubberTouchBegan() {
        hudAutoHideTask?.cancel()
        setHudVisible(true, animated: false)
    }

    @objc private func handleScrubberTouchEnded() {
        scheduleHudAutoHideIfEligible()
    }

    @objc private func handleTopStarTapped(_ sender: UIButton) {
        _ = triggerTopBarRating(stars: UInt8(max(1, min(5, sender.tag))))
    }

    @objc private func handleTopClearRatingTapped() {
        _ = triggerTopBarRating(stars: 0)
    }

    @objc private func handleZoomFit() { performStillZoomAction(.fitToWindow) }
    @objc private func handleZoomActual() { performStillZoomAction(.actualSize100) }
    @objc private func handleZoomOut() { performStillZoomAction(.zoomOut) }
    @objc private func handleZoomIn() { performStillZoomAction(.zoomIn) }
    @objc private func handleZoomReset() { performStillZoomAction(.resetZoom) }

    @objc private func handleComicPrevPage() { performComicAction(.previousPage) }
    @objc private func handleComicNextPage() { performComicAction(.nextPage) }
    @objc private func handleComicDirectionToggle() { performComicAction(.toggleReadingDirection) }
    @objc private func handleComicSpreadToggle() { performComicAction(.toggleSpreadMode) }

    @objc private func handlePinTapped() {
        let next = !isPinned
        let currentTab = resolvedTabId
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setPlayerPinned(tabId: currentTab, paneId: paneId, pinned: next))
        }
    }

    @objc private func handleMaximizeTapped() {
        let currentTab = resolvedTabId
        let generation = currentSnapshot?.mediaGeneration
        Task { @MainActor in
            guard currentSnapshot?.mediaGeneration == generation else { return }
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
