import QuartzCore
import TroveFfiApple
import UIKit
import WeftMediaApple

/// Pure UIKit Media Stage hosting native `VideoSurface.SurfaceView` (`CAMetalLayer` + `MPVVideoBackend`),
/// `ImageStageView` (`ImagePresentation`), and `ComicStageView` (`ComicPresentation`).
/// Supports independent dual simultaneous libmpv playback coordinated by Rust `TroveUiWorkspace`
/// audio ownership facts and executes real multi-phase cooperative close drain.
@MainActor
final class MediaStageViewController: UIViewController, MediaStageDrainParticipant {
    let host: UiHostController
    let tabId: String
    let paneId: String

    var mediaPaneId: String { paneId }

    /// Stable video surface instance preserved across drag-to-split / merge tree reorganizations (B01/B05).
    let videoSurfaceView = VideoSurface.SurfaceView()

    private(set) var currentSnapshot: MediaStageSnapshot?
    private(set) var videoBackend: MPVVideoBackend?
    private(set) var videoBridge: TroveVideoBridge?
    private(set) var mediaSession: TroveMediaSession?
    private(set) var libraryMedia: TroveLibraryMedia?
    private(set) var imagePresentation: ImagePresentation?
    private(set) var comicPresentation: ComicPresentation?

    /// Auditable lifecycle counters & audio state for contract verification (B01, B04, B05, close drain).
    private(set) var backendOpenCount: Int = 0
    private(set) var appliedVolume: Float = 1.0
    private(set) var effectiveMuted: Bool = true
    private(set) var audioStoppedCount: Int = 0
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
    private var activeTasksById: [UInt64: Task<Void, Never>] = [:]
    private var mountedMediaGeneration: UInt64 = 0
    private var hasDrained = false

    // Native sub-stages
    private let stageCanvas = UIView()
    private var imageStageView: ImageStageView?
    private var comicStageView: ComicStageView?

    // Floating chrome (media starts flush at pane top edge!)
    private let topOverlayBar = UIView()
    private let titleLabel = UILabel()
    private let pinButton = UIButton(type: .system)
    private let maximizeButton = UIButton(type: .system)

    private let bottomOverlayBar = UIView()
    private let prevWorkButton = UIButton(type: .system)
    private let prevItemButton = UIButton(type: .system)
    private let playPauseButton = UIButton(type: .system)
    private let nextItemButton = UIButton(type: .system)
    private let nextWorkButton = UIButton(type: .system)
    private let positionLabel = UILabel()
    private let seekSlider = UISlider()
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
            host.unregisterMediaParticipant(paneId: paneId)
            if let sTok { host.removeMediaStageObserver(paneId: paneId, token: sTok) }
            if let wTok { host.removeMediaWorkObserver(paneId: paneId, token: wTok) }
            if let cTok { host.removeMediaTaskCancelledObserver(paneId: paneId, token: cTok) }
            if let wsTok { host.removeWorkspaceObserver(wsTok) }
        }
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .black
        view.accessibilityIdentifier = "trove.media-stage.\(paneId)"

        buildHierarchy()

        // Tap anywhere on the stage to focus this media pane and claim audio ownership via Rust.
        let focusTap = UITapGestureRecognizer(target: self, action: #selector(handleStageTapped))
        focusTap.cancelsTouchesInView = false
        stageCanvas.addGestureRecognizer(focusTap)

        host.registerMediaParticipant(self)
        _ = try? host.ensureMediaStageSession(paneId: paneId)

        stageToken = host.observeMediaStage(paneId: paneId) { [weak self] snapshot in
            self?.applyStageSnapshot(snapshot)
        }
        workToken = host.observeMediaWork(paneId: paneId) { [weak self] pending in
            self?.handlePendingWork(pending)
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
        await teardownLocalBackend()
        let opened = try await TroveMediaSession.openFile(path: url.path)
        let hint = MediaFileHint(name: url.lastPathComponent, mediaType: nil)
        try await attachMediaSession(opened, hint: hint, autoPlay: autoPlay)
    }

    /// Attaches an already-opened `TroveMediaSession` (e.g. from `TroveLibraryMedia.media()`).
    func attachMediaSession(_ opened: TroveMediaSession, hint: MediaFileHint, autoPlay: Bool) async throws {
        mediaSession = opened
        let route = try await opened.selectReader(hint: hint, explicitVideo: nil)

        switch route {
        case .video:
            let bridge = TroveVideoBridge(session: opened) { [weak self] error in
                self?.reportRuntimeError(error)
            }
            let backend = MPVVideoBackend(bridge: bridge)
            let requests = try opened.attachBackend()

            videoBridge = bridge
            videoBackend = backend
            backendOpenCount += 1
            videoSurfaceView.isHidden = false
            videoSurfaceView.setVideoLayer(backend.layer)

            backendRequestStream = requests
            backendRequestTask = Task { @MainActor [weak self] in
                do {
                    for try await request in requests {
                        guard self != nil, !Task.isCancelled else { break }
                        backend.apply(try bridge.request(request))
                    }
                } catch {
                    if let self, !Task.isCancelled {
                        self.reportRuntimeError(error)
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
                    for try await state in stateUpdates {
                        guard let self, !Task.isCancelled else { break }
                        self.handleMediaSessionState(state)
                    }
                } catch {
                    if let self, !Task.isCancelled {
                        self.reportRuntimeError(error)
                    }
                }
            }

            if autoPlay {
                _ = try? opened.command(command: .play)
            } else {
                _ = try? opened.command(command: .pause)
            }

        case .image:
            videoSurfaceView.isHidden = true
            let presentation = try ImagePresentation(media: opened) { [weak self] error in
                self?.reportRuntimeError(error)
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
            videoSurfaceView.isHidden = true
            let presentation = ComicPresentation(media: opened, format: format) { [weak self] error in
                self?.reportRuntimeError(error)
            }
            comicPresentation = presentation
            let stage = ComicStageView()
            stage.refresh(presentation)
            stage.translatesAutoresizingMaskIntoConstraints = false
            stageCanvas.addSubview(stage)
            NSLayoutConstraint.activate([
                stage.topAnchor.constraint(equalTo: stageCanvas.topAnchor),
                stage.leadingAnchor.constraint(equalTo: stageCanvas.leadingAnchor),
                stage.trailingAnchor.constraint(equalTo: stageCanvas.trailingAnchor),
                stage.bottomAnchor.constraint(equalTo: stageCanvas.bottomAnchor),
            ])
            comicStageView = stage

        case .source:
            videoSurfaceView.isHidden = false
        }
    }

    // MARK: - MediaStageDrainParticipant (Strict Rust Audio Ownership & Close Drain)

    func applyMuteAudioImmediately() {
        effectiveMuted = true
        updateAudioControlsAppearance()
    }

    func applyAudioState(volume: Float, effectiveMuted: Bool) {
        appliedVolume = max(0.0, min(1.0, volume))
        // Respect manual user_muted precedence strictly.
        let manualMuted = currentSnapshot?.userMuted ?? false
        self.effectiveMuted = manualMuted ? true : effectiveMuted
        volumeSlider.value = appliedVolume
        updateAudioControlsAppearance()
    }

    func stopAudioTrackImmediately() {
        audioStoppedCount += 1
        effectiveMuted = true
        _ = try? mediaSession?.command(command: .pause)
        updateAudioControlsAppearance()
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

    /// Executes real multi-phase cooperative close drain acknowledging every Rust close work task:
    /// `StopAudio` -> `ReleaseSurfaces` -> `AwaitBackendClose`.
    func drainForClose() async -> [String] {
        if hasDrained { return [] }
        hasDrained = true
        var errors: [String] = []

        // Initiate close state machine in Rust if not yet closing.
        _ = await host.dispatchMediaStage(paneId: paneId, .close)

        // Drive every pending work phase sequentially until Rust transitions out of close work.
        for _ in 0..<8 {
            let pending = host.pendingMediaStageWork(paneId: paneId)
            if pending.isEmpty { break }
            var progressed = false
            for item in pending {
                switch item.work {
                case .stopAudio:
                    stopAudioTrackImmediately()
                    acknowledgedClosePhases.append("stop_audio")
                    _ = await host.completeMediaStageWork(
                        paneId: paneId,
                        taskId: item.taskId,
                        reply: .audioStopped(error: nil)
                    )
                    progressed = true

                case .releaseSurfaces:
                    releaseAllNativeSurfaces()
                    acknowledgedClosePhases.append("release_surfaces")
                    _ = await host.completeMediaStageWork(
                        paneId: paneId,
                        taskId: item.taskId,
                        reply: .surfacesReleased(error: nil)
                    )
                    progressed = true

                case .awaitBackendClose:
                    let closeErr = await teardownLocalBackend()
                    if let closeErr { errors.append(closeErr) }
                    acknowledgedClosePhases.append("await_backend_close")
                    let uiErr = closeErr.map { UiError(code: .internal, message: $0) }
                    _ = await host.completeMediaStageWork(
                        paneId: paneId,
                        taskId: item.taskId,
                        reply: .backendClosed(error: uiErr)
                    )
                    progressed = true

                case .drainReads, .closeRustReader, .openMedia, .setPlayback, .seekMedia, .applyAudio:
                    break
                }
            }
            if !progressed { break }
        }

        // Guarantee native cleanup even if no pending tasks remained.
        releaseAllNativeSurfaces()
        if let err = await teardownLocalBackend() {
            errors.append(err)
        }
        return errors
    }

    // MARK: - Keyboard Action Hooks (Dispatched by WorkspaceRootViewController)

    func performTogglePlayPause() {
        let shouldPlay: Bool
        if let snap = currentSnapshot {
            shouldPlay = snap.playbackIntent != .playing
        } else {
            shouldPlay = true
        }
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.activateAudioPane(tabId: tabId, paneId: paneId))
            _ = await host.dispatchMediaStage(paneId: paneId, .togglePlayPause)
            if shouldPlay {
                _ = try? mediaSession?.command(command: .play)
            } else {
                _ = try? mediaSession?.command(command: .pause)
            }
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
        topOverlayBar.backgroundColor = UIColor.black.withAlphaComponent(0.45)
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

        seekSlider.minimumValue = 0
        seekSlider.maximumValue = 1
        seekSlider.value = 0
        seekSlider.accessibilityIdentifier = "trove.video-seek"
        seekSlider.addTarget(self, action: #selector(handleSeekCommitted), for: [.touchUpInside, .touchUpOutside])

        muteButton.setImage(UIImage(systemName: "speaker.slash.fill"), for: .normal)
        muteButton.tintColor = .white
        muteButton.accessibilityIdentifier = "trove.media.mute"
        muteButton.addTarget(self, action: #selector(handleMuteTapped), for: .touchUpInside)

        volumeSlider.minimumValue = 0
        volumeSlider.maximumValue = 1
        volumeSlider.value = 1
        volumeSlider.accessibilityIdentifier = "trove.media.volume"
        volumeSlider.widthAnchor.constraint(equalToConstant: 72).isActive = true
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
        button.widthAnchor.constraint(equalToConstant: 26).isActive = true
        button.heightAnchor.constraint(equalToConstant: 26).isActive = true
    }

    // MARK: - Snapshot & Work Execution

    private func applyStageSnapshot(_ snapshot: MediaStageSnapshot) {
        currentSnapshot = snapshot

        titleLabel.text = snapshot.currentTarget?.title ?? "Media Stage"

        switch snapshot.playbackState {
        case .playing:
            playPauseButton.setImage(UIImage(systemName: "pause.fill"), for: .normal)
            playPauseButton.accessibilityIdentifier = "trove.video-pause"
            errorOverlay.isHidden = true
        case .paused, .seeking:
            playPauseButton.setImage(UIImage(systemName: "play.fill"), for: .normal)
            playPauseButton.accessibilityIdentifier = "trove.video-play"
            errorOverlay.isHidden = true
        case let .error(err):
            playPauseButton.setImage(UIImage(systemName: "play.fill"), for: .normal)
            errorOverlay.isHidden = false
            errorMessageLabel.text = err.message
            retryButton.isHidden = !err.canRetryInPlace
        }

        if let notice = snapshot.boundaryNotice {
            boundaryPill.isHidden = false
            boundaryPill.text = notice == .startOfSequence ? "  Start of sequence  " : "  End of sequence  "
        } else {
            boundaryPill.isHidden = true
        }

        let posSec = Double(snapshot.positionMs) / 1000.0
        positionLabel.text = Self.formatTime(seconds: posSec)
        if let dur = snapshot.durationMs, dur > 0 {
            seekSlider.maximumValue = Float(dur)
            seekSlider.value = Float(min(snapshot.positionMs, dur))
        }

        if snapshot.userMuted {
            effectiveMuted = true
        }
        appliedVolume = snapshot.volume
        volumeSlider.value = snapshot.volume
        updateAudioControlsAppearance()

        // If Rust attached a new live `TroveLibraryMedia` for a newer generation, mount it natively.
        if let activeGen = snapshot.activeMediaGeneration,
           activeGen != mountedMediaGeneration,
           let liveMedia = host.activeMediaHandle(for: paneId)
        {
            mountedMediaGeneration = activeGen
            let shouldAutoPlay = snapshot.playbackIntent == .playing
            Task { @MainActor [weak self] in
                guard let self else { return }
                await self.teardownLocalBackend()
                self.libraryMedia = liveMedia
                let info = liveMedia.info()
                let hint = MediaFileHint(info: info)
                try? await self.attachMediaSession(liveMedia.media(), hint: hint, autoPlay: shouldAutoPlay)
            }
        }
    }

    private func handlePendingWork(_ pending: PendingMediaStageWork) {
        let task = Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.activeTasksById.removeValue(forKey: pending.taskId) }

            switch pending.work {
            case .stopAudio:
                self.stopAudioTrackImmediately()
                self.acknowledgedClosePhases.append("stop_audio")
                _ = await self.host.completeMediaStageWork(
                    paneId: self.paneId,
                    taskId: pending.taskId,
                    reply: .audioStopped(error: nil)
                )

            case .releaseSurfaces:
                self.releaseAllNativeSurfaces()
                self.acknowledgedClosePhases.append("release_surfaces")
                _ = await self.host.completeMediaStageWork(
                    paneId: self.paneId,
                    taskId: pending.taskId,
                    reply: .surfacesReleased(error: nil)
                )

            case .awaitBackendClose:
                let errMsg = await self.teardownLocalBackend()
                self.acknowledgedClosePhases.append("await_backend_close")
                let uiErr = errMsg.map { UiError(code: .internal, message: $0) }
                _ = await self.host.completeMediaStageWork(
                    paneId: self.paneId,
                    taskId: pending.taskId,
                    reply: .backendClosed(error: uiErr)
                )

            case let .setPlayback(_, _, playing):
                if playing {
                    _ = try? self.mediaSession?.command(command: .play)
                } else {
                    _ = try? self.mediaSession?.command(command: .pause)
                }

            case let .seekMedia(_, _, targetMs):
                _ = try? self.mediaSession?.command(command: .seek(positionUs: targetMs * 1_000))

            case let .applyAudio(_, volume, userMuted):
                self.appliedVolume = volume
                if userMuted { self.effectiveMuted = true }
                self.updateAudioControlsAppearance()

            case .openMedia, .drainReads, .closeRustReader:
                break
            }
        }
        activeTasksById[pending.taskId] = task
    }

    private func syncPaneWorkspaceFlags(_ ws: WorkspaceSnapshot) {
        guard let tab = ws.tabs[tabId] else { return }
        isMaximized = (tab.maximizedPaneId == paneId)
        maximizeButton.setImage(
            UIImage(systemName: isMaximized ? "arrow.down.right.and.arrow.up.left" : "arrow.up.left.and.arrow.down.right"),
            for: .normal
        )
        if let pane = tab.root.findPane(paneId), let mediaState = pane.mediaState {
            isPinned = mediaState.playerPinned
            pinButton.setImage(UIImage(systemName: isPinned ? "pin.fill" : "pin"), for: .normal)
            pinButton.tintColor = isPinned ? .systemYellow : .white
        }
    }

    private func handleMediaSessionState(_ state: MediaState) {
        let posMs = (state.observedPositionUs ?? 0) / 1_000
        let durMs = state.capabilities?.durationUs.map { $0 / 1_000 }
        positionLabel.text = Self.formatTime(seconds: Double(posMs) / 1000.0)
        if let durMs, durMs > 0 {
            seekSlider.maximumValue = Float(durMs)
            seekSlider.value = Float(min(posMs, durMs))
        }
        let gen = currentSnapshot?.mediaGeneration ?? 1
        Task { @MainActor [weak self] in
            guard let self else { return }
            _ = await self.host.dispatchMediaStage(
                paneId: self.paneId,
                .observePosition(mediaGeneration: gen, positionMs: posMs, durationMs: durMs)
            )
            _ = await self.host.dispatchWorkspace(.updateMediaPlayback(
                tabId: self.tabId,
                paneId: self.paneId,
                positionMs: posMs,
                isPlaying: state.phase == .playing
            ))
        }
    }

    private func reportRuntimeError(_ error: Error) {
        let gen = currentSnapshot?.mediaGeneration ?? 1
        let stageErr = MediaStageError(
            kind: .unavailable,
            message: error.localizedDescription,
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
        comicStageView?.removeFromSuperview()
        comicStageView = nil
    }

    @discardableResult
    private func teardownLocalBackend() async -> String? {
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

        var backendAcknowledged = true
        if let backend = videoBackend {
            let result = await backend.waitUntilClosed()
            backendAcknowledged = result.acknowledged
            if !result.acknowledged && firstError == nil {
                firstError = "Video backend did not acknowledge close (drained=\(result.result.drained), firstError=\(String(describing: result.result.firstError)))"
            }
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
        videoBackend = nil
        videoBridge = nil

        // Never await Rust session.close() behind an unacknowledged backend close (matches MediaModel.swift).
        if backendAcknowledged, let session = mediaSession {
            do { _ = try await session.close() }
            catch { if firstError == nil { firstError = error.localizedDescription } }
        }
        mediaSession = nil
        if backendAcknowledged, let libMedia = libraryMedia {
            do { _ = try await libMedia.close() }
            catch { if firstError == nil { firstError = error.localizedDescription } }
        }
        libraryMedia = nil

        return firstError
    }

    // MARK: - Button Actions

    @objc private func handleStageTapped() {
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.focusPane(tabId: tabId, paneId: paneId))
            _ = await host.dispatchWorkspace(.activateAudioPane(tabId: tabId, paneId: paneId))
        }
    }

    @objc private func handlePinTapped() {
        let next = !isPinned
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setPlayerPinned(tabId: tabId, paneId: paneId, pinned: next))
        }
    }

    @objc private func handleMaximizeTapped() {
        Task { @MainActor in
            if isMaximized {
                _ = await host.dispatchWorkspace(.restoreMaximizedPane(tabId: tabId))
            } else {
                _ = await host.dispatchWorkspace(.maximizePane(tabId: tabId, paneId: paneId))
            }
        }
    }

    @objc private func handlePlayPause() { performTogglePlayPause() }
    @objc private func handlePrevWork() { performNavigatePrevWork() }
    @objc private func handleNextWork() { performNavigateNextWork() }
    @objc private func handlePrevItem() { performNavigatePrevItem() }
    @objc private func handleNextItem() { performNavigateNextItem() }

    @objc private func handleSeekCommitted() {
        let targetMs = UInt64(max(0, seekSlider.value))
        Task { @MainActor in
            _ = await host.dispatchMediaStage(paneId: paneId, .seek(targetMs: targetMs))
            _ = try? mediaSession?.command(command: .seek(positionUs: targetMs * 1_000))
        }
    }

    @objc private func handleMuteTapped() {
        let nextMuted = !(currentSnapshot?.userMuted ?? effectiveMuted)
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setMediaUserMuted(tabId: tabId, paneId: paneId, muted: nextMuted))
            _ = await host.dispatchMediaStage(paneId: paneId, .setUserMuted(muted: nextMuted))
        }
    }

    @objc private func handleVolumeChanged() {
        let vol = volumeSlider.value
        Task { @MainActor in
            _ = await host.dispatchWorkspace(.setMediaVolume(tabId: tabId, paneId: paneId, volume: vol))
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
