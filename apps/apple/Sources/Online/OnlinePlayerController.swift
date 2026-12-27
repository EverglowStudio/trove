import UIKit
import AVFAudio
import AVFoundation
import AVKit
import TroveFfiApple

@MainActor
final class OnlinePlayerController: UIViewController {
    let playback: TroveOnlinePlayback
    let browser: TroveMediaBrowser
    private let session: TroveMediaSession
    private(set) var backend: NativeVideoBackend?
    private var audio = NativeVideoBackend.FullScreenAudio()
    private var floating: MediaPictureInPicture?
    private var image: AppleImagePipeline?
    private let surface = VideoSurface.SurfaceView()
    #if os(tvOS)
    private weak var matchedWindow: UIWindow?
    private var previousCriteria: AVDisplayCriteria?
    private var appliedCriteria: AVDisplayCriteria?
    #endif
    private var opening: Task<Void, Never>?
    private var states: Task<Void, Never>?
    private var restoringComments: Task<Void, Never>?
    private var closing: Task<Void, Never>?
    private let controls = UIStackView()
    private var videoControls: [UIButton] = []
    private let caption = UILabel()
    private let playButton = UIButton(type: .system)

    init(playback: TroveOnlinePlayback, browser: TroveMediaBrowser) {
        self.playback = playback
        self.browser = browser
        session = playback.media()
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { nil }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .black
        view.accessibilityIdentifier = "trove.media.player"
        view.tintColor = .white
        caption.textColor = .white
        caption.text = playback.title()
        caption.textAlignment = .center
        caption.font = .preferredFont(forTextStyle: .footnote)
        caption.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(caption)
        controls.axis = .horizontal
        controls.distribution = .fillEqually
        controls.spacing = 8
        controls.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(controls)
        control("Close", "xmark", #selector(finish))
        control("Previous", "backward.end.fill", #selector(previousEntry))
        #if os(tvOS)
        videoControl("Back 10 seconds", "gobackward.10", #selector(back))
        #endif
        videoControl("Pause", "pause.fill", #selector(toggle), playButton)
        #if os(tvOS)
        videoControl("Forward 10 seconds", "goforward.10", #selector(forward))
        #endif
        control("Next", "forward.end.fill", #selector(nextEntry))
        control("Options", "ellipsis.circle", #selector(options))
        NSLayoutConstraint.activate([
            controls.leadingAnchor.constraint(equalTo: view.safeAreaLayoutGuide.leadingAnchor, constant: 12),
            controls.trailingAnchor.constraint(equalTo: view.safeAreaLayoutGuide.trailingAnchor, constant: -12),
            controls.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -8),
            controls.heightAnchor.constraint(greaterThanOrEqualToConstant: 48),
            caption.centerXAnchor.constraint(equalTo: view.centerXAnchor),
            caption.widthAnchor.constraint(lessThanOrEqualTo: controls.widthAnchor),
            caption.bottomAnchor.constraint(equalTo: controls.topAnchor, constant: -12),
        ])
        NotificationCenter.default.addObserver(self, selector: #selector(resignActive),
            name: UIApplication.willResignActiveNotification, object: nil)
        NotificationCenter.default.addObserver(self, selector: #selector(pause),
            name: AVAudioSession.interruptionNotification, object: nil)
    }

    private func videoControl(_ name: String, _ icon: String, _ action: Selector,
                              _ button: UIButton = UIButton(type: .system)) {
        videoControls.append(button)
        control(name, icon, action, button)
    }

    private func control(_ name: String, _ icon: String, _ action: Selector, _ button: UIButton = UIButton(type: .system)) {
        button.accessibilityLabel = name
        button.setImage(UIImage(systemName: icon), for: .normal)
        button.addTarget(self, action: action, for: .primaryActionTriggered)
        controls.addArrangedSubview(button)
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        guard opening == nil, closing == nil else { return }
        opening = Task { @MainActor [weak self] in
            guard let self, closing == nil else { return }
            do {
                let hint = MediaFileHint(name: playback.title(), mediaType: nil, platformKind: nil)
                let kind = try await session.selectReader(hint: hint, explicitVideo: nil)
                guard closing == nil else { return }
                if kind == .image {
                    await audio.setActive(false)
                    guard closing == nil else { return }
                    let pipeline = try AppleImagePipeline(media: session)
                    image = pipeline
                    view.insertSubview(pipeline.imageView, at: 0)
                    pipeline.imageView.frame = view.bounds
                    for button in videoControls { button.isHidden = true }
                    try await pipeline.setView(viewport)
                    return
                }
                #if os(tvOS)
                if #available(tvOS 17, *) { await matchDisplay() }
                guard closing == nil else { return }
                #endif
                surface.frame = view.bounds
                surface.autoresizingMask = [.flexibleWidth, .flexibleHeight]
                view.insertSubview(surface, at: 0)
                let video = try await NativeVideoBackend.open(playback: playback, surface: surface) { [weak self] _ in
                    self?.caption.text = "Playback stopped"
                    self?.finish()
                }
                guard closing == nil else { try await video.close().requireSuccess(); return }
                backend = video
                await audio.setActive(true)
                guard closing == nil, await video.setAudio(muted: false, volume: 1), closing == nil else { return }
                video.mount()
                observe()
                restoringComments = Task { @MainActor [weak self, browser, playback] in
                    guard browser.canMatchComments(playback: playback),
                          let added = try? await browser.restoreComments(playback: playback),
                          added > 0, !Task.isCancelled, let self, self.closing == nil else { return }
                    try? await self.backend?.refreshComments()
                }
            } catch {
                guard closing == nil else { return }
                #if os(tvOS)
                restoreDisplay()
                #endif
                caption.text = "Unable to open this version"
                try? await image?.close()
                _ = try? await session.close()
                await audio.setActive(false)
            }
        }
    }

    private var viewport: ImageViewport {
        let (width, height, _) = view.pixelDimensions
        return ImageViewport(width: min(4096, width), height: min(4096, height), zoom: 1,
                             centerX: 0.5, centerY: 0.5)
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        if let image, closing == nil, image.imageView.frame != view.bounds {
            image.imageView.frame = view.bounds
            let request = try? image.requestView(viewport)
            Task { _ = await request?.result }
        }
    }

    private func observe() {
        let stream = session.states()
        states = Task { @MainActor [weak self] in
            do {
                for try await state in stream {
                    guard let self, !Task.isCancelled, closing == nil else { break }
                    let playing = state.desired.intent == .playing
                    floating?.update(positionUs: state.observedPositionUs, durationUs: state.capabilities?.durationUs, playing: playing)
                    playButton.setImage(UIImage(systemName: playing ? "pause.fill" : "play.fill"), for: .normal)
                    playButton.accessibilityLabel = playing ? "Pause" : "Play"
                    let seconds = (state.observedPositionUs ?? 0) / 1_000_000
                    let label = "\(playback.title())   \(seconds / 60):\(String(format: "%02d", Int(seconds % 60)))"
                    if caption.text != label { caption.text = label }
                    if state.error != nil { caption.text = "Unable to continue playback" }
                    if state.phase == .ended {
                        if floating?.active == true { _ = try? await playback.checkpoint() }
                        else { closeAndMove(true) }
                        break
                    }
                }
            } catch { self?.caption.text = "Playback interrupted" }
            try? await stream.close()
        }
    }

    @objc private func finish() { closeAndMove(nil) }

    @objc private func toggleFloating() {
        if let floating { floating.stop(); return }
        guard let backend, closing == nil else { return }
        do {
            let layer = try backend.pictureLayer()
            guard let pip = MediaPictureInPicture(layer: layer, play: { [weak self] play in
                guard let self else { return }
                if play { try? self.backend?.command(.play) }
                else { self.pause() }
            }, skip: { [weak self] seconds in self?.jump(seconds) }, end: { [weak self] failed in
                guard let self else { return }
                self.floating = nil
                do { try self.backend?.setPictureInPicture(false) }
                catch { self.finish(); return }
                if UIApplication.shared.applicationState == .background { self.pause() }
                if failed { self.message("Picture in Picture could not start") }
            }) else { message("Picture in Picture unavailable"); return }
            try backend.setPictureInPicture(true)
            floating = pip
            let state = session.snapshot()
            pip.update(positionUs: state.observedPositionUs, durationUs: state.capabilities?.durationUs,
                       playing: state.desired.intent == .playing)
            pip.start(on: surface.layer)
        } catch { message("Picture in Picture unavailable") }
    }

    @objc private func resignActive() {
        if floating?.active == true { Task { _ = try? await playback.checkpoint() } }
        else { pause() }
    }
    @objc private func previousEntry() { closeAndMove(false) }
    @objc private func nextEntry() { closeAndMove(true) }

    private func closeAndMove(_ direction: Bool?) {
        guard closing == nil else { return }
        #if os(tvOS)
        restoreDisplay()
        #endif
        floating?.close()
        floating = nil
        backend?.stopDrawing()
        restoringComments?.cancel()
        states?.cancel()
        closing = Task { @MainActor [self] in
            _ = try? await playback.checkpoint()
            var drained = true
            do { try await image?.close() } catch { drained = false }
            do {
                if let backend { try await backend.close().requireSuccess() }
                else { try await session.close().requireSuccess() }
            } catch { drained = false }
            await opening?.value
            await states?.value
            backend = nil
            guard let host = presentingViewController, let direction, drained else {
                await audio.setActive(false)
                if presentingViewController != nil { dismiss(animated: true) }
                return
            }
            let device = UIDevice.current.identifierForVendor?.uuidString ?? "local"
            do {
                guard let next = try await browser.adjacent(current: playback, forward: direction, device: device) else {
                    await audio.setActive(false)
                    dismiss(animated: true)
                    return
                }
                // Hold focus through the transition so the pane cannot leak audio between episodes.
                dismiss(animated: false) { [weak host, browser, audio] in
                    guard let host, host.viewIfLoaded?.window != nil else {
                        Task {
                            _ = try? await next.media().close()
                            await audio.setActive(false)
                        }
                        return
                    }
                    let controller = OnlinePlayerController(playback: next, browser: browser)
                    controller.audio = audio
                    controller.modalPresentationStyle = .fullScreen
                    host.present(controller, animated: false)
                }
            } catch {
                await audio.setActive(false)
                dismiss(animated: true) { [weak host] in
                    let panel = UIAlertController(title: "Cannot open the selected item", message: nil, preferredStyle: .alert)
                    panel.addAction(UIAlertAction(title: "OK", style: .cancel))
                    host?.present(panel, animated: true)
                }
            }
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        if isBeingDismissed || presentingViewController == nil { finish() }
    }

    @objc private func pause() {
        guard closing == nil, image == nil else { return }
        try? backend?.command(.pause)
        Task { _ = try? await playback.checkpoint() }
    }
    @objc private func toggle() {
        if session.snapshot().desired.intent == .playing { pause() }
        else { try? backend?.command(.play) }
    }
    @objc private func back() { jump(-10) }
    @objc private func forward() { jump(10) }
    private func jump(_ seconds: Int64) {
        let state = session.snapshot()
        let target = max(0, Int64(clamping: state.observedPositionUs ?? 0) + seconds * 1_000_000)
        let bounded = min(state.capabilities?.durationUs ?? UInt64.max, UInt64(target))
        try? backend?.command(.seek(positionUs: bounded))
    }

    #if os(tvOS)
    @available(tvOS 17, *)
    private func matchDisplay() async {
        guard let window = view.window, window.avDisplayManager.isDisplayCriteriaMatchingEnabled,
              let candidate = try? await session.displayCriteria(),
              closing == nil, view.window === window,
              let address = candidate.retainedFormatDescription(),
              let raw = UnsafeRawPointer(bitPattern: UInt(address)) else { return }
        let format = Unmanaged<CMFormatDescription>.fromOpaque(raw).takeRetainedValue()
        let manager = window.avDisplayManager
        matchedWindow = window
        previousCriteria = manager.preferredDisplayCriteria
        manager.preferredDisplayCriteria = AVDisplayCriteria(refreshRate: candidate.refreshRate(),
                                                             formatDescription: format)
        appliedCriteria = manager.preferredDisplayCriteria
    }

    private func restoreDisplay() {
        if let manager = matchedWindow?.avDisplayManager, let appliedCriteria,
           manager.preferredDisplayCriteria === appliedCriteria {
            manager.preferredDisplayCriteria = previousCriteria
        }
        matchedWindow = nil
        appliedCriteria = nil
        previousCriteria = nil
    }

    override func pressesBegan(_ presses: Set<UIPress>, with event: UIPressesEvent?) {
        if presses.contains(where: { $0.type == .menu }) { finish(); return }
        if image == nil, presses.contains(where: { $0.type == .playPause }) { toggle(); return }
        super.pressesBegan(presses, with: event)
    }
    #else
    private var transfer: TroveOfflineDownload?
    @objc private func download() {
        if let transfer { transfer.cancel(); return }
        Task { @MainActor [self] in
            do {
                let task = try playback.downloadOffline(title: playback.title())
                transfer = task
                defer { transfer = nil }
                _ = try await task.wait()
                message("Available offline")
            } catch { message("Download did not finish") }
        }
    }
    #endif

    private func updateComments(_ change: @escaping @MainActor () async throws -> Void) {
        Task { @MainActor [weak self] in
            guard let self, let backend, closing == nil else { return }
            do {
                try await change()
                try await backend.refreshComments()
            } catch { message("Could not apply the selected comments") }
        }
    }

    @objc private func comments() {
        let allowed = browser.canMatchComments(playback: playback)
        let hint = allowed ? "Choose a source or adjust this episode." : "Source matching is unavailable for this library. Local filters still apply."
        let panel = UIAlertController(title: "Comments", message: hint, preferredStyle: .alert)
        panel.addTextField { $0.text = self.playback.title() }
        panel.addTextField { $0.placeholder = "Offset in milliseconds" }
        panel.addTextField { $0.placeholder = "Blocked words, separated by commas" }
        let available = browser.snapshot().plugins.filter { allowed && $0.capabilities.contains("lookupDanmaku") }
        let providers = available.filter { $0.capabilities.contains("catalog") }
        if !providers.isEmpty && providers.count <= 16 {
            let names = providers.map(\.name).joined(separator: ", ")
            panel.addAction(UIAlertAction(title: "Match title with \(names)", style: .default) { [weak self, weak panel] _ in
                guard let self, let query = panel?.textFields?.first?.text else { return }
                updateComments { [weak self, browser, playback] in
                    let added = try await browser.matchComments(providers: providers.map(\.key),
                                                                title: query, playback: playback)
                    if added == 0 { self?.message("No new exact matches. Choose a source to search manually.") }
                }
            })
        }
        for plugin in providers {
            panel.addAction(UIAlertAction(title: "Search \(plugin.name)", style: .default) { [weak self, weak panel] _ in
                guard let self, let fields = panel?.textFields, let query = fields[0].text else { return }
                let offset = Int64(fields[1].text ?? "") ?? 0
                Task {
                    do {
                        let matches = try await browser.commentMatches(id: plugin.key, title: query, playback: playback)
                        chooseComments(matches, offset: offset)
                    } catch { message("Comment search failed") }
                }
            })
        }
        for plugin in available where !plugin.capabilities.contains("catalog") {
            panel.addAction(UIAlertAction(title: "Episode ID for \(plugin.name)…", style: .default) { [weak self, weak panel] _ in
                guard let self else { return }
                let offset = Int64(panel?.textFields?[1].text ?? "") ?? 0
                self.askForCommentKey(plugin, offset: offset)
            })
        }
        panel.addAction(UIAlertAction(title: "Adjust sidecar timing", style: .default) { [weak self, weak panel] _ in
            guard let self, let value = panel?.textFields?[1].text, let offset = Int64(value) else { return }
            updateComments { [playback] in try await playback.offsetSidecar(offsetMs: offset) }
        })
        for hide in [false, true] {
            panel.addAction(UIAlertAction(title: hide ? "Hide all" : "Show and apply filter", style: .default) { [weak self, weak panel] _ in
                guard let self else { return }
                let words = (panel?.textFields?[2].text ?? "").split(separator: ",").map {
                    $0.trimmingCharacters(in: .whitespacesAndNewlines)
                }.filter { !$0.isEmpty }
                updateComments { [playback] in try await playback.filterComments(blockedWords: words, hidden: hide) }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func askForCommentKey(_ plugin: MediaPluginInfo, offset: Int64) {
        let panel = UIAlertController(title: plugin.name, message: "Enter this provider’s episode ID.", preferredStyle: .alert)
        panel.addTextField { field in
            field.placeholder = "Episode ID"
            field.autocapitalizationType = .none
            field.autocorrectionType = .no
        }
        panel.addAction(UIAlertAction(title: "Review", style: .default) { [weak self, weak panel] _ in
            guard let self, let key = panel?.textFields?.first?.text else { return }
            Task {
                do {
                    let page = try await browser.commentMatches(id: plugin.key, title: key, playback: playback)
                    chooseComments(page, offset: offset)
                } catch { message("Check the episode ID") }
            }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func chooseComments(_ page: TroveCommentPage, offset: Int64) {
        guard closing == nil else { return }
        let matches = page.items()
        let panel = UIAlertController(title: matches.isEmpty ? "No matches on this page" : "Merge comments from",
                                      message: "This device will remember your choice for this file version and account.", preferredStyle: .alert)
        if page.hasMore() {
            panel.addAction(UIAlertAction(title: "Next page", style: .default) { [weak self] _ in
                guard let self else { return }
                Task {
                    do { chooseComments(try await page.nextPage(), offset: offset) }
                    catch { message("Could not load more matches") }
                }
            })
        }
        for match in matches {
            panel.addAction(UIAlertAction(title: match.title(), style: .default) { [weak self] _ in
                guard let self else { return }
                updateComments { [playback] in try await playback.mergeComments(selected: match, offsetMs: offset) }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    @objc private func metadata() {
        let sources = browser.snapshot().plugins.filter { !MetadataInput.available(for: $0).isEmpty }
        let titleSources = sources.filter { MetadataInput.available(for: $0).contains(.title) }
        let panel = UIAlertController(title: "Find metadata", message: nil, preferredStyle: .alert)
        if !titleSources.isEmpty {
            panel.addTextField { $0.text = self.playback.title() }
        }
        panel.addAction(UIAlertAction(title: "Fields and sources", style: .default) { [weak self] _ in
            self?.showMetadataFields()
        })
        panel.addAction(UIAlertAction(title: "Library priorities", style: .default) { [weak self] _ in
            self?.showMetadataPriorities()
        })
        #if !os(tvOS)
        panel.addAction(UIAlertAction(title: "Choose NFO file", style: .default) { [weak self] _ in
            self?.chooseMetadataFile()
        })
        #endif
        if !titleSources.isEmpty {
            panel.addAction(UIAlertAction(title: "Search preferred sources", style: .default) { [weak self, weak panel] _ in
                guard let title = panel?.lookupValues.first, !title.isEmpty else {
                    self?.message("Enter a title")
                    return
                }
                self?.confirmPreferredSearch(title, sources: titleSources)
            })
        }
        for plugin in sources {
            panel.addAction(UIAlertAction(title: plugin.name, style: .default) { [weak self, weak panel] _ in
                self?.searchByKey(plugin, title: panel?.lookupValues.first ?? "")
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    @objc private func options() {
        let panel = UIAlertController(title: playback.title(), message: nil, preferredStyle: .alert)
        @MainActor func item(_ name: String, _ action: @escaping @MainActor (OnlinePlayerController) -> Void) {
            panel.addAction(UIAlertAction(title: name, style: .default) { [weak self] _ in
                if let self, self.closing == nil { action(self) }
            })
        }
        if backend != nil {
            #if !os(tvOS)
            item("Back 10 seconds") { $0.back() }
            item("Forward 10 seconds") { $0.forward() }
            #endif
            item("Playback speed and tracks") { $0.trackControls() }
            item("Comments") { $0.comments() }
            if #available(iOS 17, tvOS 17, macCatalyst 17, *),
               AVPictureInPictureController.isPictureInPictureSupported() {
                item("Picture in Picture") { $0.toggleFloating() }
            }
            item("Playback details") { $0.showRenderReport() }
        }
        if !playback.isFiled() {
            item("Metadata") { $0.metadata() }
            #if !os(tvOS)
            item(transfer == nil ? "Download" : "Cancel download") { $0.download() }
            #endif
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func trackControls() {
        let state = session.snapshot()
        let panel = UIAlertController(title: "Playback speed and tracks", message: nil, preferredStyle: .alert)
        @MainActor func command(_ name: String, _ command: MediaCommand) {
            panel.addAction(UIAlertAction(title: name, style: .default) { [weak self] _ in
                guard let self, self.closing == nil else { return }
                do { try self.backend?.command(command) }
                catch { self.message("This setting is unavailable") }
            })
        }
        for rate in [0.5, 1, 1.25, 1.5, 2] {
            command((state.desired.rate == rate ? "✓ " : "") + "\(rate)×", .setRate(rate: rate))
        }
        for track in state.capabilities?.tracks ?? [] {
            let name = track.kind == .audio ? "Audio" : "Subtitle"
            let current = track.kind == .audio ? state.observedAudioTrack : state.observedSubtitleTrack
            command((track.id == current ? "✓ " : "") + "\(name) · \(track.label)",
                    .selectTrack(kind: track.kind, id: track.id))
        }
        command("Subtitles off", .selectTrack(kind: .subtitle, id: nil))
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func showRenderReport() {
        guard let report = backend?.renderReport() else { return }
        var lines = [
            "Hardware frames  \(report.hardwareFrames)",
            "Software frames  \(report.softwareFrames)",
            "HDR input  \(report.hdrInputFrames)",
            "Extended linear output  \(report.extendedLinearFrames)",
            "Mapped to SDR  \(report.sdrTonemapFrames)",
            "PCM channels  \(report.outputChannels)"
        ]
        if let profile = report.dolbyVisionProfile {
            lines.append("Source Dolby Vision profile  \(profile)")
        }
        let panel = UIAlertController(title: "Renderer", message: lines.joined(separator: "\n"), preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "OK", style: .cancel))
        present(panel, animated: true)
    }

    func message(_ title: String) {
        guard closing == nil else { return }
        let panel = UIAlertController(title: title, message: nil, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "OK", style: .cancel))
        present(panel, animated: true)
    }
}
