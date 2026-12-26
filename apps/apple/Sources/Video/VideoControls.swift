#if !TROVE_LIBERIKA
import Combine
import TroveFfiApple
import UIKit
import WeftMediaApple

/// Thin protocol driving `VideoControlsView` from any Rust-backed media stage or video session.
@MainActor
protocol VideoControlsSession: AnyObject {
    var video: MPVVideoBackend? { get }
    var state: MediaState? { get }
    var canControlVideo: Bool { get }
    var videoStateChanges: AnyPublisher<Void, Never> { get }
    func videoCommand(_ command: MediaCommand)
}

/// Pure UIKit video controls panel observing a `VideoControlsSession` for playback and track selection.
@MainActor
final class VideoControlsView: UIView {
    private let session: any VideoControlsSession
    private var cancellables: Set<AnyCancellable> = []

    let surfaceView = VideoSurface.SurfaceView()
    private let stack = UIStackView()
    private let positionLabel = UILabel()
    private let framesLabel = UILabel()
    private let rateLabel = UILabel()
    private let audioLabel = UILabel()
    private let subtitleLabel = UILabel()
    private let capabilitiesLabel = UILabel()
    private let playButton = UIButton(type: .system)
    private let pauseButton = UIButton(type: .system)
    private let seekField = UITextField()
    private let seekButton = UIButton(type: .system)
    private let rateControl = UISegmentedControl(items: ["0.5×", "1.0×", "1.5×", "2.0×", "4.0×"])
    private let audioButton = UIButton(type: .system)
    private let subtitleButton = UIButton(type: .system)
    private let rates: [Double] = [0.5, 1.0, 1.5, 2.0, 4.0]

    init(session: any VideoControlsSession) {
        self.session = session
        super.init(frame: .zero)
        configureUI()
        bindSession()
        refresh()
    }

    required init?(coder: NSCoder) {
        fatalError("init(coder:) is not supported")
    }

    private func configureUI() {
        stack.axis = .vertical
        stack.spacing = 8
        stack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: topAnchor),
            stack.leadingAnchor.constraint(equalTo: leadingAnchor),
            stack.trailingAnchor.constraint(equalTo: trailingAnchor),
            stack.bottomAnchor.constraint(equalTo: bottomAnchor),
        ])

        surfaceView.translatesAutoresizingMaskIntoConstraints = false
        surfaceView.heightAnchor.constraint(greaterThanOrEqualToConstant: 220).isActive = true
        stack.addArrangedSubview(surfaceView)

        positionLabel.font = .monospacedDigitSystemFont(ofSize: 13, weight: .regular)
        positionLabel.accessibilityIdentifier = "trove.video-position"
        framesLabel.font = .systemFont(ofSize: 12)
        framesLabel.accessibilityIdentifier = "trove.video-frames"
        rateLabel.font = .systemFont(ofSize: 12)
        rateLabel.accessibilityIdentifier = "trove.video-observed-rate"
        audioLabel.font = .systemFont(ofSize: 12)
        audioLabel.accessibilityIdentifier = "trove.video-observed-audio"
        subtitleLabel.font = .systemFont(ofSize: 12)
        subtitleLabel.accessibilityIdentifier = "trove.video-observed-subtitle"
        capabilitiesLabel.font = .systemFont(ofSize: 11)
        capabilitiesLabel.textColor = .secondaryLabel
        capabilitiesLabel.accessibilityIdentifier = "trove.video-capabilities"

        for label in [positionLabel, framesLabel, rateLabel, audioLabel, subtitleLabel, capabilitiesLabel] {
            stack.addArrangedSubview(label)
        }

        playButton.setTitle("Play", for: .normal)
        playButton.accessibilityIdentifier = "trove.video-play"
        playButton.addTarget(self, action: #selector(handlePlay), for: .touchUpInside)

        pauseButton.setTitle("Pause", for: .normal)
        pauseButton.accessibilityIdentifier = "trove.video-pause"
        pauseButton.addTarget(self, action: #selector(handlePause), for: .touchUpInside)

        let playbackRow = UIStackView(arrangedSubviews: [playButton, pauseButton])
        playbackRow.axis = .horizontal
        playbackRow.spacing = 12
        playbackRow.distribution = .fillEqually
        stack.addArrangedSubview(playbackRow)

        seekField.borderStyle = .roundedRect
        seekField.placeholder = "Seek seconds"
        seekField.text = "0"
        seekField.keyboardType = .decimalPad
        seekField.accessibilityIdentifier = "trove.video-seek-seconds"

        seekButton.setTitle("Seek", for: .normal)
        seekButton.accessibilityIdentifier = "trove.video-seek"
        seekButton.addTarget(self, action: #selector(handleSeek), for: .touchUpInside)

        let seekRow = UIStackView(arrangedSubviews: [seekField, seekButton])
        seekRow.axis = .horizontal
        seekRow.spacing = 8
        stack.addArrangedSubview(seekRow)

        rateControl.selectedSegmentIndex = 1
        rateControl.accessibilityIdentifier = "trove.video-rate"
        rateControl.addTarget(self, action: #selector(handleRateChanged), for: .valueChanged)
        stack.addArrangedSubview(rateControl)

        audioButton.setTitle("Audio: Default", for: .normal)
        audioButton.showsMenuAsPrimaryAction = true
        audioButton.accessibilityIdentifier = "trove.video-audio"

        subtitleButton.setTitle("Subtitles: Off", for: .normal)
        subtitleButton.showsMenuAsPrimaryAction = true
        subtitleButton.accessibilityIdentifier = "trove.video-subtitle"

        let trackRow = UIStackView(arrangedSubviews: [audioButton, subtitleButton])
        trackRow.axis = .horizontal
        trackRow.spacing = 12
        trackRow.distribution = .fillEqually
        stack.addArrangedSubview(trackRow)
    }

    private func bindSession() {
        session.videoStateChanges
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
    }

    func refresh() {
        let hasVideo = session.video != nil
        isHidden = !hasVideo
        surfaceView.setVideoLayer(session.video?.layer)

        let enabled = session.canControlVideo
        playButton.isEnabled = enabled
        pauseButton.isEnabled = enabled
        seekField.isEnabled = enabled
        seekButton.isEnabled = enabled
        rateControl.isEnabled = enabled
        audioButton.isEnabled = enabled
        subtitleButton.isEnabled = enabled

        if let state = session.state {
            let seconds = Double(state.observedPositionUs ?? 0) / 1_000_000.0
            positionLabel.text = String(format: "Position %.3f s", seconds)
            framesLabel.text = "Rendered frame reports \(state.presentedReports)"
            rateLabel.text = String(format: "Observed rate %.2f×", state.observedRate ?? 0)
            audioLabel.text = "Audio: \(state.observedAudioTrack ?? "none")"
            subtitleLabel.text = "Subtitles: \(state.observedSubtitleTrack ?? "off")"
            if let caps = state.capabilities {
                capabilitiesLabel.text = "\(caps.backend) · \(caps.container) · \(caps.videoCodec ?? "unknown codec")"
                capabilitiesLabel.isHidden = false
                rebuildTrackMenus(tracks: caps.tracks, desired: state.desired)
            } else {
                capabilitiesLabel.isHidden = true
            }
            if let index = rates.firstIndex(where: { abs($0 - state.desired.rate) < 0.01 }) {
                rateControl.selectedSegmentIndex = index
            }
        }
    }

    private func rebuildTrackMenus(tracks: [TrackInfo], desired: PlaybackTarget) {
        let audioTracks = tracks.filter { $0.kind == .audio }
        let audioActions: [UIAction] = [
            UIAction(title: "Default", state: desired.audioTrack == nil ? .on : .off) { [weak self] _ in
                self?.session.videoCommand(.selectTrack(kind: .audio, id: nil))
            }
        ] + audioTracks.map { track in
            UIAction(title: track.label, state: desired.audioTrack == track.id ? .on : .off) { [weak self] _ in
                self?.session.videoCommand(.selectTrack(kind: .audio, id: track.id))
            }
        }
        audioButton.menu = UIMenu(title: "Audio", children: audioActions)
        audioButton.setTitle("Audio: \(desired.audioTrack ?? "Default")", for: .normal)

        let subtitleTracks = tracks.filter { $0.kind == .subtitle }
        let subtitleActions: [UIAction] = [
            UIAction(title: "Off", state: desired.subtitleTrack == nil ? .on : .off) { [weak self] _ in
                self?.session.videoCommand(.selectTrack(kind: .subtitle, id: nil))
            }
        ] + subtitleTracks.map { track in
            UIAction(title: track.label, state: desired.subtitleTrack == track.id ? .on : .off) { [weak self] _ in
                self?.session.videoCommand(.selectTrack(kind: .subtitle, id: track.id))
            }
        }
        subtitleButton.menu = UIMenu(title: "Subtitles", children: subtitleActions)
        subtitleButton.setTitle("Subtitles: \(desired.subtitleTrack ?? "Off")", for: .normal)
    }

    @objc private func handlePlay() { session.videoCommand(.play) }
    @objc private func handlePause() { session.videoCommand(.pause) }

    @objc private func handleSeek() {
        guard let text = seekField.text,
              let seconds = Double(text),
              seconds.isFinite, seconds >= 0,
              seconds * 1_000_000 < Double(Int64.max) else { return }
        session.videoCommand(.seek(positionUs: UInt64(seconds * 1_000_000)))
    }

    @objc private func handleRateChanged() {
        let idx = rateControl.selectedSegmentIndex
        guard rates.indices.contains(idx) else { return }
        session.videoCommand(.setRate(rate: rates[idx]))
    }
}

@MainActor
final class VideoControlsViewController: UIViewController {
    let controlsView: VideoControlsView

    init(session: any VideoControlsSession) {
        controlsView = VideoControlsView(session: session)
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) {
        fatalError("init(coder:) is not supported")
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        controlsView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(controlsView)
        NSLayoutConstraint.activate([
            controlsView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 12),
            controlsView.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 12),
            controlsView.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -12),
            controlsView.bottomAnchor.constraint(lessThanOrEqualTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -12),
        ])
    }
}
#endif
