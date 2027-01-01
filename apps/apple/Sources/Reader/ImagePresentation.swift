import Combine
import QuartzCore
import TroveFfiApple
import UIKit

/// UI lifetime and platform clock only. All image plans and frames come from Rust.
@MainActor
final class ImagePresentation: ObservableObject {
    let pipeline: AppleImagePipeline
    @Published private(set) var state: ImageState
    private let updates: UniFfiStream<ImageState>
    private var reader: Task<Void, Never>?
    private var displayLink: CADisplayLink?
    private var closing: Task<Void, Error>?
    private var retired = false
    private var streamError: Error?
    private let report: (Error) -> Void
    private var clockTarget: ImageClockTarget?

    init(
        media: TroveMediaSession,
        adjacentSource: (any AdjacentImageSource)? = nil,
        clock: Bool = true,
        report: @escaping (Error) -> Void
    ) throws {
        let pipeline = try AppleImagePipeline(media: media, adjacentSource: adjacentSource)
        self.pipeline = pipeline
        state = pipeline.snapshot()
        let updates = pipeline.image.states()
        self.updates = updates
        self.report = report
        reader = Task { [weak self, updates] in
            do { for try await state in updates { self?.state = state } }
            catch { self?.streamError = error; self?.report(error) }
        }
        if clock {
            let target = ImageClockTarget(owner: self)
            clockTarget = target
            let link = CADisplayLink(target: target, selector: #selector(ImageClockTarget.tick(_:)))
            displayLink = link
            link.add(to: .main, forMode: .common)
        }
    }

    // The observation stream may still contain the previous layout.
    fileprivate var viewport: ImageViewport? { pipeline.snapshot().viewport }

    func resize(_ size: CGSize, scale: CGFloat) {
        guard !retired, size.width > 0, size.height > 0 else { return }
        let previous = viewport
        let width = UInt32(max(1, min(4096, (size.width * scale).rounded())))
        let height = UInt32(max(1, min(4096, (size.height * scale).rounded())))
        if previous?.width == width && previous?.height == height { return }
        setView(ImageViewport(width: width, height: height, zoom: previous?.zoom ?? 1,
            centerX: previous?.centerX ?? 0.5, centerY: previous?.centerY ?? 0.5))
    }
    private func setView(_ view: ImageViewport) {
        guard !retired else { return }
        let work: Task<Void, Error>
        do { work = try pipeline.requestView(view) }
        catch { reportOperation(error); return }
        Task { do { try await work.value } catch { reportOperation(error) } }
    }
    func zoom(_ zoom: Double, centerX: Double? = nil, centerY: Double? = nil, maximum: Double = 8) {
        guard !retired, let view = viewport else { return }
        setView(ImageViewport(width: view.width, height: view.height, zoom: max(1, min(maximum, zoom)),
            centerX: max(0, min(1, centerX ?? view.centerX)), centerY: max(0, min(1, centerY ?? view.centerY))))
    }
    func animate(_ enabled: Bool) {
        do { try pipeline.setAnimating(enabled) } catch { reportOperation(error) }
    }
    fileprivate func tick(_ timestamp: CFTimeInterval) {
        guard !retired, state.animating else { return }
        Task { do { try await pipeline.tick(timestamp: timestamp) } catch { reportOperation(error) } }
    }
    private func reportOperation(_ error: Error) {
        if let error = error as? MediaError {
            switch error { case .Cancelled, .Stale, .Closed: return; default: break }
        }
        report(error)
    }
    func beginClose() {
        guard !retired else { return }
        retired = true
        pipeline.imageView.isHidden = true
        displayLink?.invalidate(); displayLink = nil; clockTarget = nil
        pipeline.image.beginClose()
    }
    func close() async throws {
        if let closing { return try await closing.value }
        beginClose()
        let task = Task { @MainActor in
            var failure: Error?
            do { try await self.pipeline.close() } catch { failure = error }
            await self.reader?.value
            do { try await self.updates.close() } catch { failure = failure ?? error }
            self.reader = nil
            self.state = self.pipeline.snapshot()
            if let failure = failure ?? self.streamError { throw failure }
        }
        closing = task
        try await task.value
    }
}

@MainActor
private final class ImageClockTarget: NSObject {
    weak var owner: ImagePresentation?
    init(owner: ImagePresentation) { self.owner = owner }
    @objc func tick(_ link: CADisplayLink) { owner?.tick(link.timestamp) }
}

@MainActor
final class ImageStageView: UIView, UIGestureRecognizerDelegate {
    let presentation: ImagePresentation
    private let zoomLabel: ((String) -> Void)?
    private var observation: AnyCancellable?
    // Rust never upscales Fit. UIKit may fill the window or center the same 1x raster.
    private var fillsWindow = true
    var isFitting: Bool { fillsWindow && presentation.viewport?.zoom == 1 }
    private static let maximumZoom = 64.0

    init(presentation: ImagePresentation, zoomLabel: ((String) -> Void)? = nil) {
        self.presentation = presentation
        self.zoomLabel = zoomLabel
        super.init(frame: .zero)
        clipsToBounds = true
        backgroundColor = .secondarySystemBackground
        accessibilityIdentifier = "trove.image-surface"
        addSubview(presentation.pipeline.imageView)
        addGestureRecognizer(UIPinchGestureRecognizer(target: self, action: #selector(pinch(_:))))
        let pan = UIPanGestureRecognizer(target: self, action: #selector(pan(_:)))
        pan.delegate = self; addGestureRecognizer(pan)
        if zoomLabel == nil {
            let reset = UITapGestureRecognizer(target: self, action: #selector(fit))
            reset.numberOfTapsRequired = 2; addGestureRecognizer(reset)
        } else {
            observation = presentation.$state.sink { [weak self] _ in self?.updateDisplay() }
        }
    }
    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }
    private var displayScale: CGFloat { window?.screen.scale ?? traitCollection.displayScale }
    override func layoutSubviews() {
        super.layoutSubviews()
        presentation.resize(bounds.size, scale: displayScale)
        updateDisplay()
    }

    // Reciprocal of Weft's oriented source scale at zoom 1, using its capped pixel viewport.
    private func actualZoom(_ view: ImageViewport, _ metadata: ImageMetadata) -> Double {
        max(1, Double(metadata.width) / Double(view.width), Double(metadata.height) / Double(view.height))
    }

    func actualSize() {
        let state = presentation.pipeline.snapshot()
        guard let view = state.viewport, let metadata = state.metadata, state.canAdjustView,
              state.derivative == nil, presentation.pipeline.imageView.image != nil else { return }
        let target = actualZoom(view, metadata)
        guard target <= Self.maximumZoom else { return }
        fillsWindow = false
        presentation.zoom(target, maximum: Self.maximumZoom)
        updateDisplay()
    }

    func zoomBy(_ factor: Double) {
        let state = presentation.pipeline.snapshot()
        guard let view = state.viewport, factor.isFinite, factor > 0, factor != 1 else { return }
        if zoomLabel != nil && presentation.pipeline.imageView.image == nil { return }
        guard zoomLabel != nil, let metadata = state.metadata else {
            presentation.zoom(view.zoom * factor)
            return
        }
        let actual = actualZoom(view, metadata)
        var current = view.zoom
        if fillsWindow && view.zoom == 1 {
            let fit = min(Double(bounds.width * displayScale) / Double(metadata.width),
                          Double(bounds.height * displayScale) / Double(metadata.height))
            current = fit * actual
            // A capped Rust output cannot cover a larger fitted surface at 1:1.
            if factor > 1 && (current >= Self.maximumZoom ||
                (Double(metadata.width) * fit).rounded() > Double(view.width) ||
                (Double(metadata.height) * fit).rounded() > Double(view.height)) { return }
        }
        let target = max(1, min(Self.maximumZoom, current * factor))
        if target == 1 && actual > 1 {
            fit()
            return
        }
        fillsWindow = false
        presentation.zoom(target, maximum: Self.maximumZoom)
        updateDisplay()
    }

    private func updateDisplay() {
        let image = presentation.pipeline.imageView
        guard let zoomLabel else { image.frame = bounds; return }
        let state = presentation.pipeline.snapshot()
        let fitting = fillsWindow && (state.viewport?.zoom ?? 1) == 1
        guard let view = state.viewport, !fitting, let metadata = state.metadata,
              displayScale > 0 else {
            image.frame = bounds
            zoomLabel(fitting ? "Fit" : "—")
            return
        }
        let scale = view.zoom / actualZoom(view, metadata)
        let width = min(Double(view.width), (Double(metadata.width) * scale).rounded())
        let height = min(Double(view.height), (Double(metadata.height) * scale).rounded())
        let pixels = CGSize(width: max(1, width), height: max(1, height))
        let x = (bounds.midX * displayScale - pixels.width / 2).rounded()
        let y = (bounds.midY * displayScale - pixels.height / 2).rounded()
        image.frame = CGRect(x: x / displayScale, y: y / displayScale,
                             width: pixels.width / displayScale, height: pixels.height / displayScale)
        let percent = Int((scale * 100).rounded())
        if percent == 100 && scale != 1 {
            zoomLabel(scale < 1 ? "<100%" : ">100%")
            return
        }
        if scale == 1 {
            // A previous crop can have the same output dimensions as the new one.
            let whole = metadata.width <= view.width && metadata.height <= view.height
            guard whole || state.submitted?.generation == state.generation,
                  let raster = image.image?.cgImage,
                  raster.width == Int(pixels.width), raster.height == Int(pixels.height),
                  state.derivative == nil, state.canAdjustView else {
                zoomLabel("—")
                return
            }
        }
        zoomLabel("\(percent)%")
    }

    override func gestureRecognizerShouldBegin(_ gestureRecognizer: UIGestureRecognizer) -> Bool {
        if gestureRecognizer is UIPanGestureRecognizer { return (presentation.viewport?.zoom ?? 1) > 1 }
        return true
    }
    @objc private func pinch(_ gesture: UIPinchGestureRecognizer) {
        zoomBy(Double(gesture.scale))
        gesture.scale = 1
    }
    @objc private func pan(_ gesture: UIPanGestureRecognizer) {
        guard let view = presentation.viewport, view.zoom > 1 else { return }
        let delta = gesture.translation(in: self)
        var width = Double(bounds.width) * view.zoom
        var height = Double(bounds.height) * view.zoom
        if zoomLabel != nil, let metadata = presentation.pipeline.snapshot().metadata, displayScale > 0 {
            let points = view.zoom / actualZoom(view, metadata) / Double(displayScale)
            width = Double(metadata.width) * points
            height = Double(metadata.height) * points
        }
        presentation.zoom(view.zoom, centerX: view.centerX - Double(delta.x) / max(1, width),
            centerY: view.centerY - Double(delta.y) / max(1, height), maximum: view.zoom)
        gesture.setTranslation(.zero, in: self)
    }
    @objc func fit() {
        fillsWindow = true
        presentation.zoom(1, centerX: 0.5, centerY: 0.5)
        updateDisplay()
    }
}

/// Pure UIKit controls hosting `ImageStageView` and image metadata/zoom/animation controls.
@MainActor
final class ImageReaderView: UIView {
    let presentation: ImagePresentation
    let stageView: ImageStageView
    private var cancellables: Set<AnyCancellable> = []

    private let stack = UIStackView()
    private let phaseLabel = UILabel()
    private let dimensionsLabel = UILabel()
    private let animationButton = UIButton(type: .system)
    private let frameLabel = UILabel()
    private let zoomSlider = UISlider()
    private let zoomLabel = UILabel()
    private let fitButton = UIButton(type: .system)
    private let derivativeLabel = UILabel()
    private let errorLabel = UILabel()

    init(presentation: ImagePresentation, minStageHeight: CGFloat = 320) {
        self.presentation = presentation
        stageView = ImageStageView(presentation: presentation)
        super.init(frame: .zero)
        configureUI(minStageHeight: minStageHeight)
        presentation.$state
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in self?.refresh() }
            .store(in: &cancellables)
        refresh()
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    private func configureUI(minStageHeight: CGFloat) {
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

        stageView.translatesAutoresizingMaskIntoConstraints = false
        stageView.heightAnchor.constraint(greaterThanOrEqualToConstant: minStageHeight).isActive = true
        stack.addArrangedSubview(stageView)

        phaseLabel.font = .systemFont(ofSize: 12)
        phaseLabel.accessibilityIdentifier = "trove.image-phase"
        dimensionsLabel.font = .systemFont(ofSize: 12)
        dimensionsLabel.accessibilityIdentifier = "trove.image-dimensions"

        animationButton.accessibilityIdentifier = "trove.image-animation"
        animationButton.addTarget(self, action: #selector(toggleAnimation), for: .touchUpInside)

        frameLabel.font = .systemFont(ofSize: 12)
        frameLabel.accessibilityIdentifier = "trove.image-frame"

        zoomSlider.minimumValue = 1
        zoomSlider.maximumValue = 8
        zoomSlider.accessibilityLabel = "Image zoom"
        zoomSlider.accessibilityIdentifier = "trove.image-zoom"
        zoomSlider.addTarget(self, action: #selector(zoomChanged), for: .valueChanged)

        zoomLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .regular)
        fitButton.setTitle("Fit image", for: .normal)
        fitButton.accessibilityIdentifier = "trove.image-fit"
        fitButton.addTarget(self, action: #selector(fitTapped), for: .touchUpInside)

        derivativeLabel.font = .systemFont(ofSize: 12)
        derivativeLabel.numberOfLines = 0
        derivativeLabel.accessibilityIdentifier = "trove.image-derivative"

        errorLabel.font = .systemFont(ofSize: 12)
        errorLabel.textColor = .systemRed
        errorLabel.numberOfLines = 0

        for sub in [phaseLabel, dimensionsLabel, animationButton, frameLabel, zoomSlider, zoomLabel, fitButton, derivativeLabel, errorLabel] {
            stack.addArrangedSubview(sub)
        }
    }

    func refresh() {
        let state = presentation.state
        phaseLabel.text = String(describing: state.phase)
        if let metadata = state.metadata {
            dimensionsLabel.text = "\(metadata.width) × \(metadata.height)"
            dimensionsLabel.isHidden = false
            animationButton.isHidden = !state.canAnimate
            frameLabel.isHidden = !state.canAnimate
            animationButton.setTitle(state.animating ? "Pause animation" : "Play animation", for: .normal)
            frameLabel.text = "Frame \(state.frameIndex)"
        } else {
            dimensionsLabel.isHidden = true
            animationButton.isHidden = true
            frameLabel.isHidden = true
        }
        if let viewport = state.viewport, state.canAdjustView {
            zoomSlider.isHidden = false
            zoomLabel.isHidden = false
            fitButton.isHidden = false
            zoomSlider.value = Float(viewport.zoom)
            zoomLabel.text = String(format: "%.2f×", viewport.zoom)
        } else {
            zoomSlider.isHidden = true
            zoomLabel.isHidden = true
            fitButton.isHidden = true
        }
        if let derivative = state.derivative {
            derivativeLabel.text = state.canAdjustView
                ? "Preview limited to \(derivative.maxEdge) pixels. The original is unchanged."
                : "This image requires a separate preview. The original is unchanged."
            derivativeLabel.isHidden = false
        } else {
            derivativeLabel.isHidden = true
        }
        if let error = state.error {
            errorLabel.text = String(describing: error)
            errorLabel.isHidden = false
        } else {
            errorLabel.isHidden = true
        }
    }

    @objc private func toggleAnimation() { presentation.animate(!presentation.state.animating) }
    @objc private func zoomChanged() { presentation.zoom(Double(zoomSlider.value)) }
    @objc private func fitTapped() { presentation.zoom(1, centerX: 0.5, centerY: 0.5) }
}

@MainActor
final class ImageReaderViewController: UIViewController {
    let readerView: ImageReaderView

    init(presentation: ImagePresentation) {
        readerView = ImageReaderView(presentation: presentation)
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        readerView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(readerView)
        NSLayoutConstraint.activate([
            readerView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 12),
            readerView.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 12),
            readerView.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -12),
            readerView.bottomAnchor.constraint(lessThanOrEqualTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -12),
        ])
    }
}
