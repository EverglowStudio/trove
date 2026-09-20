import Combine
import QuartzCore
import SwiftUI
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

    init(media: TroveMediaSession, clock: Bool = true, report: @escaping (Error) -> Void) throws {
        let pipeline = try AppleImagePipeline(media: media)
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

    func resize(_ size: CGSize, scale: CGFloat) {
        guard !retired, size.width > 0, size.height > 0 else { return }
        let previous = state.viewport
        let width = UInt32(max(1, min(4096, (size.width * scale).rounded())))
        let height = UInt32(max(1, min(4096, (size.height * scale).rounded())))
        if previous?.width == width && previous?.height == height { return }
        setView(ImageViewport(width: width, height: height, zoom: previous?.zoom ?? 1,
            centerX: previous?.centerX ?? 0.5, centerY: previous?.centerY ?? 0.5))
    }
    func setView(_ view: ImageViewport) {
        guard !retired else { return }
        Task { do { try await pipeline.setView(view) } catch { reportOperation(error) } }
    }
    func zoom(_ zoom: Double, centerX: Double? = nil, centerY: Double? = nil) {
        guard let view = state.viewport else { return }
        setView(ImageViewport(width: view.width, height: view.height, zoom: max(1, min(8, zoom)),
            centerX: max(0, min(1, centerX ?? view.centerX)), centerY: max(0, min(1, centerY ?? view.centerY))))
    }
    func animate(_ enabled: Bool) {
        do { try pipeline.setAnimating(enabled) } catch { reportOperation(error) }
    }
    fileprivate func tick(_ timestamp: CFTimeInterval) {
        guard !retired, state.metadata != nil, state.animating,
            state.phase != .failed, state.phase != .unsupported, state.phase != .closing, state.phase != .closed else { return }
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
    init(presentation: ImagePresentation) {
        self.presentation = presentation
        super.init(frame: .zero)
        clipsToBounds = true
        backgroundColor = .secondarySystemBackground
        addSubview(presentation.pipeline.imageView)
        addGestureRecognizer(UIPinchGestureRecognizer(target: self, action: #selector(pinch(_:))))
        let pan = UIPanGestureRecognizer(target: self, action: #selector(pan(_:)))
        pan.delegate = self; addGestureRecognizer(pan)
        let reset = UITapGestureRecognizer(target: self, action: #selector(fit))
        reset.numberOfTapsRequired = 2; addGestureRecognizer(reset)
    }
    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }
    override func layoutSubviews() {
        super.layoutSubviews()
        presentation.pipeline.imageView.frame = bounds
        presentation.resize(bounds.size, scale: window?.screen.scale ?? traitCollection.displayScale)
    }
    override func gestureRecognizerShouldBegin(_ gestureRecognizer: UIGestureRecognizer) -> Bool {
        if gestureRecognizer is UIPanGestureRecognizer { return (presentation.state.viewport?.zoom ?? 1) > 1 }
        return true
    }
    @objc private func pinch(_ gesture: UIPinchGestureRecognizer) {
        presentation.zoom((presentation.state.viewport?.zoom ?? 1) * Double(gesture.scale))
        gesture.scale = 1
    }
    @objc private func pan(_ gesture: UIPanGestureRecognizer) {
        guard let view = presentation.state.viewport, view.zoom > 1 else { return }
        let delta = gesture.translation(in: self)
        presentation.zoom(view.zoom, centerX: view.centerX - Double(delta.x) / max(1, Double(bounds.width) * view.zoom),
            centerY: view.centerY - Double(delta.y) / max(1, Double(bounds.height) * view.zoom))
        gesture.setTranslation(.zero, in: self)
    }
    @objc private func fit() { presentation.zoom(1, centerX: 0.5, centerY: 0.5) }
}

struct ImageStage: UIViewRepresentable {
    let presentation: ImagePresentation
    func makeUIView(context: Context) -> ImageStageView { ImageStageView(presentation: presentation) }
    func updateUIView(_ view: ImageStageView, context: Context) { view.setNeedsLayout() }
}

struct ImageReaderControls: View {
    @ObservedObject var presentation: ImagePresentation
    var body: some View {
        Section("Image") {
            ImageStage(presentation: presentation).frame(height: 320).id(ObjectIdentifier(presentation))
                .accessibilityIdentifier("trove.image-surface")
            Text(String(describing: presentation.state.phase)).accessibilityIdentifier("trove.image-phase")
            if let metadata = presentation.state.metadata {
                Text("\(metadata.width) × \(metadata.height)").accessibilityIdentifier("trove.image-dimensions")
                if metadata.frameCount > 1 {
                    Button(presentation.state.animating ? "Pause animation" : "Play animation") {
                        presentation.animate(!presentation.state.animating)
                    }.accessibilityIdentifier("trove.image-animation")
                    Text("Frame \(presentation.state.frameIndex)").accessibilityIdentifier("trove.image-frame")
                }
            }
            if let view = presentation.state.viewport, presentation.state.derivative == nil {
                Slider(value: Binding(get: { presentation.state.viewport?.zoom ?? 1 }, set: { presentation.zoom($0) }), in: 1...8, step: 0.25)
                    .accessibilityLabel("Image zoom").accessibilityIdentifier("trove.image-zoom")
                Text("\(view.zoom, specifier: "%.2f")×")
                Button("Fit image") { presentation.zoom(1, centerX: 0.5, centerY: 0.5) }.accessibilityIdentifier("trove.image-fit")
            }
            if let derivative = presentation.state.derivative {
                Text("Derived preview required: \(String(describing: derivative.reason)). No derivation service is connected. The original is unchanged.")
                    .accessibilityIdentifier("trove.image-derivative")
            }
            if let error = presentation.state.error { Text(String(describing: error)).foregroundStyle(.red) }
        }
    }
}
