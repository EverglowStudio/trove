import Combine
import Foundation
import TroveFfiApple
import UIKit

/// UIKit geometry only. Rust owns source geometry, admission and view epochs.
struct LibraryImageLayout: Equatable {
    let width: UInt32
    let height: UInt32
    let scale: CGFloat

    init?(size: CGSize, scale: CGFloat) {
        guard size.width.isFinite, size.height.isFinite, scale.isFinite,
            size.width > 0, size.height > 0, scale > 0 else { return nil }
        self.scale = scale
        width = UInt32(max(1, min(4096, (min(size.width, 4096 / scale) * scale).rounded())))
        height = UInt32(max(1, min(4096, (min(size.height, 4096 / scale) * scale).rounded())))
    }

    func clip(in bounds: CGRect) -> CGRect {
        let size = CGSize(width: CGFloat(width) / scale, height: CGFloat(height) / scale)
        return CGRect(x: bounds.midX - size.width / 2, y: bounds.midY - size.height / 2,
            width: size.width, height: size.height)
    }

    func frame(_ placement: LibraryImagePlacement) -> CGRect {
        CGRect(x: CGFloat(placement.x) / scale, y: CGFloat(placement.y) / scale,
            width: CGFloat(placement.width) / scale, height: CGFloat(placement.height) / scale)
    }
}

/// One real output and its existing decoder. A close observer never owns cleanup.
@MainActor
final class LibraryImageSurface {
    let output: TroveLibraryImageOutput
    let media: TroveMediaSession
    let image: ImagePresentation
    let info: LibraryImageOutputInfo
    private(set) var prepared = false
    private(set) var retiring = false
    private let updates: UniFfiStream<MediaState>
    private var reader: Task<Void, Never>?
    private var closing: Task<Void, Error>?
    private var observerError: Error?
    private let finished: (LibraryImageSurface, [Error]) -> Void

    init(output: TroveLibraryImageOutput, report: @escaping (Error) -> Void,
         finished: @escaping (LibraryImageSurface, [Error]) -> Void) throws {
        self.output = output
        info = output.info()
        let media = output.media()
        self.media = media
        image = try ImagePresentation(media: media, clock: false, report: report)
        image.pipeline.imageView.isHidden = true
        image.pipeline.imageView.accessibilityLabel = info.kind == .preview ? "Library image preview" : "Library image detail"
        image.pipeline.imageView.contentMode = .scaleToFill
        if info.kind == .detail { image.pipeline.imageView.backgroundColor = .secondarySystemBackground }
        self.finished = finished
        let updates = media.states()
        self.updates = updates
        reader = Task { [weak self, updates] in
            do {
                for try await next in updates {
                    guard let self else { return }
                    if next.phase == .closing || next.phase == .closed {
                        self.beginClose()
                        return
                    }
                }
                guard let self else { return }
                if self.media.snapshot().phase != .closed { self.observerError = LibraryError.Worker }
                self.beginClose()
            } catch {
                self?.observerError = error
                self?.beginClose()
            }
        }
    }

    func prepare() async throws {
        let pixels = info.outputPixels
        try await image.pipeline.setView(ImageViewport(width: pixels.width, height: pixels.height,
            zoom: 1, centerX: 0.5, centerY: 0.5))
        guard !retiring else { throw LibraryError.Cancelled }
        guard let decoded = image.pipeline.imageView.image?.cgImage,
            decoded.width == Int(pixels.width), decoded.height == Int(pixels.height) else {
            throw LibraryError.Integrity
        }
        prepared = true
    }

    @discardableResult
    func attach(selection: TroveLibraryImage, layout: LibraryImageLayout, to stage: UIView) throws -> LibraryImagePlacement {
        guard prepared, !retiring else { throw LibraryError.Cancelled }
        let placement = try output.ensureCurrent(viewEpoch: selection.snapshot().viewEpoch)
        guard placement.clipWidth == layout.width, placement.clipHeight == layout.height else {
            throw LibraryError.NotReady
        }
        let view = image.pipeline.imageView
        view.frame = layout.frame(placement)
        stage.addSubview(view)
        view.isHidden = false
        return placement
    }

    func hide() { image.pipeline.imageView.isHidden = true }

    func beginClose() {
        guard closing == nil else { return }
        retiring = true
        hide()
        output.beginClose()
        image.beginClose()
        closing = Task { @MainActor in
            var failures: [Error] = []
            do { try await self.image.close() } catch { failures.append(error) }
            do { try await self.output.close() } catch { failures.append(error) }
            await self.reader?.value
            do { try await self.updates.close() } catch { failures.append(error) }
            self.reader = nil
            if let error = self.observerError { failures.append(error) }
            self.finished(self, failures)
            if let failure = failures.first { throw failure }
        }
    }

    func close() async throws {
        beginClose()
        try await closing!.value
    }

    func drain() async {
        beginClose()
        _ = await closing!.result
    }
}

/// Rust state plus platform surfaces and foreign-call lifetimes, not a request queue.
@MainActor
final class LibraryImagePresentation: ObservableObject {
    let selection: TroveLibraryImage
    @Published private(set) var state: LibraryImageView
    @Published private(set) var preview: LibraryImageSurface?
    @Published private(set) var detail: LibraryImageSurface?
    @Published private(set) var retiring = false
    @Published private(set) var closeReport: LibraryImageCloseReport?
    @Published private(set) var ownedCloseError: Error?
    @Published private(set) var platformCleanupErrors: [Error] = []
    @Published private(set) var operationError: String?
    @Published private(set) var resolutionLimited = false
    private(set) var layout: LibraryImageLayout?
    private let updates: UniFfiStream<LibraryImageView>
    private var reader: Task<Void, Never>?
    private var preparing: Task<Void, Error>?
    private var closing: Task<LibraryImageCloseReport, Error>?
    private var surfaces: [ObjectIdentifier: LibraryImageSurface] = [:]
    private var requests: [UUID: Task<Void, Never>] = [:]
    private weak var stage: LibraryImageStageView?

    init(selection: TroveLibraryImage) {
        self.selection = selection
        state = selection.snapshot()
        let updates = selection.states()
        self.updates = updates
        reader = Task { [weak self, updates] in
            do {
                for try await _ in updates {
                    guard let self else { return }
                    self.refresh()
                }
                guard let self else { return }
                if self.selection.snapshot().phase != .closed { self.recordPlatformErrors([LibraryError.Worker]) }
                self.beginClose()
            } catch {
                self?.recordPlatformErrors([error])
                self?.beginClose()
            }
        }
    }

    func preparePreview() async throws {
        if let preparing { return try await preparing.value }
        let task = Task { @MainActor in
            let output = try await self.selection.preparePreview()
            try await self.accept(output)
        }
        preparing = task
        try await task.value
        refresh()
        if !retiring, layout != nil { requestDetail() }
    }

    func requestDetail() {
        guard !retiring, preview != nil, layout != nil else { return }
        let view = selection.snapshot()
        if let detail, detail.prepared, !detail.retiring,
           (try? detail.output.ensureCurrent(viewEpoch: view.viewEpoch)) != nil { return }
        let id = makeUUIDv7()
        requests[id] = Task { @MainActor in
            defer { self.requests.removeValue(forKey: id) }
            do {
                let output = try await self.selection.detail(viewEpoch: view.viewEpoch)
                try await self.accept(output)
                if self.operationError != nil { self.operationError = nil }
            } catch { self.reportOperation(error) }
            self.refresh()
        }
    }

    private func accept(_ output: TroveLibraryImageOutput) async throws {
        guard !retiring else {
            do { try await output.close() }
            catch { recordPlatformErrors([error]); throw error }
            throw LibraryError.Cancelled
        }
        let surface: LibraryImageSurface
        do {
            surface = try LibraryImageSurface(output: output, report: { [weak self] error in
                self?.reportOperation(error)
            }, finished: { [weak self] surface, errors in
                guard let self else { return }
                self.surfaces.removeValue(forKey: ObjectIdentifier(surface))
                if self.preview === surface { self.preview = nil }
                if self.detail === surface { self.detail = nil }
                self.recordPlatformErrors(errors)
                self.refreshLayers()
            })
        } catch {
            do { try await output.close() } catch { recordPlatformErrors([error]) }
            throw error
        }
        surfaces[ObjectIdentifier(surface)] = surface
        do {
            try await surface.prepare()
            guard !retiring else { throw LibraryError.Cancelled }
            let view = selection.snapshot()
            if surface.info.kind != .preview || view.viewport != nil {
                do { _ = try output.ensureCurrent(viewEpoch: view.viewEpoch) }
                catch let error as LibraryError where error == .NotReady {
                }
            }
            switch surface.info.kind {
            case .preview:
                preview?.beginClose()
                preview = surface
            case .detail:
                detail?.beginClose()
                detail = surface
            }
            refresh()
        } catch {
            await surface.drain()
            throw error
        }
    }

    func resize(_ size: CGSize, scale: CGFloat) {
        let next = LibraryImageLayout(size: size, scale: scale)
        guard next != layout else { return }
        layout = next
        guard let next, !retiring else { refreshLayers(); return }
        let previous = selection.snapshot().viewport
        setView(ImageViewport(width: next.width, height: next.height, zoom: previous?.zoom ?? 1,
            centerX: previous?.centerX ?? 0.5, centerY: previous?.centerY ?? 0.5))
        requestDetail()
    }

    func zoom(_ value: Double) {
        guard value.isFinite, let view = selection.snapshot().viewport else { return }
        setView(ImageViewport(width: view.width, height: view.height, zoom: max(1, min(8, value)),
            centerX: view.centerX, centerY: view.centerY))
    }

    func pan(_ translation: CGSize) {
        guard translation.width.isFinite, translation.height.isFinite,
            let layout, let preview, let view = selection.snapshot().viewport, view.zoom > 1 else { return }
        do {
            let placement = try preview.output.ensureCurrent(viewEpoch: selection.snapshot().viewEpoch)
            guard placement.width > 0, placement.height > 0 else { throw LibraryError.Integrity }
            setView(ImageViewport(width: view.width, height: view.height, zoom: view.zoom,
                centerX: max(0, min(1, view.centerX - Double(translation.width * layout.scale) / placement.width)),
                centerY: max(0, min(1, view.centerY - Double(translation.height * layout.scale) / placement.height))))
        } catch { reportOperation(error) }
    }

    func fit() {
        guard let view = selection.snapshot().viewport else { return }
        setView(ImageViewport(width: view.width, height: view.height, zoom: 1, centerX: 0.5, centerY: 0.5))
        requestDetail()
    }

    private func setView(_ view: ImageViewport) {
        guard !retiring else { return }
        do {
            let next = try selection.setView(viewport: view)
            if state != next { state = next }
            refreshLayers()
        } catch { reportOperation(error); refresh() }
    }

    private func refresh() {
        let current = selection.snapshot()
        if current != state { state = current }
        switch current.phase {
        case .closing, .closed, .failed: beginClose()
        default: break
        }
        refreshLayers()
    }

    fileprivate func mount(_ stage: LibraryImageStageView) {
        self.stage = stage
        refreshLayers()
    }

    fileprivate func unmount(_ stage: LibraryImageStageView) {
        guard self.stage === stage else { return }
        self.stage = nil
        preview?.hide()
        detail?.hide()
    }

    fileprivate func refreshLayers() {
        guard let stage, let layout, !retiring else {
            preview?.hide(); detail?.hide()
            return
        }
        stage.clip.frame = layout.clip(in: stage.bounds)
        var limited = false
        for surface in [preview, detail].compactMap({ $0 }) {
            do {
                let placement = try surface.attach(selection: selection, layout: layout, to: stage.clip)
                limited = placement.resolutionLimited
            } catch {
                surface.hide()
                if let error = error as? LibraryError, error == .Cancelled || error == .Closed {
                    surface.beginClose()
                } else if (error as? LibraryError) != .NotReady { reportOperation(error) }
            }
        }
        if resolutionLimited != limited { resolutionLimited = limited }
    }

    private func reportOperation(_ error: Error) {
        if let error = error as? LibraryError {
            if error == .Cancelled || (retiring && error == .Closed) { return }
        }
        if let error = error as? MediaError {
            switch error { case .Cancelled, .Stale, .Closed: return; default: break }
        }
        operationError = String(describing: error)
    }

    private func recordPlatformErrors(_ errors: [Error]) {
        guard !errors.isEmpty else { return }
        platformCleanupErrors.append(contentsOf: errors)
        operationError = String(describing: errors[0])
        beginClose()
    }

    func recordOriginalCleanup(_ error: Error) { recordPlatformErrors([error]) }

    func beginClose() {
        guard closing == nil else { return }
        retiring = true
        selection.beginClose()
        for surface in surfaces.values { surface.beginClose() }
        closing = Task { @MainActor in
            _ = await self.preparing?.result
            for task in Array(self.requests.values) { await task.value }
            for surface in Array(self.surfaces.values) {
                await surface.drain()
            }
            let result: Result<LibraryImageCloseReport, Error>
            do {
                let report = try await self.selection.ownedCancelAndWait()
                self.closeReport = report
                result = .success(report)
            } catch {
                self.ownedCloseError = error
                result = .failure(error)
            }
            await self.reader?.value
            do { try await self.updates.close() } catch { self.recordPlatformErrors([error]) }
            self.reader = nil
            self.state = self.selection.snapshot()
            let report = try result.get()
            if let error = report.firstError ?? report.cleanupErrors.first { throw error }
            guard report.operationSettled, report.mediaDrained else { throw LibraryError.Worker }
            if let error = self.platformCleanupErrors.first { throw error }
            return report
        }
    }

    @discardableResult
    func close() async throws -> LibraryImageCloseReport {
        beginClose()
        return try await closing!.value
    }
}

@MainActor
final class LibraryImageStageView: UIView, UIGestureRecognizerDelegate {
    let presentation: LibraryImagePresentation
    let clip = UIView()

    init(presentation: LibraryImagePresentation) {
        self.presentation = presentation
        super.init(frame: .zero)
        clipsToBounds = true
        backgroundColor = .secondarySystemBackground
        accessibilityIdentifier = "trove.library-image-surface"
        clip.clipsToBounds = true
        addSubview(clip)
        addGestureRecognizer(UIPinchGestureRecognizer(target: self, action: #selector(pinch(_:))))
        let pan = UIPanGestureRecognizer(target: self, action: #selector(pan(_:)))
        pan.delegate = self
        addGestureRecognizer(pan)
        let reset = UITapGestureRecognizer(target: self, action: #selector(fit))
        reset.numberOfTapsRequired = 2
        addGestureRecognizer(reset)
        presentation.mount(self)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func willMove(toWindow newWindow: UIWindow?) {
        super.willMove(toWindow: newWindow)
        if newWindow == nil { presentation.unmount(self) }
    }

    override func didMoveToWindow() {
        super.didMoveToWindow()
        if window != nil { presentation.mount(self) }
    }

    override func layoutSubviews() {
        super.layoutSubviews()
        presentation.resize(bounds.size, scale: window?.screen.scale ?? traitCollection.displayScale)
        presentation.refreshLayers()
    }

    override func gestureRecognizerShouldBegin(_ recognizer: UIGestureRecognizer) -> Bool {
        if recognizer is UIPanGestureRecognizer { return (presentation.state.viewport?.zoom ?? 1) > 1 }
        return !presentation.retiring
    }

    @objc private func pinch(_ gesture: UIPinchGestureRecognizer) {
        presentation.zoom((presentation.state.viewport?.zoom ?? 1) * Double(gesture.scale))
        gesture.scale = 1
        if gesture.state == .ended || gesture.state == .cancelled { presentation.requestDetail() }
    }

    @objc private func pan(_ gesture: UIPanGestureRecognizer) {
        let delta = gesture.translation(in: clip)
        presentation.pan(CGSize(width: delta.x, height: delta.y))
        gesture.setTranslation(.zero, in: clip)
        if gesture.state == .ended || gesture.state == .cancelled { presentation.requestDetail() }
    }

    @objc private func fit() { presentation.fit() }
}

/// Pure UIKit viewer for ROI library images (preview + on-demand detail tiles).
@MainActor
final class LibraryImageReaderView: UIView {
    let presentation: LibraryImagePresentation
    let stageView: LibraryImageStageView
    private var cancellables: Set<AnyCancellable> = []

    private let stack = UIStackView()
    private let phaseLabel = UILabel()
    private let dimensionsLabel = UILabel()
    private let zoomSlider = UISlider()
    private let fitButton = UIButton(type: .system)
    private let detailButton = UIButton(type: .system)
    private let previewSizeLabel = UILabel()
    private let detailSizeLabel = UILabel()
    private let limitedLabel = UILabel()
    private let errorLabel = UILabel()

    init(presentation: LibraryImagePresentation, minStageHeight: CGFloat = 320) {
        self.presentation = presentation
        stageView = LibraryImageStageView(presentation: presentation)
        super.init(frame: .zero)
        configureUI(minStageHeight: minStageHeight)
        presentation.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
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
        phaseLabel.accessibilityIdentifier = "trove.library-image-phase"
        dimensionsLabel.font = .systemFont(ofSize: 12)
        dimensionsLabel.accessibilityIdentifier = "trove.library-image-dimensions"

        zoomSlider.minimumValue = 1
        zoomSlider.maximumValue = 8
        zoomSlider.accessibilityLabel = "Image zoom"
        zoomSlider.accessibilityIdentifier = "trove.library-image-zoom"
        zoomSlider.addTarget(self, action: #selector(zoomChanged), for: .valueChanged)
        zoomSlider.addTarget(self, action: #selector(zoomEnded), for: [.touchUpInside, .touchUpOutside])

        fitButton.setTitle("Fit image", for: .normal)
        fitButton.accessibilityIdentifier = "trove.library-image-fit"
        fitButton.addTarget(self, action: #selector(handleFit), for: .touchUpInside)

        detailButton.setTitle("Load detail", for: .normal)
        detailButton.accessibilityIdentifier = "trove.library-image-detail"
        detailButton.addTarget(self, action: #selector(handleDetail), for: .touchUpInside)

        let buttons = UIStackView(arrangedSubviews: [fitButton, detailButton])
        buttons.axis = .horizontal
        buttons.spacing = 12
        buttons.distribution = .fillEqually

        previewSizeLabel.font = .systemFont(ofSize: 12)
        previewSizeLabel.accessibilityIdentifier = "trove.library-image-preview-size"
        detailSizeLabel.font = .systemFont(ofSize: 12)
        detailSizeLabel.accessibilityIdentifier = "trove.library-image-detail-size"
        limitedLabel.font = .systemFont(ofSize: 12)
        limitedLabel.text = "Resolution limited at this zoom"
        limitedLabel.accessibilityIdentifier = "trove.library-image-resolution-limited"
        errorLabel.font = .systemFont(ofSize: 12)
        errorLabel.textColor = .systemRed
        errorLabel.numberOfLines = 0

        for view in [phaseLabel, dimensionsLabel, zoomSlider, buttons, previewSizeLabel] {
            stack.addArrangedSubview(view)
        }
        // A tile changes these readouts. Collapsing their stack rows would
        // resize the stage and invalidate the very tile that just arrived.
        for label in [detailSizeLabel, limitedLabel] {
            let row = UIView()
            stack.addArrangedSubview(row)
            row.addSubview(label)
            label.translatesAutoresizingMaskIntoConstraints = false
            NSLayoutConstraint.activate([
                row.heightAnchor.constraint(equalTo: phaseLabel.heightAnchor),
                label.leadingAnchor.constraint(equalTo: row.leadingAnchor),
                label.trailingAnchor.constraint(equalTo: row.trailingAnchor),
                label.centerYAnchor.constraint(equalTo: row.centerYAnchor),
            ])
        }
        stack.addArrangedSubview(errorLabel)
    }

    func refresh() {
        let state = presentation.state
        phaseLabel.text = String(describing: state.phase)
        if let meta = state.originalMetadata {
            dimensionsLabel.text = "\(meta.orientedWidth) × \(meta.orientedHeight)"
            dimensionsLabel.isHidden = false
        } else {
            dimensionsLabel.isHidden = true
        }
        if let viewport = state.viewport {
            zoomSlider.isHidden = false
            zoomSlider.value = Float(viewport.zoom)
            fitButton.isEnabled = !presentation.retiring
            detailButton.isEnabled = !presentation.retiring
        } else {
            zoomSlider.isHidden = true
            fitButton.isEnabled = false
            detailButton.isEnabled = false
        }
        if let preview = presentation.preview {
            previewSizeLabel.text = "Preview · \(preview.info.outputPixels.width) × \(preview.info.outputPixels.height)"
            previewSizeLabel.isHidden = false
        } else {
            previewSizeLabel.isHidden = true
        }
        if let detail = presentation.detail, !detail.retiring {
            detailSizeLabel.text = "Detail · \(detail.info.outputPixels.width) × \(detail.info.outputPixels.height)"
            detailSizeLabel.isHidden = false
        } else {
            detailSizeLabel.isHidden = true
        }
        limitedLabel.isHidden = !presentation.resolutionLimited
        let errs = [state.error.map { String(describing: $0) }, presentation.operationError].compactMap { $0 }
        errorLabel.text = errs.joined(separator: "\n")
        errorLabel.isHidden = errs.isEmpty
    }

    @objc private func zoomChanged() { presentation.zoom(Double(zoomSlider.value)) }
    @objc private func zoomEnded() { presentation.requestDetail() }
    @objc private func handleFit() { presentation.fit() }
    @objc private func handleDetail() { presentation.requestDetail() }
}
