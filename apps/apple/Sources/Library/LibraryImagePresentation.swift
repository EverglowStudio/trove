import Combine
import Foundation
import SwiftUI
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
        // Cap before multiplication and conversion; never widen the image pipeline's viewport.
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
        // Integer PNG dimensions can round differently from its source region.
        // Map the complete PNG to Rust's exact footprint, without another fit.
        image.pipeline.imageView.contentMode = .scaleToFill
        // Replace the Preview beneath this region before compositing alpha;
        // otherwise two copies of a translucent pixel would darken the result.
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
        // The PNG is already an oriented region. Decode its own full image once;
        // original source_region and viewport must not become a second crop.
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

    /// This is the visible commit boundary, after every asynchronous decode.
    @discardableResult
    func attach(selection: TroveLibraryImage, layout: LibraryImageLayout, to stage: UIView) throws -> LibraryImagePlacement {
        guard prepared, !retiring else { throw LibraryError.Cancelled }
        let placement = try output.ensureCurrent(viewEpoch: selection.snapshot().viewEpoch)
        guard placement.clipWidth == layout.width, placement.clipHeight == layout.height else {
            throw LibraryError.NotReady
        }
        // Same MainActor, with no suspension from currentness check to visibility.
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
        // finished retains every cleanup error before this task completes.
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
    // Only live foreign observers are retained. Rust admits/cancels/coalesces
    // requests; no pending viewport, local business epoch or retry is stored.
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
            // A Preview may finish before this lazy row has any viewport.
            // Its decoded pixels stay hidden until attach validates a real
            // Rust epoch. Do not submit the initial epoch 0 as a stale demand.
            let view = selection.snapshot()
            if surface.info.kind != .preview || view.viewport != nil {
                do { _ = try output.ensureCurrent(viewEpoch: view.viewEpoch) }
                catch let error as LibraryError where error == .NotReady {
                    // Retain hidden pixels during source revalidation. Every
                    // visible attachment still performs the original check.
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
                // NotReady includes source revalidation: retain the whole Preview
                // for the next Rust state, while no pixels remain visible.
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
        // Stop further admission after a platform cleanup failure; the retained
        // list covers only the finite owners already closing, not session history.
        beginClose()
    }

    func recordOriginalCleanup(_ error: Error) { recordPlatformErrors([error]) }

    func beginClose() {
        guard closing == nil else { return }
        retiring = true
        selection.beginClose()
        for surface in surfaces.values { surface.beginClose() }
        closing = Task { @MainActor in
            // Pumps were started before any wait. Accepted late outputs remain
            // owned by their foreign waiter and are drained by accept().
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
                // The generated async method can throw without returning a
                // report. Keep that fact separate from platform cleanup.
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

@MainActor
private struct LibraryImageStage: UIViewRepresentable {
    let presentation: LibraryImagePresentation
    func makeUIView(context: Context) -> LibraryImageStageView { LibraryImageStageView(presentation: presentation) }
    func updateUIView(_ view: LibraryImageStageView, context: Context) { view.setNeedsLayout() }
    static func dismantleUIView(_ view: LibraryImageStageView, coordinator: ()) { view.presentation.unmount(view) }
}

struct LibraryImageReaderControls: View {
    @ObservedObject var presentation: LibraryImagePresentation
    var body: some View {
        Section("Library image") {
            LibraryImageStage(presentation: presentation).frame(height: 320).id(ObjectIdentifier(presentation))
                .accessibilityIdentifier("trove.library-image-surface")
            Text(String(describing: presentation.state.phase)).accessibilityIdentifier("trove.library-image-phase")
            if let metadata = presentation.state.originalMetadata {
                Text("\(metadata.orientedWidth) × \(metadata.orientedHeight)")
                    .accessibilityIdentifier("trove.library-image-dimensions")
            }
            if presentation.state.sourceValidationPending {
                ProgressView("Checking image source").accessibilityIdentifier("trove.library-image-validation")
            }
            if presentation.state.viewport != nil {
                Slider(value: Binding(get: { presentation.state.viewport?.zoom ?? 1 },
                    set: { presentation.zoom($0) }), in: 1...8, step: 0.25,
                    onEditingChanged: { if !$0 { presentation.requestDetail() } })
                    .accessibilityLabel("Image zoom").accessibilityIdentifier("trove.library-image-zoom")
                HStack {
                    Button("Fit image") { presentation.fit() }.accessibilityIdentifier("trove.library-image-fit")
                    Button("Load detail") { presentation.requestDetail() }.accessibilityIdentifier("trove.library-image-detail")
                }.disabled(presentation.retiring)
            }
            if let preview = presentation.preview {
                Text("Preview · \(preview.info.outputPixels.width) × \(preview.info.outputPixels.height)")
                    .accessibilityIdentifier("trove.library-image-preview-size")
            }
            if let detail = presentation.detail, !detail.retiring {
                Text("Detail · \(detail.info.outputPixels.width) × \(detail.info.outputPixels.height)")
                    .accessibilityIdentifier("trove.library-image-detail-size")
            }
            if presentation.resolutionLimited {
                Text("Resolution limited at this zoom").accessibilityIdentifier("trove.library-image-resolution-limited")
            }
            if let error = presentation.state.error { Text(String(describing: error)).foregroundStyle(.red) }
            if let error = presentation.operationError { Text(error).foregroundStyle(.red) }
        }
    }
}

struct LibraryImageCloseDetails: View {
    let report: LibraryImageCloseReport?
    let ownedError: Error?
    let platformErrors: [Error]
    var body: some View {
        DisclosureGroup("Image selection close result") {
            if let report {
                Text(report.firstError.map { String(describing: $0) } ?? "No primary error")
                    .accessibilityIdentifier("trove.library-image-close-result")
                Text("Operation settled: \(report.operationSettled.description)")
                Text("Media drained: \(report.mediaDrained.description)")
                ForEach(Array(report.cleanupErrors.enumerated()), id: \.offset) { _, error in
                    Text(String(describing: error)).foregroundStyle(.red)
                }
            } else { Text("Image close report unavailable") }
            if let ownedError { Text("Image close call: \(String(describing: ownedError))").foregroundStyle(.red) }
            ForEach(Array(platformErrors.enumerated()), id: \.offset) { _, error in
                Text("Platform cleanup: \(String(describing: error))").foregroundStyle(.red)
            }
        }
    }
}
