import Foundation
import SwiftUI
import TroveFfiApple
import UIKit

/// One real Rust output and its platform leases, retained through actual cleanup.
@MainActor
final class LibraryThumbnailSurface {
    let output: TroveLibraryThumbnail
    let media: TroveMediaSession
    let image: ImagePresentation
    let source: LibraryEntry
    private let library: TroveLibrary
    private let updates: UniFfiStream<MediaState>
    private var reader: Task<Void, Never>?
    private var preparing: Task<Void, Never>?
    private var closing: Task<Void, Never>?
    private weak var stage: LibraryThumbnailStageView?
    private var observerError: Error?
    private let report: (Error) -> Void
    private let finished: (LibraryThumbnailSurface, [Error]) -> Void
    private(set) var prepared = false
    private(set) var retiring = false

    init(output: TroveLibraryThumbnail, source: LibraryEntry, library: TroveLibrary,
         report: @escaping (Error) -> Void,
         finished: @escaping (LibraryThumbnailSurface, [Error]) -> Void) throws {
        self.output = output
        self.source = source
        self.library = library
        self.report = report
        self.finished = finished
        let media = output.media()
        self.media = media
        image = try ImagePresentation(media: media, clock: false, report: report)
        image.pipeline.imageView.isHidden = true
        image.pipeline.imageView.accessibilityLabel = "Thumbnail: \(source.displayName)"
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

    func prepare() {
        guard preparing == nil, !retiring else { return }
        preparing = Task { @MainActor in
            do {
                // This media is the real bounded output, never the large Original.
                // Decode its full oriented PNG once; UIKit fits the retained image.
                try await self.image.pipeline.load()
                guard !self.retiring else { throw LibraryError.Cancelled }
                guard let metadata = self.image.pipeline.snapshot().metadata else {
                    throw LibraryError.Unsupported
                }
                try await self.image.pipeline.setView(ImageViewport(width: metadata.width,
                    height: metadata.height, zoom: 1, centerX: 0.5, centerY: 0.5))
                guard !self.retiring else { throw LibraryError.Cancelled }
                guard self.image.pipeline.imageView.image != nil else { throw LibraryError.Integrity }
                self.prepared = true
                self.refresh()
            } catch {
                if !self.retiring && !self.isRetirement(error) { self.report(error) }
                self.beginClose()
            }
        }
    }

    private func isRetirement(_ error: Error) -> Bool {
        let phase = media.snapshot().phase
        guard phase == .closing || phase == .closed, let error = error as? MediaError else { return false }
        switch error { case .Cancelled, .Stale, .Closed: return true; default: return false }
    }

    func hide() { image.pipeline.imageView.isHidden = true }

    /// No suspension between the Rust guard and making the existing UIImage visible.
    func attach(to stage: UIView) throws {
        hide()
        guard prepared, !retiring else { throw LibraryError.NotReady }
        try output.ensureCurrent(visibleEpoch: library.snapshot().thumbnails.visibleEpoch)
        let view = image.pipeline.imageView
        view.frame = stage.bounds
        if view.superview !== stage { stage.addSubview(view) }
        view.isHidden = false
    }

    func refresh() {
        hide()
        guard prepared, !retiring, let stage, stage.window != nil else { return }
        do { try attach(to: stage) }
        catch let error as LibraryError where error == .NotReady {
            // Keep the actual decoded surface hidden while Rust validates it.
        } catch {
            if let error = error as? LibraryError, error == .Cancelled || error == .Closed || error == .VersionChanged {
                beginClose()
            } else { report(error); beginClose() }
        }
    }

    fileprivate func mount(_ stage: LibraryThumbnailStageView) {
        self.stage = stage
        refresh()
    }

    fileprivate func unmount(_ stage: LibraryThumbnailStageView) {
        guard self.stage === stage else { return }
        hide()
        self.stage = nil
    }

    func beginClose() {
        guard closing == nil else { return }
        retiring = true
        hide()
        output.beginClose()
        image.beginClose()
        closing = Task { @MainActor in
            var errors: [Error] = []
            // Start the decoder/UIImage pump before awaiting any Rust media close.
            do { try await self.image.close() } catch { errors.append(error) }
            await self.preparing?.value
            do { try await self.output.close() } catch { errors.append(error) }
            await self.reader?.value
            do { try await self.updates.close() } catch { errors.append(error) }
            self.reader = nil
            if let error = self.observerError { errors.append(error) }
            self.finished(self, errors)
        }
    }

    func drain() async {
        beginClose()
        await closing!.value
    }
}

@MainActor
final class LibraryThumbnailStageView: UIView {
    let surface: LibraryThumbnailSurface

    init(surface: LibraryThumbnailSurface) {
        self.surface = surface
        super.init(frame: .zero)
        clipsToBounds = true
        isUserInteractionEnabled = false
        surface.mount(self)
    }
    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }
    override func layoutSubviews() { super.layoutSubviews(); surface.refresh() }
    override func didMoveToWindow() { super.didMoveToWindow(); surface.refresh() }
}

@MainActor
private struct LibraryThumbnailStage: UIViewRepresentable {
    let surface: LibraryThumbnailSurface
    func makeUIView(context: Context) -> LibraryThumbnailStageView { LibraryThumbnailStageView(surface: surface) }
    func updateUIView(_ view: LibraryThumbnailStageView, context: Context) { view.setNeedsLayout() }
    static func dismantleUIView(_ view: LibraryThumbnailStageView, coordinator: ()) { view.surface.unmount(view) }
}

struct LibraryThumbnailRowView: View {
    @ObservedObject var presentation: LibraryThumbnailPresentation
    let entry: LibraryEntry

    var body: some View {
        Group {
            if let surface = presentation.surfaces[entry.rowIdentity], !surface.retiring {
                LibraryThumbnailStage(surface: surface).id(ObjectIdentifier(surface))
            } else if let error = presentation.state.rows.first(where: { $0.source.rowIdentity == entry.rowIdentity })?.error {
                Image(systemName: "exclamationmark.triangle").foregroundStyle(.secondary)
                    .accessibilityLabel("Thumbnail unavailable: \(String(describing: error))")
            } else {
                Image(systemName: entry.kind == .folder ? "folder" : "doc").foregroundStyle(.secondary)
            }
        }
        .frame(width: 40, height: 48)
        .accessibilityIdentifier("trove.library-thumbnail.\(entry.rowIdentity)")
    }
}
