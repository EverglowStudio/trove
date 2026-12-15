import Combine
import CoreGraphics
import Foundation
import TroveFfiApple
import UIKit
import UniformTypeIdentifiers

/// Rust states plus finite platform owners. No derivation queue, retries or clock.
@MainActor
final class LibraryThumbnailPresentation: ObservableObject {
    let library: TroveLibrary
    @Published private(set) var state: LibraryThumbnailsView
    @Published private(set) var surfaces: [String: LibraryThumbnailSurface] = [:]
    @Published private(set) var operationError: String?
    @Published private(set) var closeReport: LibraryThumbnailsCloseReport?
    @Published private(set) var ownedCloseError: Error?
    @Published private(set) var platformCleanupErrors: [Error] = []
    private(set) var retiring = false
    private var owned: [ObjectIdentifier: LibraryThumbnailSurface] = [:]
    private var orphanCloses: [UUID: Task<Void, Never>] = [:]
    private var closing: Task<LibraryThumbnailsCloseReport, Error>?
    private var operationFailure: Error?
    private var directoryMounted = false
    private var visibleIDs: Set<String> = []
    private var measuredRevision: UInt64?

    init(library: TroveLibrary, initial: LibraryThumbnailsView) {
        self.library = library
        state = initial
    }

    static func isImage(_ entry: LibraryEntry) -> Bool {
        guard entry.kind == .file, let file = entry.file else { return false }
        let mime = file.mediaType.lowercased()
        return mime.hasPrefix("image/") || UTType(mimeType: mime)?.conforms(to: .image) == true
            || MediaSelectionKind(url: URL(fileURLWithPath: entry.displayName)) == .image
    }

    func show(pageRevision: UInt64, viewport: CGRect, frames: [String: CGRect]) {
        guard !retiring else { return }
        directoryMounted = true
        let view = library.snapshot()
        guard view.revision == pageRevision, !view.closing, !view.closed else { return }
        let candidates = view.entries.filter { Self.isImage($0) }
        let ids = LibraryThumbnailVisibility.visibleRows(in: viewport,
            orderedIDs: candidates.map(\.rowIdentity), frames: frames, limit: view.thumbnails.maxRows)
        visibleIDs = Set(ids)
        measuredRevision = pageRevision
        update(view)
    }

    func withdraw() {
        directoryMounted = false
        visibleIDs = []
        measuredRevision = nil
        guard !retiring else { return }
        let view = library.snapshot()
        if !view.closing && !view.closed, !view.thumbnails.rows.isEmpty {
            do { _ = try library.setVisibleThumbnails(expectedPageRevision: view.revision, entries: []) }
            catch { reportOperation(error) }
        }
        update()
    }

    // A delayed stream event can predate a Ready surface created by show()
    // in the same visible epoch. Retire outputs only from current Rust state.
    func update() {
        update(library.snapshot())
    }

    private func update(_ snapshot: LibraryView) {
        var view = snapshot
        // Reconcile measured geometry on real stream events, including completion
        // of a prior window drain. SwiftUI may coalesce those events in one frame.
        // This is not a pending request: a different page needs new measurements.
        if !retiring, directoryMounted, measuredRevision == view.revision, !view.closing, !view.closed,
           visibleIDs.isEmpty || (!view.loading && !view.thumbnails.validationPending && !view.thumbnails.closing) {
            let entries = view.entries.filter { visibleIDs.contains($0.rowIdentity) }
            if view.thumbnails.rows.map(\.source) != entries {
                do { _ = try library.setVisibleThumbnails(expectedPageRevision: view.revision, entries: entries) }
                catch { reportOperation(error) }
                view = library.snapshot()
            }
        }
        if state != view.thumbnails { state = view.thumbnails }
        if view.closing || view.closed { beginClose(); return }
        guard !retiring else { return }
        for (id, surface) in Array(surfaces) {
            guard directoryMounted, visibleIDs.contains(id), let row = state.rows.first(where: { $0.source.rowIdentity == id }),
                row.phase == .ready else { retire(surface); continue }
            do {
                try surface.output.ensureCurrent(visibleEpoch: state.visibleEpoch)
                surface.image.pipeline.imageView.accessibilityLabel = "Thumbnail: \(row.source.displayName)"
                surface.refresh()
            } catch let error as LibraryError where error == .NotReady { surface.hide() }
            catch {
                if let error = error as? LibraryError, error == .Cancelled || error == .Closed || error == .VersionChanged {
                    retire(surface)
                } else { reportOperation(error); retire(surface) }
            }
        }
        guard directoryMounted, !view.loading, !state.validationPending, !state.closing else { return }
        for (index, row) in state.rows.enumerated() where row.phase == .ready && visibleIDs.contains(row.source.rowIdentity) {
            if let surface = surfaces[row.source.rowIdentity], !surface.retiring { continue }
            do {
                let output = try library.thumbnail(visibleEpoch: state.visibleEpoch, index: UInt32(index))
                do {
                    let surface = try LibraryThumbnailSurface(output: output, source: row.source, library: library,
                        report: { [weak self] error in self?.reportOperation(error) },
                        finished: { [weak self] surface, errors in self?.finished(surface, errors: errors) })
                    owned[ObjectIdentifier(surface)] = surface
                    surfaces[row.source.rowIdentity] = surface
                    surface.prepare()
                } catch {
                    closeUnattached(output)
                    reportOperation(error)
                    beginClose()
                    return
                }
            } catch { reportOperation(error) }
        }
    }

    private func retire(_ surface: LibraryThumbnailSurface) {
        if surfaces[surface.source.rowIdentity] === surface { surfaces.removeValue(forKey: surface.source.rowIdentity) }
        surface.beginClose()
    }

    private func finished(_ surface: LibraryThumbnailSurface, errors: [Error]) {
        owned.removeValue(forKey: ObjectIdentifier(surface))
        if surfaces[surface.source.rowIdentity] === surface { surfaces.removeValue(forKey: surface.source.rowIdentity) }
        if !errors.isEmpty {
            platformCleanupErrors.append(contentsOf: errors)
            if operationError == nil { operationError = String(describing: errors[0]) }
            beginClose()
        }
    }

    private func closeUnattached(_ output: TroveLibraryThumbnail) {
        output.beginClose()
        let id = makeUUIDv7()
        orphanCloses[id] = Task { @MainActor in
            defer { self.orphanCloses.removeValue(forKey: id) }
            do { try await output.close() }
            catch { self.platformCleanupErrors.append(error) }
        }
    }

    private func reportOperation(_ error: Error) {
        if let error = error as? LibraryError {
            if error == .NotReady || error == .Cancelled || error == .Closed { return }
        }
        if let error = error as? MediaError, retiring {
            switch error { case .Cancelled, .Stale, .Closed: return; default: break }
        }
        if operationFailure == nil { operationFailure = error }
        if operationError == nil { operationError = String(describing: error) }
    }

    func beginClose() {
        guard closing == nil else { return }
        retiring = true
        directoryMounted = false
        visibleIDs = []
        measuredRevision = nil
        surfaces = [:]
        let view = library.snapshot()
        if !view.closing && !view.closed {
            do { _ = try library.setVisibleThumbnails(expectedPageRevision: view.revision, entries: []) }
            catch { reportOperation(error) }
        }
        for surface in owned.values { surface.beginClose() }
        closing = Task { @MainActor in
            for surface in Array(self.owned.values) { await surface.drain() }
            for task in Array(self.orphanCloses.values) { await task.value }
            let report: LibraryThumbnailsCloseReport
            do {
                report = try await self.library.closeThumbnails()
                self.closeReport = report
            } catch {
                self.ownedCloseError = error
                throw error
            }
            self.state = self.library.snapshot().thumbnails
            if let error = report.firstError { throw error }
            if let error = self.operationFailure { throw error }
            if let error = report.cleanupErrors.first { throw error }
            guard report.operationSettled, report.mediaDrained else { throw LibraryError.Worker }
            if let error = self.platformCleanupErrors.first { throw error }
            return report
        }
    }

    @discardableResult
    func close() async throws -> LibraryThumbnailsCloseReport {
        beginClose()
        return try await closing!.value
    }
}
