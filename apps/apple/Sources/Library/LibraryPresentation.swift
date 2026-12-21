import Combine
import Foundation
import TroveFfiApple

/// Host configuration only. Rust resolves the workspace and existing pairing.
struct LibraryConfiguration {
    let root: URL
    let workspaceID: String
    let location: LibraryLocation
}

/// Observes one Rust directory page. Cursors, invalidation and file versions stay in Rust.
@MainActor
final class LibraryPresentation: ObservableObject {
    let library: TroveLibrary
    let location: LibraryLocation
    let thumbnails: LibraryThumbnailPresentation
    let capture: LibraryCapturePresentation
    @Published private(set) var state: LibraryView
    @Published private(set) var operationError: String?
    @Published private(set) var retiring = false
    @Published private(set) var closeReport: LibraryCloseReport?

    private let scopedRoot: URL?
    private let updates: UniFfiStream<LibraryView>
    private var reader: Task<Void, Never>?
    private var streamError: Error?
    private var closing: Task<LibraryCloseReport, Error>?

    var canBrowse: Bool { !retiring && !state.loading && !state.closing && !state.closed }

    static func open(_ configuration: LibraryConfiguration) async throws -> LibraryPresentation {
        let scoped = configuration.root.startAccessingSecurityScopedResource()
        do {
            let library = try await TroveLibrary.openExisting(root: configuration.root.path,
                workspaceId: configuration.workspaceID, location: configuration.location)
            return LibraryPresentation(library: library, location: configuration.location,
                scopedRoot: scoped ? configuration.root : nil)
        } catch {
            if scoped { configuration.root.stopAccessingSecurityScopedResource() }
            throw error
        }
    }

    private init(library: TroveLibrary, location: LibraryLocation, scopedRoot: URL?) {
        self.library = library
        self.location = location
        let initial = library.snapshot()
        thumbnails = LibraryThumbnailPresentation(library: library, initial: initial.thumbnails)
        capture = LibraryCapturePresentation(library: library, location: location)
        self.scopedRoot = scopedRoot
        state = initial
        let updates = library.states()
        self.updates = updates
        reader = Task { [weak self] in
            do {
                for try await next in updates {
                    self?.thumbnails.update()
                    self?.state = next
                }
            } catch {
                self?.streamError = error
                self?.operationError = String(describing: error)
                self?.thumbnails.beginClose()
            }
        }
    }

    func showDirectory(_ itemID: String?) {
        perform { try await self.library.showDirectory(parentItemId: itemID) }
    }

    func nextPage() { perform { try await self.library.nextPage() } }
    func refresh() { perform { try await self.library.refresh() } }

    private func perform(_ operation: @escaping @MainActor () async throws -> Void) {
        guard canBrowse else { return }
        operationError = nil
        // No Swift cursor, page cache or command queue. Rust owns admission and drain.
        Task {
            do { try await operation() }
            catch { if !retiring { operationError = String(describing: error) } }
        }
    }

    func beginClose() {
        guard !retiring else { return }
        retiring = true
        capture.beginClose()
        thumbnails.beginClose()
        library.beginClose()
    }

    /// The media owner must drain platform consumers before awaiting this completion.
    /// Detaching an observer is never treated as completing Rust shutdown.
    func close() async throws -> LibraryCloseReport {
        if let closing { return try await closing.value }
        beginClose()
        let task = Task { @MainActor in
            var thumbnailFailure: Error?
            do { try await self.thumbnails.close() } catch { thumbnailFailure = error }
            var captureFailure: Error?
            do { _ = try await self.capture.close() } catch { captureFailure = error }
            let result: Result<LibraryCloseReport, Error>
            do {
                let report = try await self.library.close()
                self.closeReport = report
                result = .success(report)
            } catch { result = .failure(error) }
            await self.reader?.value
            var observerError = self.streamError
            do { try await self.updates.close() } catch { observerError = observerError ?? error }
            self.state = self.library.snapshot()
            self.reader = nil
            self.scopedRoot?.stopAccessingSecurityScopedResource()
            let report = try result.get()
            if let error = report.firstError ?? report.cleanupErrors.first { throw error }
            if let capture = report.capture { try LibraryCapturePresentation.requireDrained(capture) }
            if let captureFailure { throw captureFailure }
            if let thumbnailFailure { throw thumbnailFailure }
            if let observerError { throw observerError }
            // A false client cleanup acknowledgement is not a local drain failure.
            return report
        }
        closing = task
        return try await task.value
    }
}
