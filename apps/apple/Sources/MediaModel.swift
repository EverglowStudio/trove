import Combine
import CryptoKit
import Foundation
import TroveFfiApple
import UIKit
import WeftMediaApple
#if targetEnvironment(macCatalyst)
import Darwin
#endif

/// Byte allocations outlive their work slot, and are freed before their accounting.
private final class HeldBytes {
    var data: Data?
    var buffer: TroveMediaBuffer?
    var lease: TroveMediaLease?

    init(buffer: TroveMediaBuffer, lease: TroveMediaLease) throws {
        self.buffer = buffer
        self.lease = lease
        self.data = try buffer.copyBytes()
    }

    deinit {
        data = nil
        buffer = nil
        lease = nil
    }
}

/// One host operation's handles and cleanup, never a derivation/job state model.
@MainActor
private final class LibraryPreviewRequest {
    let original: TroveLibraryMedia
    let media: TroveMediaSession
    let image: LibraryImagePresentation
    let updates: UniFfiStream<MediaState>
    var drain: Task<Void, Never>?
    var stoppingObserver = false
    var cancelled = false
    var errors: [String] = []

    init(original: TroveLibraryMedia, media: TroveMediaSession, image: LibraryImagePresentation) {
        self.original = original
        self.media = media
        self.image = image
        updates = media.states()
    }

    func cancel() {
        cancelled = true
        image.beginClose()
        original.beginClose()
    }
}

/// Retains one explicit source-only selection across Probe, the user's draft and Remux.
/// Accepted work stays in the existing transition; cancellation never drops its waiter.
@MainActor
private final class LibraryRemuxRequest {
    let library: LibraryPresentation
    let entry: LibraryEntry
    var original: TroveLibraryMedia?
    var probe: TroveLibraryVideoProbe?
    var cancelled = false

    init(library: LibraryPresentation, entry: LibraryEntry) {
        self.library = library
        self.entry = entry
    }

    func cancel() {
        cancelled = true
        original?.beginClose()
    }
}

/// A renderer choice for one selected source, never persisted file metadata.
private enum VideoSelection: Equatable {
    case library(owner: ObjectIdentifier, itemId: String, hash: String, size: UInt64)
    case file(URL)
}

private struct ExplicitVideoIntent {
    let selection: VideoSelection
    let source: SourceDescriptor
}

/// Swift owns selection, display-only read receipts and host lifetimes. Rust owns media state.
@MainActor
final class MediaModel: ObservableObject {
    @Published private(set) var state: MediaState?
    @Published private(set) var isOpen = false
    @Published private(set) var transitioning = false
    @Published private(set) var reading = false
    @Published private(set) var hasBytes = false
    @Published private(set) var lifecycle = "Closed"
    @Published private(set) var sourceName = "Isolated sample"
    @Published private(set) var fixture = "local"
    @Published private(set) var readReceipt = "No bytes read"
    @Published private(set) var hostError: String?
    @Published private(set) var quitting = false
    @Published private(set) var selectionKind = MediaSelectionKind.source
    @Published private(set) var video: MPVVideoBackend?
    @Published private(set) var sourceCloseResult: SourceCloseResult?
    @Published private(set) var image: ImagePresentation?
    @Published private(set) var comic: ComicPresentation?
    @Published private(set) var lastImageState: ImageState?
    @Published private(set) var selections: [URL] = []
    @Published private(set) var library: LibraryPresentation?
    @Published private(set) var libraryInfo: LibraryMediaInfo?
    @Published private(set) var libraryCloseReport: LibraryCloseReport?
    @Published private(set) var libraryImage: LibraryImagePresentation?
    @Published private(set) var libraryImageCloseReport: LibraryImageCloseReport?
    @Published private(set) var libraryImageCloseError: Error?
    @Published private(set) var libraryImagePlatformErrors: [Error] = []
    @Published private var previewRequest: LibraryPreviewRequest?
    @Published private var remuxRequest: LibraryRemuxRequest?
    @Published private var explicitVideoIntent: ExplicitVideoIntent?
    @Published private(set) var remuxStreams: [LibraryVideoStream] = []
    @Published private(set) var remuxSelection: [UInt32] = []
    @Published private(set) var remuxPending = false
    @Published private(set) var remuxOutputReceived = false
    @Published private(set) var remuxError: Error?
    @Published private(set) var remuxCleanupErrors: [Error] = []
    let thumbnails = FileThumbnails()

    private var selectedURL: URL?
    private var libraryConfiguration: LibraryConfiguration?
    private var selectedLibraryEntry: LibraryEntry?
    private var libraryMedia: TroveLibraryMedia?
    private var scopedURL: URL?
    private var session: TroveMediaSession?
    private var stream: UniFfiStream<MediaState>?
    private var reader: Task<Void, Never>?
    private var readWork: Task<Void, Never>?
    private var readHandle: TroveMediaReadTask?
    private var held: HeldBytes?
    private var videoBridge: TroveVideoBridge?
    private var backendStream: UniFfiStream<BackendRequest>?
    private var backendReader: Task<Void, Never>?
    private var sourceCloseTask: Task<SourceCloseResult, Never>?
    private var transition: Task<Void, Never>?
    private var wantsOpen = false
    private var wantsLibraryOpen = false
    private var observation = makeUUIDv7()
    private var backgroundTask: UIBackgroundTaskIdentifier = .invalid
    private var remuxExpectedCancellation = false

    var canRead: Bool { isOpen && !transitioning && !reading && !quitting && remuxRequest == nil && selectionKind == .source }
    var canOpen: Bool {
        !isOpen && !transitioning && !quitting
            && (libraryConfiguration == nil || selectedLibraryEntry != nil)
    }
    var canControlVideo: Bool {
        isOpen && !transitioning && !quitting && video != nil && state?.capabilities != nil
            && state?.error == nil && state?.phase != .unsupported
    }
    private var selectedVideoSelection: VideoSelection? {
        if let library, let entry = selectedLibraryEntry, let file = entry.file {
            return .library(owner: ObjectIdentifier(library), itemId: entry.itemId,
                hash: file.hash, size: file.size)
        }
        guard library == nil, libraryConfiguration == nil, let selectedURL else { return nil }
        return .file(selectedURL)
    }
    var canPlayAsVideo: Bool {
        isOpen && !transitioning && !quitting && selectionKind == .source
            && session != nil && sourceCloseTask == nil && shouldAttachMedia
            && selectedVideoSelection != nil && explicitVideoIntent == nil
            && previewRequest == nil && remuxRequest == nil && libraryImage == nil
            && image == nil && comic == nil && video == nil
            && (library == nil || (library?.canBrowse == true && libraryInfo?.representation == .original))
            && state?.error == nil && state?.phase != .closing && state?.phase != .closed
    }
    var explicitVideoError: MediaError? { explicitVideoIntent == nil ? nil : state?.error }
    var previewPending: Bool { previewRequest != nil }
    var canCloseMedia: Bool {
        (isOpen || previewPending || remuxPending || explicitVideoIntent != nil)
            && (!transitioning || previewPending || remuxPending || explicitVideoIntent != nil) && !quitting
    }
    var canRequestLibraryPreview: Bool {
        isOpen && !transitioning && !quitting && library?.canBrowse == true
            && selectionKind == .image && libraryInfo?.representation == .original
            && libraryMedia != nil && libraryImage == nil && selectedLibraryEntry?.file != nil
            && state?.phase != .closing && state?.phase != .closed
    }
    var canOpenLibraryOriginal: Bool {
        !transitioning && !quitting && library?.canBrowse == true
            && selectionKind == .image && selectedLibraryEntry?.file != nil
    }
    private var shouldAttachMedia: Bool {
        wantsOpen && !quitting && previewRequest?.cancelled != true && remuxRequest?.cancelled != true
            && (library == nil || (wantsLibraryOpen && library?.retiring == false
                && library?.state.closing == false && library?.state.closed == false))
    }

    /// Reopen this exact source only after the existing owner has really drained.
    func playAsVideo() {
        guard canPlayAsVideo, let selection = selectedVideoSelection, let session else { return }
        explicitVideoIntent = ExplicitVideoIntent(selection: selection, source: session.snapshot().source)
        startTransition { try await self.closeRuntime() }
    }

    func videoCommand(_ command: MediaCommand) {
        guard canControlVideo else { return }
        do { _ = try session?.command(command: command) }
        catch { hostError = String(describing: error) }
    }

    func setActive(_ active: Bool) {
        guard !quitting else { return }
        if !active && (isOpen || library != nil || transition != nil) { beginBackgroundClose() }
        wantsLibraryOpen = active && libraryConfiguration != nil
        wantsOpen = active && (libraryConfiguration == nil || selectedLibraryEntry != nil)
        if !active {
            explicitVideoIntent = nil
            previewRequest?.cancel()
            remuxRequest?.cancel()
            if remuxRequest != nil { libraryMedia?.beginClose() }
            libraryImage?.beginClose()
            library?.beginClose()
        }
        reconcile()
    }

    func setOpen(_ open: Bool) {
        guard !quitting else { return }
        if open, libraryConfiguration != nil, selectedLibraryEntry == nil { return }
        wantsOpen = open
        if !open {
            explicitVideoIntent = nil
            libraryImage?.beginClose()
        }
        if !open, let remuxRequest {
            remuxRequest.cancel()
            libraryMedia?.beginClose()
        }
        if !open, let previewRequest {
            previewRequest.cancel()
            // A returned Preview may already be undergoing classification.
            libraryMedia?.beginClose()
        }
        if open, libraryConfiguration != nil { wantsLibraryOpen = true }
        reconcile()
    }

    private func reconcile() { startTransition {} }

    /// This serializes platform attachment and disposal, not Library business commands.
    private func startTransition(_ prepare: @escaping @MainActor () async throws -> Void) {
        guard transition == nil else { return }
        // closeRuntime may release the request before throwing its retained first error.
        let remuxOperation = remuxPending || remuxRequest != nil
        transitioning = true
        transition = Task {
            defer {
                previewRequest = nil
                remuxPending = false
                transitioning = false
                transition = nil
                endBackgroundClose()
            }
            do {
                try await prepare()
                try await reconcileRuntime()
            } catch {
                explicitVideoIntent = nil
                let failedRemux = remuxOperation || remuxRequest != nil
                if failedRemux { recordRemuxError(error) }
                else if previewRequest != nil, let first = hostError {
                    hostError = "\(first)\nClose: \(error)"
                } else { hostError = String(describing: error) }
                wantsOpen = false
                if library == nil { wantsLibraryOpen = false }
                do {
                    if library?.retiring == true || !wantsLibraryOpen { try await closeLibraryRuntime() }
                    else { try await closeRuntime() }
                }
                catch {
                    if failedRemux { recordRemuxError(error, cleanup: true) }
                    else { hostError = "\(hostError ?? "")\nClose: \(error)" }
                }
                if failedRemux { showRemuxErrors() }
                lifecycle = failedRemux && hostError == nil ? "Remux cancelled" : "Host operation failed"
            }
        }
    }

    private func reconcileRuntime() async throws {
        while true {
            if let library, library.retiring || !wantsLibraryOpen {
                try await closeLibraryRuntime()
                continue
            }
            if wantsLibraryOpen, library == nil, let configuration = libraryConfiguration {
                lifecycle = "Opening Library"
                hostError = nil
                library = try await LibraryPresentation.open(configuration)
                libraryCloseReport = nil
                libraryImageCloseReport = nil
                libraryImageCloseError = nil
                libraryImagePlatformErrors = []
                lifecycle = "Library open"
                continue
            }
            let openMedia = wantsOpen && (libraryConfiguration == nil || selectedLibraryEntry != nil)
            if openMedia != isOpen {
                if openMedia { try await openRuntime() }
                else { try await closeRuntime() }
                continue
            }
            return
        }
    }

    /// Selection is serialized with closure; security scope lasts through Rust drain.
    func select(_ result: Result<[URL], Error>) {
        guard !transitioning, !quitting else { return }
        do {
            let urls = try result.get()
            guard let first = urls.first else { return }
            selections = Array(NSOrderedSet(array: urls)) as? [URL] ?? urls
            choose(first)
        } catch { hostError = String(describing: error) }
    }

    func choose(_ url: URL) {
        guard !transitioning, !quitting else { return }
        explicitVideoIntent = nil
        wantsOpen = true
        wantsLibraryOpen = false
        libraryConfiguration = nil
        startTransition {
            try await self.closeLibraryRuntime()
            self.selectedURL = url
            self.libraryInfo = nil
        }
    }

    func openLibrary(_ configuration: LibraryConfiguration) {
        guard !transitioning, !quitting else { return }
        explicitVideoIntent = nil
        libraryConfiguration = configuration
        wantsLibraryOpen = true
        wantsOpen = false
        startTransition {
            try await self.closeLibraryRuntime()
            self.selectedLibraryEntry = nil
            self.libraryInfo = nil
            self.selections = []
            self.sourceName = "Select a Library file"
            self.fixture = "Existing Library"
        }
    }

    func chooseLibraryEntry(_ entry: LibraryEntry) {
        guard !transitioning, !quitting, let library, library.canBrowse else { return }
        if entry.kind == .folder {
            library.showDirectory(entry.itemId)
            return
        }
        guard entry.kind == .file, entry.file != nil else { return }
        // Capture the actual rendered row before any await; never refresh its version here.
        explicitVideoIntent = nil
        selectedLibraryEntry = entry
        wantsOpen = true
        startTransition { try await self.closeRuntime() }
    }

    func canProbeLibraryEntry(_ entry: LibraryEntry) -> Bool {
        // Probe determines the content; a display name or MIME is only a renderer hint.
        return entry.kind == .file && entry.file != nil
    }

    var isLibraryRemux: Bool {
        if let info = libraryInfo, case .remux = info.representation { return true }
        return false
    }

    var canSubmitLibraryRemux: Bool {
        guard !transitioning, !quitting, library?.canBrowse == true,
              let request = remuxRequest, request.probe != nil, !request.cancelled,
              library === request.library, !remuxSelection.isEmpty, remuxSelection.count <= 8 else { return false }
        return zip(remuxSelection, remuxSelection.dropFirst()).allSatisfy { pair in pair.0 < pair.1 }
            && remuxSelection.allSatisfy { index in
                remuxStreams.contains { $0.index == index && $0.index <= 127 && $0.kind != .other }
            }
    }

    var canOpenRemuxOriginal: Bool {
        !transitioning && !quitting && library?.canBrowse == true && selectedLibraryEntry?.file != nil
    }

    func selectRemuxStream(_ index: UInt32, selected: Bool) {
        guard !transitioning, !quitting, remuxRequest?.probe != nil,
              let stream = remuxStreams.first(where: { $0.index == index }),
              stream.index <= 127, stream.kind != .other else { return }
        var draft = Set(remuxSelection)
        if selected {
            guard draft.count < 8 || draft.contains(index) else { return }
            draft.insert(index)
        } else { draft.remove(index) }
        // Checkbox order is canonical; no inferred tracks or repaired server requests.
        remuxSelection = draft.sorted()
    }

    func probeLibraryVideo(_ entry: LibraryEntry) {
        guard !transitioning, !quitting, let library, library.canBrowse,
              canProbeLibraryEntry(entry) else { return }
        explicitVideoIntent = nil
        let request = LibraryRemuxRequest(library: library, entry: entry)
        remuxRequest?.cancel()
        remuxRequest = request
        wantsOpen = true
        remuxPending = true
        remuxOutputReceived = false
        remuxError = nil
        remuxCleanupErrors = []
        remuxExpectedCancellation = false
        hostError = nil
        // Publish the cancellation owner before any await, including the previous
        // renderer's drain. A later foreground event cannot revive a cancelled request.
        startTransition {
            try await self.closeRuntime(preservingRemux: request)
            self.selectedLibraryEntry = request.entry
            try self.requireRemuxCurrent(request)
            guard let file = request.entry.file else { throw LibraryError.InvalidInput }
            self.lifecycle = "Opening original for probe"
            let original = try await library.library.openItem(itemId: request.entry.itemId,
                expectedHash: file.hash, expectedSize: file.size)
            request.original = original
            self.libraryMedia = original
            let media = original.media()
            self.holdSource(media)
            self.state = media.snapshot()
            self.libraryInfo = original.info()
            self.sourceName = original.info().displayName
            self.selectionKind = LibraryMediaRoute(info: original.info()).kind
            self.isOpen = true
            // Source-only: neither the image classifier nor a video backend runs on Original.
            try self.requireRemuxCurrent(request)
            self.lifecycle = "Probing video tracks"
            let probe = try await library.library.probeVideo(original: original)
            try self.requireRemuxCurrent(request)
            request.probe = probe
            self.remuxStreams = probe.streams()
            self.remuxSelection = []
            self.lifecycle = "Choose tracks for MP4"
        }
    }

    func submitLibraryRemux() {
        guard canSubmitLibraryRemux, let request = remuxRequest, let probe = request.probe else { return }
        let indices = remuxSelection
        remuxPending = true
        // The Rust invocation retains this exact opaque probe. It is not reusable after replacement.
        request.probe = nil
        startTransition {
            try self.requireRemuxCurrent(request)
            self.lifecycle = "Creating remote MP4"
            let output = try await request.library.library.remoteRemux(probe: probe, streams: indices)
            self.remuxOutputReceived = true
            do {
                try self.requireRemuxCurrent(request)
                // Original was never attached to a renderer. Rust can close it without
                // waiting for a platform pump queued behind this same Remux invocation.
                try await self.closeSourceRuntime()
                try self.requireRemuxCurrent(request)
                self.libraryMedia = output
                let info = output.info()
                self.libraryInfo = info
                self.sourceName = info.displayName
                let route = LibraryMediaRoute(info: info)
                self.selectionKind = route.kind
                let media = output.media()
                self.holdSource(media)
                self.lifecycle = "Opening remux renderer"
                try await self.attachRenderer(media, comicFormat: route.comicFormat,
                    videoContentType: route.videoContentType)
                try self.requireRemuxCurrent(request)
                self.remuxStreams = []
                self.remuxSelection = []
                self.remuxRequest = nil
                self.lifecycle = "Remux source open"
            } catch {
                if self.libraryMedia !== output {
                    // A late returned owner must be drained even when never attached.
                    output.beginClose()
                    do { try await output.close() }
                    catch { self.recordRemuxError(error, cleanup: true) }
                }
                throw error
            }
        }
    }

    func openRemuxOriginal() {
        guard canOpenRemuxOriginal else { return }
        wantsOpen = true
        startTransition { try await self.closeRuntime() }
    }

    private func requireRemuxCurrent(_ request: LibraryRemuxRequest) throws {
        guard remuxRequest === request, library === request.library,
              shouldAttachMedia else {
            request.cancel()
            throw LibraryError.Cancelled
        }
        let view = request.library.library.snapshot()
        guard !view.closing, !view.closed else {
            request.cancel()
            throw LibraryError.Closed
        }
    }

    private func recordRemuxError(_ error: Error, cleanup: Bool = false) {
        if cleanup || remuxError != nil { remuxCleanupErrors.append(error) }
        else {
            remuxError = error
            let code = error as? LibraryError
            remuxExpectedCancellation = remuxRequest?.cancelled == true
                && (code == .Cancelled || code == .Closed)
        }
        showRemuxErrors()
    }

    private func showRemuxErrors() {
        if remuxExpectedCancellation && remuxCleanupErrors.isEmpty { hostError = nil; return }
        var messages = remuxError.map { [String(describing: $0)] } ?? []
        messages += remuxCleanupErrors.map { "Close: \($0)" }
        hostError = messages.isEmpty ? nil : messages.joined(separator: "\n")
    }

    func closeLibrary() {
        guard !quitting else { return }
        explicitVideoIntent = nil
        wantsOpen = false
        wantsLibraryOpen = false
        previewRequest?.cancel()
        remuxRequest?.cancel()
        if remuxRequest != nil { libraryMedia?.beginClose() }
        libraryImage?.beginClose()
        library?.beginClose()
        reconcile()
    }

    func requestLibraryPreview() {
        guard canRequestLibraryPreview, let library, let original = libraryMedia, let session else { return }
        do {
            // Capture before Original closes; the PNG is never a new selection.
            let image = LibraryImagePresentation(selection: try library.library.selectImage(original: original))
            libraryImage = image
            libraryImageCloseReport = nil
            libraryImageCloseError = nil
            libraryImagePlatformErrors = []
            let request = LibraryPreviewRequest(original: original, media: session, image: image)
            previewRequest = request
            hostError = nil
            startTransition { await self.requestLibraryPreview(request, library: library) }
        } catch { hostError = String(describing: error) }
    }

    func openLibraryOriginal() {
        guard canOpenLibraryOriginal else { return }
        // Keep the original rendered row's exact expected hash/size.
        wantsOpen = true
        startTransition { try await self.closeRuntime() }
    }

    private func drainPreviewOriginal(_ request: LibraryPreviewRequest) {
        guard request.drain == nil else { return }
        request.drain = Task { @MainActor in
            guard self.libraryMedia === request.original else {
                request.errors.append("Original selection changed before renderer drain")
                return
            }
            // Drain only Original. Closing the captured image selection here
            // would cancel the very preparePreview operation awaiting this pump.
            do { try await self.closeSourceRuntime() }
            catch {
                request.image.recordOriginalCleanup(error)
                request.errors.append(String(describing: error))
            }
        }
    }

    private func requestLibraryPreview(_ request: LibraryPreviewRequest, library: LibraryPresentation) async {
        lifecycle = "Requesting image preview"
        // This observer is independent of the media reader that closeRuntime joins.
        let observer = Task { @MainActor in
            do {
                for try await next in request.updates {
                    if next.phase == .closing || next.phase == .closed {
                        self.drainPreviewOriginal(request)
                        return
                    }
                }
                if !request.stoppingObserver {
                    request.errors.append("Original media state stream ended before Closing/Closed")
                    request.cancel()
                    self.drainPreviewOriginal(request)
                }
            } catch {
                if request.stoppingObserver && error is CancellationError { return }
                request.errors.append(String(describing: error))
                request.cancel()
                self.drainPreviewOriginal(request)
            }
        }
        var failure: Error?
        do { try await request.image.preparePreview() }
        catch { failure = error }

        if failure != nil || !shouldAttachMedia {
            request.cancel()
            drainPreviewOriginal(request)
        }

        // The stream may coalesce Closing into Closed or deliver after the reply.
        let phase = request.media.snapshot().phase
        if phase == .closing || phase == .closed { drainPreviewOriginal(request) }
        request.stoppingObserver = true
        request.updates.cancel()
        await observer.value
        do { try await request.updates.close() }
        catch {
            request.errors.append(String(describing: error))
            request.cancel()
            drainPreviewOriginal(request)
        }
        await request.drain?.value

        let current = library.library.snapshot()
        if failure == nil && request.errors.isEmpty && self.library === library && shouldAttachMedia
            && !current.closing && !current.closed && !request.image.retiring {
            isOpen = true
            lifecycle = "Library image open"
        } else {
            request.cancel()
            drainPreviewOriginal(request)
            await request.drain?.value
            wantsOpen = false
            do { try await closeRuntime() }
            catch { request.errors.append(String(describing: error)) }
        }
        if let failure { request.errors.insert(String(describing: failure), at: 0) }
        if !request.errors.isEmpty {
            hostError = request.errors.joined(separator: "\n")
            lifecycle = "Preview request failed"
        }
    }

    private func openRuntime() async throws {
        hostError = nil
        lifecycle = "Opening source"
        do {
            let opened: TroveMediaSession
            let comicFormat: ComicFormat?
            let videoContentType: String
            if let library {
                guard let entry = selectedLibraryEntry, let file = entry.file else {
                    throw LibraryError.InvalidInput
                }
                let selected = try await library.library.openItem(itemId: entry.itemId,
                    expectedHash: file.hash, expectedSize: file.size)
                // The selection owns the source even while the renderer holds media().
                libraryMedia = selected
                let info = selected.info()
                libraryInfo = info
                sourceName = info.displayName
                let route = LibraryMediaRoute(info: info)
                selectionKind = route.kind
                comicFormat = route.comicFormat
                videoContentType = route.videoContentType
                opened = selected.media()
            } else {
                guard libraryConfiguration == nil else { throw LibraryError.Closed }
                let url: URL
                if let selectedURL { url = selectedURL }
                else {
                    let sample = try LocalSource.sample()
                    fixture = sample.fixture
                    selectedURL = sample.url
                    url = sample.url
                }
                sourceName = url.lastPathComponent
                selectionKind = MediaSelectionKind(url: url)
                comicFormat = MediaSelectionKind.comicFormat(url: url)
                videoContentType = MediaSelectionKind.videoContentType(url: url)
                if url.startAccessingSecurityScopedResource() { scopedURL = url }
                opened = try await TroveMediaSession.openFile(path: url.path)
            }
            holdSource(opened)
            try await attachRenderer(opened, comicFormat: comicFormat, videoContentType: videoContentType)
        } catch {
            // Once a session exists, the caller drains it through closeRuntime;
            // its source must retain security scope until that cleanup finishes.
            if session == nil { releaseSecurityScope() }
            if library?.retiring == true {
                // A total-close request may cancel open/classification. Reconciliation
                // still drains the retained owner and every accepted late resource.
                if let error = error as? LibraryError {
                    switch error { case .Cancelled, .Closed: return; default: break }
                }
                if let error = error as? MediaError {
                    switch error { case .Cancelled, .Closed: return; default: break }
                }
            }
            throw error
        }
    }

    private func attachRenderer(_ opened: TroveMediaSession, comicFormat: ComicFormat?,
                                videoContentType: String) async throws {
        state = opened.snapshot()
        // A late open remains owned and is drained without attaching a new surface.
        if !shouldAttachMedia {
            isOpen = true
            return
        }
        let explicitVideo = explicitVideoIntent != nil
        if let intent = explicitVideoIntent {
            guard selectedVideoSelection == intent.selection else { throw MediaError.Stale }
            guard opened.snapshot().source == intent.source else { throw MediaError.SourceChanged }
            selectionKind = .video
        }
        observation = makeUUIDv7()
        let identity = observation
        let updates = opened.states()
        stream = updates
        reader = Task { [weak self] in
            do {
                for try await next in updates {
                    guard let self, self.observation == identity else { return }
                    self.state = next
                }
            } catch {
                if let self, self.observation == identity { self.recordRendererError(error) }
            }
        }
        // Automatic classification is unchanged; an explicit video choice has no image fallback.
        var classifiedImage = false
        if !explicitVideo && selectionKind != .comic { classifiedImage = try await isImageSource(media: opened) }
        if !shouldAttachMedia {
            isOpen = true
            return
        }
        if selectionKind == .image || classifiedImage {
            selectionKind = .image
            lastImageState = nil
            image = try ImagePresentation(media: opened) { [weak self] error in
                self?.recordRendererError(error)
            }
        } else if let format = comicFormat {
            comic = ComicPresentation(media: opened, format: format) { [weak self] error in
                self?.recordRendererError(error)
            }
        } else if selectionKind == .video {
            let bridge = TroveVideoBridge(session: opened) { [weak self] error in
                self?.recordRendererError(error)
            }
            let backend = MPVVideoBackend(bridge: bridge)
            let requests = try opened.attachBackend()
            videoBridge = bridge
            video = backend
            backendStream = requests
            backendReader = Task { [weak self] in
                do {
                    for try await request in requests {
                        backend.apply(try bridge.request(request))
                    }
                } catch {
                    self?.recordRendererError(error)
                    // The stream cannot substitute for backend cleanup.
                    if let close = try? opened.command(command: .close), let request = try? bridge.request(close) {
                        backend.apply(request)
                    }
                }
            }
        }
        isOpen = true
        lifecycle = "Source open"
    }

    private func recordRendererError(_ error: Error) {
        if remuxRequest != nil { recordRemuxError(error) }
        else { hostError = String(describing: error) }
    }

    func read() {
        guard canRead, let session else { return }
        releaseBytes()
        hostError = nil
        let snapshot = session.snapshot()
        guard snapshot.source.size > 0 else { readReceipt = "Empty source: 0 bytes"; return }
        do {
            let handle = try session.readAt(generation: snapshot.generation, offset: 0,
                length: UInt32(min(snapshot.source.size, 256 * 1024)), priority: .visible)
            readHandle = handle
            reading = true
            readWork = Task {
                defer { reading = false; readHandle = nil; readWork = nil }
                do {
                    let buffer = try await handle.wait()
                    // Cover the Swift Data and a transient serialization copy separately
                    // from the actual Rust ReadBuffer. Keep the conservative lease alive.
                    let lease = try session.reserveResource(generation: buffer.generation(),
                        kind: .compressed, bytes: UInt64(buffer.length()) * 2, priority: .visible)
                    let candidate = try HeldBytes(buffer: buffer, lease: lease)
                    try lease.finish()
                    try lease.ensureCurrent()
                    guard wantsOpen, let data = candidate.data else { return }
                    held = candidate
                    hasBytes = true
                    let digest = SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
                    readReceipt = "\(data.count) bytes · SHA-256 \(digest)"
                } catch {
                    readReceipt = "Read ended: \(error)"
                    if let failure = error as? MediaError {
                        switch failure {
                        case .Cancelled, .Stale, .Closed: break
                        default: hostError = String(describing: error)
                        }
                    } else { hostError = String(describing: error) }
                }
            }
        } catch { hostError = String(describing: error) }
    }

    func cancelRead() { readHandle?.cancel() }

    func releaseBytes() {
        held = nil
        hasBytes = false
    }

    private func closeRuntime(preservingRemux request: LibraryRemuxRequest? = nil) async throws {
        if remuxRequest !== request { remuxRequest?.cancel() }
        libraryImage?.beginClose()
        var failure: Error?
        do { try await closeSourceRuntime() }
        catch {
            failure = error
            libraryImage?.recordOriginalCleanup(error)
        }
        if let libraryImage {
            do { libraryImageCloseReport = try await libraryImage.close() }
            catch {
                failure = failure ?? error
                libraryImageCloseReport = libraryImage.closeReport
            }
            libraryImagePlatformErrors = libraryImage.platformCleanupErrors
            libraryImageCloseError = libraryImage.ownedCloseError
            self.libraryImage = nil
        }
        if remuxRequest !== request { remuxRequest = nil }
        remuxStreams = []
        remuxSelection = []
        lifecycle = failure == nil ? "Closed" : "Close failed"
        if let failure { throw failure }
    }

    private func closeSourceRuntime() async throws {
        if sourceCloseTask == nil {
            sourceCloseTask = Task { await self.performSourceClose() }
        }
        // Dropping an observer cannot cancel the accepted close or lose its report.
        let result = await sourceCloseTask!.value
        sourceCloseResult = result
        try result.requireSuccess()
    }

    private func holdSource(_ value: TroveMediaSession) {
        session = value
        sourceCloseTask = nil
        sourceCloseResult = nil
    }

    private func performSourceClose() async -> SourceCloseResult {
        lifecycle = "Closing source"
        var host = SourceCloseErrors()
        let hadSource = session != nil
        libraryMedia?.beginClose()
        await thumbnails.close()
        if let image {
            do { try await image.close() } catch { host.append(error: error) }
            lastImageState = image.state
            self.image = nil
        }
        if let comic {
            do { try await comic.close() } catch { host.append(error: error) }
            self.comic = nil
        }
        // Video/source close retains the existing backend acknowledgement contract.
        do {
            if let close = try session?.command(command: .close), let bridge = videoBridge {
                // Direct delivery makes close independent of stream scheduling;
                // duplicate delivery of the same Rust request is harmless.
                video?.apply(try bridge.request(close))
            }
        } catch { host.append(error: error) }
        readHandle?.cancel()
        await readWork?.value
        releaseBytes()
        await backendReader?.value
        let backend = await video?.waitUntilClosed()
        do { try await backendStream?.close() } catch { host.append(error: error) }
        if let backend, !backend.acknowledged {
            // Rust still owns an unreleased backend. Waiting for source.close here
            // would create a cycle; keep the owner and security scope for diagnosis.
            lifecycle = "Source close incomplete"
            return .collected(media: nil, backend: backend, host: host, complete: false)
        }
        backendReader = nil
        backendStream = nil
        video = nil
        videoBridge = nil
        var media: MediaCloseResult?
        do { media = try await session?.close() } catch { host.append(error: error) }
        guard !hadSource || media != nil else {
            lifecycle = "Source close incomplete"
            return .collected(media: nil, backend: backend, host: host, complete: false)
        }
        // Single-media closure never closes the Library, its cache or sibling readers.
        // The Library selection observes the same retained media report, rather
        // than performing another source teardown. Do not merge that report twice.
        do { try await libraryMedia?.close() }
        catch let error as LibraryError {
            // This public method only projects this exact session's retained
            // report. Its scalar error is not another cleanup operation.
            if media?.firstError == nil && (media?.omittedCleanupErrors ?? 0) == 0 {
                host.append(error: error)
            }
        } catch { host.append(error: error) }
        await reader?.value
        do { try await stream?.close() } catch { host.append(error: error) }
        if let session { state = session.snapshot() }
        reader = nil
        stream = nil
        session = nil
        libraryMedia = nil
        readHandle = nil
        readWork = nil
        isOpen = false
        releaseSecurityScope()
        let result = SourceCloseResult.collected(media: media, backend: backend, host: host, complete: true)
        lifecycle = result.firstError == nil && result.omittedCleanupErrors == 0 ? "Closed" : "Close failed"
        return result
    }

    private func closeLibraryRuntime() async throws {
        explicitVideoIntent = nil
        library?.beginClose()
        var failure: Error?
        do { try await closeRuntime() } catch { failure = error }
        if sourceCloseResult?.complete == false {
            // Keep Library/cache/root ownership while a source lacks its full ACK.
            throw failure ?? SourceCloseIssue.incomplete
        }
        if let library {
            // Keep the owner and root scope until pixels, backend Closed, buffers and
            // LibraryMedia have completed. Rust owns cache/Client/Host ordering.
            do { libraryCloseReport = try await library.close() }
            catch { failure = failure ?? error; libraryCloseReport = library.closeReport }
            self.library = nil
        }
        selectedLibraryEntry = nil
        if let failure { throw failure }
    }

    private func releaseSecurityScope() {
        scopedURL?.stopAccessingSecurityScopedResource()
        scopedURL = nil
    }

    private func beginBackgroundClose() {
        guard backgroundTask == .invalid else { return }
        backgroundTask = UIApplication.shared.beginBackgroundTask(withName: "Close media source") { [weak self] in
            guard let self else { return }
            self.hostError = "Background time expired before source cleanup completed"
            self.endBackgroundClose()
        }
    }

    private func endBackgroundClose() {
        guard backgroundTask != .invalid else { return }
        let identifier = backgroundTask
        backgroundTask = .invalid
        UIApplication.shared.endBackgroundTask(identifier)
    }

    #if targetEnvironment(macCatalyst)
    /// The app's Quit command waits for all Rust/source/stream cleanup. System force
    /// termination cannot provide this guarantee and is not used for acceptance.
    func quit() {
        guard !quitting else { return }
        explicitVideoIntent = nil
        quitting = true
        wantsOpen = false
        wantsLibraryOpen = false
        previewRequest?.cancel()
        remuxRequest?.cancel()
        if remuxRequest != nil { libraryMedia?.beginClose() }
        libraryImage?.beginClose()
        library?.beginClose()
        Task {
            await transition?.value
            do {
                try await closeLibraryRuntime()
                endBackgroundClose()
                exit(EXIT_SUCCESS)
            } catch {
                quitting = false
                hostError = "Quit cancelled: \(error)"
            }
        }
    }
    #endif
}
