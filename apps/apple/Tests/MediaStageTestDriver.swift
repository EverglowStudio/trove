import Combine
import CryptoKit
import Foundation
import TroveFfiApple
import UIKit
import WeftMediaApple
@testable import Trove

/// Test-only held byte lease ensuring allocated data outlives its work slot and frees before accounting.
private final class StageTestHeldBytes {
    var data: Data?
    var buffer: TroveMediaBuffer?
    var lease: TroveMediaLease?

    init(buffer: TroveMediaBuffer, lease: TroveMediaLease) throws {
        self.buffer = buffer
        self.lease = lease
        var data = Data(count: Int(buffer.length()))
        try buffer.copyInto(destination: &data)
        self.data = data
    }

    deinit {
        data = nil
        buffer = nil
        lease = nil
    }
}

@MainActor
private final class StageTestPreviewRequest {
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

@MainActor
private final class StageTestRemuxRequest {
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

private enum StageTestVideoSelection: Equatable {
    case library(owner: ObjectIdentifier, itemId: String)
    case file(URL)
}

private struct StageTestExplicitVideoIntent {
    let selection: StageTestVideoSelection
    let source: SourceDescriptor
}

/// Test-only media stage driver wrapping real Rust `TroveMediaSession`, `MPVVideoBackend`,
/// `ImagePresentation`, `LibraryImagePresentation`, `ComicPresentation`, `LibraryPresentation`,
/// and `TroveLibraryVideoProbe` for fixture-driven integration & measurement contract tests.
@MainActor
final class MediaStageTestDriver: ObservableObject, VideoControlsSession {
    @Published private(set) var state: MediaState?
    @Published private var session: TroveMediaSession?
    @Published private(set) var transitioning = false
    @Published private(set) var reading = false
    @Published private(set) var hasBytes = false
    @Published private(set) var hostError: String?
    @Published private(set) var selectionKind = MediaSelectionKind.source
    @Published private(set) var video: MPVVideoBackend?
    @Published private(set) var sourceCloseResult: SourceCloseResult?
    @Published private(set) var image: ImagePresentation?
    @Published private(set) var comic: ComicPresentation?
    @Published private(set) var lastImageState: ImageState?
    @Published private(set) var library: LibraryPresentation?
    @Published private(set) var libraryInfo: LibraryMediaInfo?
    @Published private(set) var libraryCloseReport: LibraryCloseReport?
    @Published private(set) var libraryImage: LibraryImagePresentation?
    @Published private(set) var libraryImageCloseReport: LibraryImageCloseReport?
    @Published private(set) var libraryImageCloseError: Error?
    @Published private(set) var libraryImagePlatformErrors: [Error] = []
    @Published private var previewRequest: StageTestPreviewRequest?
    @Published private var remuxRequest: StageTestRemuxRequest?
    @Published private var explicitVideoIntent: StageTestExplicitVideoIntent?
    @Published private(set) var remuxStreams: [LibraryVideoStream] = []
    @Published private(set) var remuxDraft: LibraryRemuxDraft?
    var remuxSelection: [UInt32] { remuxDraft?.selected ?? [] }
    @Published private(set) var remuxPending = false
    @Published private(set) var remuxOutputReceived = false
    @Published private(set) var remuxError: Error?
    @Published private(set) var remuxCleanupErrors: [Error] = []

    var videoStateChanges: AnyPublisher<Void, Never> {
        objectWillChange.eraseToAnyPublisher()
    }

    private var selectedURL: URL?
    private var libraryConfiguration: LibraryConfiguration?
    private var selectedLibraryEntry: LibraryEntry?
    private var libraryMedia: TroveLibraryMedia?
    private var stream: UniFfiStream<MediaState>?
    private var reader: Task<Void, Never>?
    private var readWork: Task<Void, Never>?
    private var readHandle: TroveMediaReadTask?
    private var held: StageTestHeldBytes?
    private var videoBridge: TroveVideoBridge?
    private var backendStream: UniFfiStream<BackendRequest>?
    private var backendReader: Task<Void, Never>?
    private var sourceCloseTask: Task<SourceCloseResult, Never>?
    private var transition: Task<Void, Never>?
    private var wantsOpen = false
    private var wantsLibraryOpen = false
    private var observation = makeUUIDv7()
    private var remuxExpectedCancellation = false

    var isOpen: Bool { session != nil || libraryImage != nil }
    var canRead: Bool { isOpen && !transitioning && !reading && remuxRequest == nil && selectionKind == .source }
    var canControlVideo: Bool { isOpen && !transitioning && video != nil && state?.canControlVideo == true }
    var explicitVideoError: MediaError? { explicitVideoIntent == nil ? nil : state?.error }
    var previewPending: Bool { previewRequest != nil }
    var canCloseMedia: Bool {
        (isOpen || previewPending || remuxPending || explicitVideoIntent != nil)
            && (!transitioning || previewPending || remuxPending || explicitVideoIntent != nil)
    }

    private var selectedVideoSelection: StageTestVideoSelection? {
        if let library, let entry = selectedLibraryEntry, entry.file != nil {
            return .library(owner: ObjectIdentifier(library), itemId: entry.itemId)
        }
        guard library == nil, libraryConfiguration == nil, let selectedURL else { return nil }
        return .file(selectedURL)
    }

    var canPlayAsVideo: Bool {
        isOpen && !transitioning && selectionKind == .source
            && session != nil && sourceCloseTask == nil && shouldAttachMedia
            && selectedVideoSelection != nil && explicitVideoIntent == nil
            && previewRequest == nil && remuxRequest == nil && libraryImage == nil
            && image == nil && comic == nil && video == nil
            && (library == nil || library?.canBrowse == true) && state?.canPlayAsVideo == true
    }

    var canRequestLibraryPreview: Bool {
        isOpen && !transitioning && library?.canBrowse == true
            && selectionKind == .image && libraryInfo?.representation == .original
            && libraryMedia != nil && libraryImage == nil && selectedLibraryEntry?.file != nil
            && state?.phase != .closing && state?.phase != .closed
    }

    var canOpenLibraryOriginal: Bool {
        !transitioning && library?.canBrowse == true
            && selectionKind == .image && selectedLibraryEntry?.file != nil
    }

    var isLibraryRemux: Bool {
        if let info = libraryInfo, case .remux = info.representation { return true }
        return false
    }

    var canSubmitLibraryRemux: Bool {
        guard !transitioning, library?.canBrowse == true,
              let request = remuxRequest, request.probe != nil, !request.cancelled,
              library === request.library else { return false }
        return remuxDraft?.canSubmit == true
    }

    var canOpenRemuxOriginal: Bool {
        !transitioning && library?.canBrowse == true && selectedLibraryEntry?.file != nil
    }

    private var shouldAttachMedia: Bool {
        wantsOpen && previewRequest?.cancelled != true && remuxRequest?.cancelled != true
            && (library == nil || (wantsLibraryOpen && library?.retiring == false
                && library?.state.closing == false && library?.state.closed == false))
    }

    func playAsVideo() {
        guard canPlayAsVideo, let selection = selectedVideoSelection, let session else { return }
        explicitVideoIntent = StageTestExplicitVideoIntent(selection: selection, source: session.snapshot().source)
        startTransition { try await self.closeRuntime() }
    }

    func videoCommand(_ command: MediaCommand) {
        guard canControlVideo else { return }
        do { _ = try session?.command(command: command) }
        catch { hostError = String(describing: error) }
    }

    func setActive(_ active: Bool) {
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
        startTransition {}
    }

    func setOpen(_ open: Bool) {
        if open, libraryConfiguration != nil, selectedLibraryEntry == nil { return }
        wantsOpen = open
        if !open {
            explicitVideoIntent = nil
            libraryImage?.beginClose()
            if let remuxRequest { remuxRequest.cancel(); libraryMedia?.beginClose() }
            if let previewRequest { previewRequest.cancel(); libraryMedia?.beginClose() }
        }
        if open, libraryConfiguration != nil { wantsLibraryOpen = true }
        startTransition {}
    }

    func choose(_ url: URL) {
        guard !transitioning else { return }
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
        guard !transitioning else { return }
        explicitVideoIntent = nil
        libraryConfiguration = configuration
        wantsLibraryOpen = true
        wantsOpen = false
        startTransition {
            try await self.closeLibraryRuntime()
            self.selectedLibraryEntry = nil
            self.libraryInfo = nil
        }
    }

    func chooseLibraryEntry(_ entry: LibraryEntry) {
        guard !transitioning, let library, library.canBrowse else { return }
        if entry.kind == .folder { library.showDirectory(entry.itemId); return }
        guard entry.kind == .file, entry.file != nil else { return }
        explicitVideoIntent = nil
        selectedLibraryEntry = entry
        wantsOpen = true
        startTransition { try await self.closeRuntime() }
    }

    func selectRemuxStream(_ index: UInt32, selected: Bool) {
        guard !transitioning, let probe = remuxRequest?.probe,
              remuxDraft?.selectable.contains(index) == true else { return }
        var draft = Set(remuxSelection)
        if selected { draft.insert(index) } else { draft.remove(index) }
        remuxDraft = probe.remuxDraft(streams: Array(draft))
    }

    func canProbeLibraryEntry(_ entry: LibraryEntry) -> Bool {
        // Probe determines the content; a display name or MIME is only a renderer hint.
        return entry.kind == .file && entry.file != nil
    }

    func probeLibraryVideo(_ entry: LibraryEntry) {
        guard !transitioning, let library, library.canBrowse, canProbeLibraryEntry(entry) else { return }
        explicitVideoIntent = nil
        let request = StageTestRemuxRequest(library: library, entry: entry)
        remuxRequest?.cancel()
        remuxRequest = request
        wantsOpen = true
        remuxPending = true
        remuxOutputReceived = false
        remuxError = nil
        remuxCleanupErrors = []
        remuxExpectedCancellation = false
        hostError = nil
        startTransition {
            try await self.closeRuntime(preservingRemux: request)
            self.selectedLibraryEntry = request.entry
            try self.requireRemuxCurrent(request)
            guard request.entry.file != nil else { throw LibraryError.InvalidInput }
            let original = try await library.library.openEntry(entry: request.entry)
            request.original = original
            self.libraryMedia = original
            let media = original.media()
            self.holdSource(media)
            self.state = media.snapshot()
            self.libraryInfo = original.info()
            self.selectionKind = mediaSelectionHint(hint: MediaFileHint(info: original.info()))
            try self.requireRemuxCurrent(request)
            let probe = try await library.library.probeVideo(original: original)
            try self.requireRemuxCurrent(request)
            request.probe = probe
            self.remuxStreams = probe.streams()
            self.remuxDraft = probe.remuxDraft(streams: [])
        }
    }

    func submitLibraryRemux() {
        guard canSubmitLibraryRemux, let request = remuxRequest, let probe = request.probe else { return }
        let indices = remuxSelection
        remuxPending = true
        request.probe = nil
        startTransition {
            try self.requireRemuxCurrent(request)
            let output = try await request.library.library.remoteRemux(probe: probe, streams: indices)
            self.remuxOutputReceived = true
            do {
                try self.requireRemuxCurrent(request)
                try await self.closeSourceRuntime()
                try self.requireRemuxCurrent(request)
                self.libraryMedia = output
                let info = output.info()
                self.libraryInfo = info
                let media = output.media()
                self.holdSource(media)
                try await self.attachRenderer(media, hint: MediaFileHint(info: info))
                try self.requireRemuxCurrent(request)
                self.remuxStreams = []
                self.remuxDraft = nil
                self.remuxRequest = nil
            } catch {
                if self.libraryMedia !== output {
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

    func closeLibrary() {
        explicitVideoIntent = nil
        wantsOpen = false
        wantsLibraryOpen = false
        previewRequest?.cancel()
        remuxRequest?.cancel()
        if remuxRequest != nil { libraryMedia?.beginClose() }
        libraryImage?.beginClose()
        library?.beginClose()
        startTransition {}
    }

    func requestLibraryPreview() {
        guard canRequestLibraryPreview, let library, let original = libraryMedia, let session else { return }
        do {
            let image = LibraryImagePresentation(selection: try library.library.selectImage(original: original))
            libraryImage = image
            libraryImageCloseReport = nil
            libraryImageCloseError = nil
            libraryImagePlatformErrors = []
            let request = StageTestPreviewRequest(original: original, media: session, image: image)
            previewRequest = request
            hostError = nil
            startTransition { await self.runPreviewRequest(request, library: library) }
        } catch { hostError = String(describing: error) }
    }

    func openLibraryOriginal() {
        guard canOpenLibraryOriginal else { return }
        wantsOpen = true
        startTransition { try await self.closeRuntime() }
    }

    func read() {
        guard canRead, let session else { return }
        releaseBytes()
        hostError = nil
        let snapshot = session.snapshot()
        guard snapshot.source.size > 0 else { return }
        do {
            let handle = try session.readAt(
                generation: snapshot.generation, offset: 0,
                length: UInt32(min(snapshot.source.size, 256 * 1024)), priority: .visible
            )
            readHandle = handle
            reading = true
            readWork = Task {
                defer { reading = false; readHandle = nil; readWork = nil }
                do {
                    let buffer = try await handle.wait()
                    let lease = try session.reserveResource(
                        generation: buffer.generation(), kind: .compressed,
                        bytes: UInt64(buffer.length()) * 2, priority: .visible
                    )
                    let candidate = try StageTestHeldBytes(buffer: buffer, lease: lease)
                    try lease.finish()
                    try lease.ensureCurrent()
                    guard wantsOpen, candidate.data != nil else { return }
                    held = candidate
                    hasBytes = true
                } catch {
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

    func releaseBytes() {
        held = nil
        hasBytes = false
    }

    // MARK: - Transition & Lifecycle Internals

    private func startTransition(_ prepare: @escaping @MainActor () async throws -> Void) {
        guard transition == nil else { return }
        let remuxOperation = remuxPending || remuxRequest != nil
        transitioning = true
        transition = Task {
            defer {
                previewRequest = nil
                remuxPending = false
                transitioning = false
                transition = nil
            }
            do {
                try await prepare()
                try await reconcileRuntime()
            } catch {
                explicitVideoIntent = nil
                let failedRemux = remuxOperation || remuxRequest != nil
                if failedRemux { recordRemuxError(error) }
                else if previewRequest != nil, let first = hostError { hostError = "\(first)\nClose: \(error)" }
                else { hostError = String(describing: error) }
                wantsOpen = false
                if library == nil { wantsLibraryOpen = false }
                do {
                    if library?.retiring == true || !wantsLibraryOpen { try await closeLibraryRuntime() }
                    else { try await closeRuntime() }
                } catch {
                    if failedRemux { recordRemuxError(error, cleanup: true) }
                    else { hostError = "\(hostError ?? "")\nClose: \(error)" }
                }
                if failedRemux { showRemuxErrors() }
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
                hostError = nil
                library = try await LibraryPresentation.open(configuration)
                libraryCloseReport = nil
                libraryImageCloseReport = nil
                libraryImageCloseError = nil
                libraryImagePlatformErrors = []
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

    private func requireRemuxCurrent(_ request: StageTestRemuxRequest) throws {
        guard remuxRequest === request, library === request.library, shouldAttachMedia else {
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
            remuxExpectedCancellation = remuxRequest?.cancelled == true && (code == .Cancelled || code == .Closed)
        }
        showRemuxErrors()
    }

    private func showRemuxErrors() {
        if remuxExpectedCancellation && remuxCleanupErrors.isEmpty { hostError = nil; return }
        var messages = remuxError.map { [String(describing: $0)] } ?? []
        messages += remuxCleanupErrors.map { "Close: \($0)" }
        hostError = messages.isEmpty ? nil : messages.joined(separator: "\n")
    }

    private func drainPreviewOriginal(_ request: StageTestPreviewRequest) {
        guard request.drain == nil else { return }
        request.drain = Task { @MainActor in
            guard self.libraryMedia === request.original else {
                request.errors.append("Original selection changed before renderer drain")
                return
            }
            do { try await self.closeSourceRuntime() }
            catch {
                request.image.recordOriginalCleanup(error)
                request.errors.append(String(describing: error))
            }
        }
    }

    private func runPreviewRequest(_ request: StageTestPreviewRequest, library: LibraryPresentation) async {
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
        if !(failure == nil && request.errors.isEmpty && self.library === library && shouldAttachMedia
            && !current.closing && !current.closed && !request.image.retiring)
        {
            request.cancel()
            drainPreviewOriginal(request)
            await request.drain?.value
            wantsOpen = false
            do { try await closeRuntime() }
            catch { request.errors.append(String(describing: error)) }
        }
        if let failure { request.errors.insert(String(describing: failure), at: 0) }
        if !request.errors.isEmpty { hostError = request.errors.joined(separator: "\n") }
    }

    private func openRuntime() async throws {
        hostError = nil
        do {
            let opened: TroveMediaSession
            let hint: MediaFileHint
            if let library {
                guard let entry = selectedLibraryEntry, entry.file != nil else { throw LibraryError.InvalidInput }
                let selected = try await library.library.openEntry(entry: entry)
                libraryMedia = selected
                let info = selected.info()
                libraryInfo = info
                hint = MediaFileHint(info: info)
                opened = selected.media()
            } else {
                guard libraryConfiguration == nil, let url = selectedURL else { throw LibraryError.Closed }
                hint = MediaFileHint(name: url.lastPathComponent, mediaType: nil)
                opened = try await TroveMediaSession.openFile(path: url.path)
            }
            holdSource(opened)
            try await attachRenderer(opened, hint: hint)
        } catch {
            if library?.retiring == true {
                if let error = error as? LibraryError, error == .Cancelled || error == .Closed { return }
                if let error = error as? MediaError, error == .Cancelled || error == .Closed { return }
            }
            throw error
        }
    }

    private func attachRenderer(_ opened: TroveMediaSession, hint: MediaFileHint) async throws {
        state = opened.snapshot()
        guard shouldAttachMedia else { return }
        let intent = explicitVideoIntent
        if let intent, selectedVideoSelection != intent.selection { throw MediaError.Stale }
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
        let route = try await opened.selectReader(hint: hint, explicitVideo: intent?.source)
        guard shouldAttachMedia else { return }
        selectionKind = route
        switch route {
        case .source:
            break
        case .image:
            lastImageState = nil
            image = try ImagePresentation(media: opened) { [weak self] error in self?.recordRendererError(error) }
        case let .comic(format):
            comic = ComicPresentation(media: opened, format: format) { [weak self] error in self?.recordRendererError(error) }
        case .video:
            let bridge = TroveVideoBridge(session: opened) { [weak self] error in self?.recordRendererError(error) }
            let backend = MPVVideoBackend(bridge: bridge)
            let requests = try opened.attachBackend()
            videoBridge = bridge
            video = backend
            backendStream = requests
            backendReader = Task { [weak self] in
                do {
                    for try await request in requests { backend.apply(try bridge.request(request)) }
                } catch {
                    self?.recordRendererError(error)
                    if let close = try? opened.command(command: .close), let request = try? bridge.request(close) {
                        backend.apply(request)
                    }
                }
            }
        }
    }

    private func recordRendererError(_ error: Error) {
        if remuxRequest != nil { recordRemuxError(error) }
        else { hostError = String(describing: error) }
    }

    private func closeRuntime(preservingRemux request: StageTestRemuxRequest? = nil) async throws {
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
        remuxDraft = nil
        if let failure { throw failure }
    }

    private func closeSourceRuntime() async throws {
        if sourceCloseTask == nil { sourceCloseTask = Task { await self.performSourceClose() } }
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
        var host = SourceCloseErrors()
        let hadSource = session != nil
        libraryMedia?.beginClose()
        if let image {
            do { try await image.close() } catch { host.append(error: error) }
            lastImageState = image.state
            self.image = nil
        }
        if let comic {
            do { try await comic.close() } catch { host.append(error: error) }
            self.comic = nil
        }
        do {
            if let close = try session?.command(command: .close), let bridge = videoBridge {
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
            return .collected(media: nil, backend: backend, host: host, complete: false)
        }
        backendReader = nil
        backendStream = nil
        video = nil
        videoBridge = nil
        var media: MediaCloseResult?
        do { media = try await session?.close() } catch { host.append(error: error) }
        guard !hadSource || media != nil else {
            return .collected(media: nil, backend: backend, host: host, complete: false)
        }
        do { try await libraryMedia?.close() }
        catch let error as LibraryError {
            if media?.firstError == nil && (media?.omittedCleanupErrors ?? 0) == 0 { host.append(error: error) }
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
        return SourceCloseResult.collected(media: media, backend: backend, host: host, complete: true)
    }

    private func closeLibraryRuntime() async throws {
        explicitVideoIntent = nil
        library?.beginClose()
        var failure: Error?
        do { try await closeRuntime() } catch { failure = error }
        if sourceCloseResult?.complete == false {
            throw failure ?? SourceCloseIssue.incomplete
        }
        if let library {
            do { libraryCloseReport = try await library.close() }
            catch { failure = failure ?? error; libraryCloseReport = library.closeReport }
            self.library = nil
        }
        selectedLibraryEntry = nil
        if let failure { throw failure }
    }
}
