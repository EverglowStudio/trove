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
    @Published private(set) var video: AppleVideoBackend?
    @Published private(set) var image: ImagePresentation?
    @Published private(set) var comic: ComicPresentation?
    @Published private(set) var lastImageState: ImageState?
    @Published private(set) var selections: [URL] = []
    let thumbnails = FileThumbnails()

    private var selectedURL: URL?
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
    private var transition: Task<Void, Never>?
    private var wantsOpen = false
    private var observation = UUID()
    private var backgroundTask: UIBackgroundTaskIdentifier = .invalid

    var canRead: Bool { isOpen && !transitioning && !reading && !quitting && selectionKind == .source }
    var canControlVideo: Bool {
        isOpen && !transitioning && !quitting && video != nil && state?.capabilities != nil
            && state?.error == nil && state?.phase != .unsupported
    }

    func videoCommand(_ command: MediaCommand) {
        guard canControlVideo else { return }
        do { _ = try session?.command(command: command) }
        catch { hostError = String(describing: error) }
    }

    func setActive(_ active: Bool) {
        guard !quitting else { return }
        if !active && (isOpen || transition != nil) { beginBackgroundClose() }
        setOpen(active)
    }

    func setOpen(_ open: Bool) {
        guard !quitting else { return }
        wantsOpen = open
        reconcile()
    }

    private func reconcile() {
        guard transition == nil else { return }
        transitioning = true
        transition = Task {
            defer {
                transitioning = false
                transition = nil
                endBackgroundClose()
            }
            while wantsOpen != isOpen {
                do {
                    if wantsOpen { try await openRuntime() }
                    else { try await closeRuntime() }
                } catch {
                    hostError = String(describing: error)
                    wantsOpen = false
                    if session != nil {
                        do { try await closeRuntime() }
                        catch { hostError = "\(hostError ?? "")\nClose: \(error)" }
                    }
                    lifecycle = "Host operation failed"
                    break
                }
            }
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
        wantsOpen = true
        transitioning = true
        transition = Task {
            defer {
                transitioning = false
                transition = nil
                endBackgroundClose()
            }
            do {
                try await closeRuntime()
                selectedURL = url
                while wantsOpen != isOpen {
                    if wantsOpen { try await openRuntime() }
                    else { try await closeRuntime() }
                }
            } catch {
                hostError = String(describing: error)
                wantsOpen = false
                do { try await closeRuntime() }
                catch { hostError = "\(hostError ?? "")\nClose: \(error)" }
            }
        }
    }

    private func openRuntime() async throws {
        hostError = nil
        lifecycle = "Opening source"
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
        if url.startAccessingSecurityScopedResource() { scopedURL = url }
        do {
            let opened = try await TroveMediaSession.openFile(path: url.path)
            session = opened
            observation = UUID()
            let identity = observation
            state = opened.snapshot()
            let updates = opened.states()
            stream = updates
            reader = Task { [weak self] in
                do {
                    for try await next in updates {
                        guard let self, self.observation == identity else { return }
                        self.state = next
                    }
                } catch {
                    if let self, self.observation == identity { self.hostError = String(describing: error) }
                }
            }
            // Classification precedes video attachment. Failure stays on this source.
            var classifiedImage = false
            if selectionKind != .comic { classifiedImage = try await isImageSource(media: opened) }
            if selectionKind == .image || classifiedImage {
                selectionKind = .image
                lastImageState = nil
                image = try ImagePresentation(media: opened) { [weak self] error in
                    self?.hostError = String(describing: error)
                }
            } else if let format = MediaSelectionKind.comicFormat(url: url) {
                comic = ComicPresentation(media: opened, format: format) { [weak self] error in
                    self?.hostError = String(describing: error)
                }
            } else if selectionKind == .video {
                let bridge = TroveVideoBridge(session: opened) { [weak self] error in
                    self?.hostError = String(describing: error)
                }
                let backend = AppleVideoBackend(bridge: bridge,
                    contentType: MediaSelectionKind.videoContentType(url: url))
                let requests = try opened.attachBackend()
                videoBridge = bridge
                video = backend
                backendStream = requests
                backendReader = Task { [weak self] in
                    do {
                        for try await request in requests {
                            backend.submit(try bridge.request(request))
                        }
                    } catch {
                        self?.hostError = String(describing: error)
                        // The stream cannot substitute for backend cleanup.
                        if let close = try? opened.command(command: .close), let request = try? bridge.request(close) {
                            backend.submit(request)
                        }
                    }
                }
            }
            isOpen = true
            lifecycle = "Source open"
        } catch {
            // Once a session exists, the caller drains it through closeRuntime;
            // its source must retain security scope until that cleanup finishes.
            if session == nil { releaseSecurityScope() }
            throw error
        }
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

    private func closeRuntime() async throws {
        lifecycle = "Closing source"
        var failure: Error?
        await thumbnails.close()
        if let image {
            do { try await image.close() } catch { failure = error }
            lastImageState = image.state
            self.image = nil
        }
        if let comic {
            do { try await comic.close() } catch { failure = failure ?? error }
            self.comic = nil
        }
        // Video/source close retains the existing backend acknowledgement contract.
        do {
            if let close = try session?.command(command: .close), let bridge = videoBridge {
                // Direct delivery makes close independent of stream scheduling;
                // duplicate delivery of the same Rust request is harmless.
                video?.submit(try bridge.request(close))
            }
        } catch { failure = failure ?? error }
        readHandle?.cancel()
        await readWork?.value
        releaseBytes()
        await backendReader?.value
        await video?.waitUntilClosed()
        do { try await backendStream?.close() } catch { failure = failure ?? error }
        backendReader = nil
        backendStream = nil
        video = nil
        videoBridge = nil
        do { try await session?.close() } catch { failure = failure ?? error }
        await reader?.value
        do { try await stream?.close() } catch { failure = failure ?? error }
        if let session { state = session.snapshot() }
        reader = nil
        stream = nil
        session = nil
        readHandle = nil
        readWork = nil
        isOpen = false
        releaseSecurityScope()
        lifecycle = failure == nil ? "Closed" : "Close failed"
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
        quitting = true
        wantsOpen = false
        Task {
            await transition?.value
            do {
                try await closeRuntime()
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
