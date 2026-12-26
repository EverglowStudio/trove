import AVFoundation
import TroveFfiApple
import UIKit

/// The display link must not keep a removed view or its Rust session alive.
@MainActor
private final class VideoFrameDriver: NSObject {
    weak var owner: NativeVideoBackend?

    @objc func tick(_ link: CADisplayLink) {
        guard let owner else { link.invalidate(); return }
        owner.draw(link)
    }
}

@MainActor
final class NativeVideoBackend {
    private let session: TroveMediaSession
    private let presenter: TroveMetalPresenter
    private let surface: VideoSurface.SurfaceView
    private let onError: (Error) -> Void
    private var link: CADisplayLink?
    private var audioUpdate: Task<Bool, Never>?
    private var drain: Task<MediaCloseResult, Error>?
    private(set) var acknowledgedAudio: (muted: Bool, volume: Double)?
    let layer: CAMetalLayer

    private init(session: TroveMediaSession, presenter: TroveMetalPresenter, layer: CAMetalLayer,
                 surface: VideoSurface.SurfaceView, onError: @escaping (Error) -> Void) {
        self.session = session
        self.presenter = presenter
        self.layer = layer
        self.surface = surface
        self.onError = onError
    }

    static func open(session: TroveMediaSession, surface: VideoSurface.SurfaceView,
                     onError: @escaping (Error) -> Void) async throws -> NativeVideoBackend {
        let backend = try await open(session: session, surface: surface, onError: onError) { size, channels in
            try await session.presentNative(width: size.width, height: size.height, scale: size.scale,
                                            outputChannels: channels)
        }
        panes.add(backend)
        return backend
    }

    static func open(playback: TroveOnlinePlayback, surface: VideoSurface.SurfaceView,
                     onError: @escaping (Error) -> Void) async throws -> NativeVideoBackend {
        try await open(session: playback.media(), surface: surface, onError: onError) { size, channels in
            try await playback.present(width: size.width, height: size.height, scale: size.scale,
                                       outputChannels: channels)
        }
    }

    private static func open(
        session: TroveMediaSession, surface: VideoSurface.SurfaceView, onError: @escaping (Error) -> Void,
        present: ((width: UInt32, height: UInt32, scale: Double), UInt32) async throws -> TroveMetalPresenter
    ) async throws -> NativeVideoBackend {
        let channels = try await MediaAudioRoute.shared.activate()
        try Task.checkCancellation()
        let presenter = try await present(surface.pixelDimensions, channels)
        guard let pointer = UnsafeRawPointer(bitPattern: UInt(presenter.retainedLayer())) else {
            try await presenter.close().requireSuccess()
            throw MediaError.Backend
        }
        let layer = Unmanaged<CAMetalLayer>.fromOpaque(pointer).takeRetainedValue()
        return NativeVideoBackend(session: session, presenter: presenter, layer: layer,
                                  surface: surface, onError: onError)
    }

    func command(_ command: MediaCommand) throws {
        guard drain == nil else { throw MediaError.Closed }
        _ = try session.command(command: command)
    }

    func refreshComments() async throws {
        guard drain == nil else { throw MediaError.Closed }
        try await presenter.refreshComments()
    }

    func renderReport() -> MediaRenderReport { presenter.renderReport() }

    func pictureLayer() throws -> AVSampleBufferDisplayLayer {
        guard drain == nil,
              let pointer = UnsafeRawPointer(bitPattern: UInt(try presenter.retainedPipLayer())) else {
            throw MediaError.Closed
        }
        return Unmanaged<AVSampleBufferDisplayLayer>.fromOpaque(pointer).takeRetainedValue()
    }

    func setPictureInPicture(_ enabled: Bool) throws {
        guard let link, drain == nil else { throw MediaError.Closed }
        try presenter.setPipEnabled(enabled: enabled)
        link.isPaused = enabled
    }

    func mount() {
        guard link == nil, drain == nil else { return }
        surface.setVideoLayer(layer)
        let driver = VideoFrameDriver()
        driver.owner = self
        let link = CADisplayLink(target: driver, selector: #selector(VideoFrameDriver.tick(_:)))
        self.link = link
        link.add(to: .main, forMode: .common)
    }

    fileprivate func draw(_ clock: CADisplayLink) {
        guard clock === link, surface.videoLayer === layer, !surface.bounds.isEmpty else { return }
        let size = surface.pixelDimensions
        do {
            try presenter.draw(width: size.width, height: size.height, scale: size.scale,
                               delay: min(1, max(0, clock.targetTimestamp - CACurrentMediaTime())),
                               headroom: Float(surface.window?.windowScene?.screen.potentialEDRHeadroom ?? 0))
        } catch {
            stopDrawing()
            onError(error)
            Task { _ = try? await close() }
        }
    }

    // Workspace focus can change underneath a full-screen player. Keep the
    // latest requested gain and restore it only after the last player drains.
    private static let panes = NSHashTable<NativeVideoBackend>.weakObjects()
    private static let foreground = NSHashTable<FullScreenAudio>.weakObjects()
    private var requestedAudio: (muted: Bool, volume: Double)?

    @MainActor
    final class FullScreenAudio {
        func setActive(_ active: Bool) async {
            let foreground = NativeVideoBackend.foreground
            guard active != foreground.contains(self) else { return }
            if active { foreground.add(self) } else { foreground.remove(self) }
            for pane in NativeVideoBackend.panes.allObjects {
                if let audio = pane.requestedAudio {
                    await pane.setAudio(muted: audio.muted, volume: audio.volume)
                }
            }
        }
    }

    // A focus hand-off can interrupt the initial volume update. Preserve
    // order across actor suspension and wait for the native mute receipt.
    @discardableResult
    func setAudio(muted: Bool, volume: Double) async -> Bool {
        requestedAudio = (muted, volume)
        let muted = muted || (Self.panes.contains(self) && Self.foreground.anyObject != nil)
        let previous = audioUpdate
        let update = Task { @MainActor [self] in
            _ = await previous?.value
            if let drain {
                _ = await drain.result
                return false
            }
            do {
                try await presenter.setAudio(muted: muted, volume: volume)
                acknowledgedAudio = (muted, volume)
                return true
            } catch {
                if drain == nil { onError(error) }
                _ = try? await close()
                return false
            }
        }
        audioUpdate = update
        return await update.value
    }

    func stopDrawing() {
        link?.invalidate()
        link = nil
        if surface.videoLayer === layer { surface.setVideoLayer(nil) }
    }

    func close() async throws -> MediaCloseResult {
        if let drain { return try await drain.value }
        stopDrawing()
        // Keep the mute barrier in place until the session has acknowledged close.
        let owner = Task { [presenter] in try await presenter.close() }
        drain = owner
        defer { Self.panes.remove(self) }
        return try await owner.value
    }
}

extension UIView {
    var pixelDimensions: (width: UInt32, height: UInt32, scale: Double) {
        let scale = max(1, traitCollection.displayScale)
        return (UInt32(max(1, bounds.width * scale)), UInt32(max(1, bounds.height * scale)), Double(scale))
    }
}
