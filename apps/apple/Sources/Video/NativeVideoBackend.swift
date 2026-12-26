import AVFAudio
import TroveFfiApple
import UIKit

/// The display link must not keep a removed pane or its Rust session alive.
@MainActor
private final class PaneFrameDriver: NSObject {
    weak var owner: NativeVideoBackend?

    @objc func tick(_ link: CADisplayLink) {
        guard let owner else { link.invalidate(); return }
        owner.draw(link)
    }
}

@MainActor
final class NativeVideoBackend {
    private let presenter: TroveMetalPresenter
    private let surface: VideoSurface.SurfaceView
    private let onError: (Error) -> Void
    private var link: CADisplayLink?
    private var audioUpdate: Task<Bool, Never>?
    private var drain: Task<MediaCloseResult, Error>?
    private(set) var acknowledgedAudio: (muted: Bool, volume: Double)?
    let layer: CAMetalLayer

    private init(presenter: TroveMetalPresenter, layer: CAMetalLayer,
                 surface: VideoSurface.SurfaceView, onError: @escaping (Error) -> Void) {
        self.presenter = presenter
        self.layer = layer
        self.surface = surface
        self.onError = onError
    }

    static func open(session: TroveMediaSession, surface: VideoSurface.SurfaceView,
                     onError: @escaping (Error) -> Void) async throws -> NativeVideoBackend {
        // Audio focus belongs to the workspace. Retiring one pane must not
        // deactivate the shared session while another pane is playing.
        let channels = try MediaAudioRoute.activate()
        let size = surface.pixelDimensions
        let presenter = try await session.presentNative(width: size.width, height: size.height, scale: size.scale,
                                                        outputChannels: channels)
        guard let pointer = UnsafeRawPointer(bitPattern: UInt(presenter.retainedLayer())) else {
            try await presenter.close().requireSuccess()
            throw MediaError.Backend
        }
        let layer = Unmanaged<CAMetalLayer>.fromOpaque(pointer).takeRetainedValue()
        return NativeVideoBackend(presenter: presenter, layer: layer, surface: surface, onError: onError)
    }

    func mount() {
        guard link == nil, drain == nil else { return }
        surface.setVideoLayer(layer)
        let driver = PaneFrameDriver()
        driver.owner = self
        let link = CADisplayLink(target: driver, selector: #selector(PaneFrameDriver.tick(_:)))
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

    // A focus hand-off can interrupt the initial volume update. Preserve
    // order across actor suspension and wait for the native mute receipt.
    @discardableResult
    func setAudio(muted: Bool, volume: Double) async -> Bool {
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
        // Cancellation of the pane's attach task cannot cancel the close receipt.
        let owner = Task { [presenter] in try await presenter.close() }
        drain = owner
        return try await owner.value
    }
}

private extension VideoSurface.SurfaceView {
    var pixelDimensions: (width: UInt32, height: UInt32, scale: Double) {
        let scale = max(1, traitCollection.displayScale)
        return (UInt32(max(1, bounds.width * scale)), UInt32(max(1, bounds.height * scale)), Double(scale))
    }
}
