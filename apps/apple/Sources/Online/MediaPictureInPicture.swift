#if TROVE_LIBERIKA
import AVKit
import UIKit

/// Owns the system presentation only. The sample-buffer layer, clock observations,
/// playback commands and audio all belong to the same Rust media session.
@MainActor
final class MediaPictureInPicture: NSObject, @MainActor AVPictureInPictureControllerDelegate,
    @MainActor AVPictureInPictureSampleBufferPlaybackDelegate {
    private let layer: AVSampleBufferDisplayLayer
    private var controller: AVPictureInPictureController?
    private let clock: CMTimebase
    private let play: (Bool) -> Void
    private let skip: (Int64) -> Void
    private let end: (Bool) -> Void
    private var preparing: Task<Void, Never>?
    private var requested = false
    private var paused = false
    private var duration: CMTime = .invalid

    init?(layer: AVSampleBufferDisplayLayer, play: @escaping (Bool) -> Void,
          skip: @escaping (Int64) -> Void, end: @escaping (Bool) -> Void) {
        guard AVPictureInPictureController.isPictureInPictureSupported() else { return nil }
        var timebase: CMTimebase?
        guard CMTimebaseCreateWithSourceClock(allocator: kCFAllocatorDefault, sourceClock: CMClockGetHostTimeClock(),
                                              timebaseOut: &timebase) == noErr, let timebase else { return nil }
        clock = timebase
        self.layer = layer
        self.play = play
        self.skip = skip
        self.end = end
        super.init()
        layer.controlTimebase = timebase
        let source = AVPictureInPictureController.ContentSource(sampleBufferDisplayLayer: layer, playbackDelegate: self)
        let controller = AVPictureInPictureController(contentSource: source)
        controller.delegate = self
        self.controller = controller
    }

    var active: Bool { requested || controller?.isPictureInPictureActive == true }

    func update(positionUs: UInt64?, durationUs: UInt64?, playing: Bool) {
        guard let controller else { return }
        let next = durationUs.map { CMTime(value: Int64(clamping: $0), timescale: 1_000_000) } ?? .invalid
        let changed = duration != next || paused == playing
        duration = next
        paused = !playing
        if let positionUs {
            let time = CMTime(value: Int64(clamping: positionUs), timescale: 1_000_000)
            if changed || abs(CMTimebaseGetTime(clock).seconds - time.seconds) > 0.1 {
                CMTimebaseSetTime(clock, time: time)
            }
        }
        CMTimebaseSetRate(clock, rate: playing ? 1 : 0)
        if changed { controller.invalidatePlaybackState() }
    }

    func start(on parent: CALayer) {
        guard let controller, !active else { return }
        requested = true
        layer.frame = parent.bounds
        parent.insertSublayer(layer, at: 0)
        preparing = Task { @MainActor [weak self, weak controller] in
            for _ in 0..<60 {
                guard let self, let controller, self.requested, !Task.isCancelled else { return }
                if controller.isPictureInPicturePossible {
                    controller.startPictureInPicture()
                    return
                }
                try? await Task.sleep(for: .milliseconds(50))
            }
            self?.finish(failed: true)
        }
    }

    func stop() {
        if controller?.isPictureInPictureActive == true { controller?.stopPictureInPicture() }
        else { finish(failed: false) }
    }

    func close() {
        preparing?.cancel()
        requested = false
        controller?.delegate = nil
        controller?.stopPictureInPicture()
        controller?.contentSource = nil
        controller = nil
        layer.removeFromSuperlayer()
    }

    private func finish(failed: Bool) {
        guard requested else { return }
        close()
        end(failed)
    }

    func pictureInPictureControllerDidStopPictureInPicture(_ controller: AVPictureInPictureController) {
        finish(failed: false)
    }

    func pictureInPictureController(_ controller: AVPictureInPictureController,
                                    failedToStartPictureInPictureWithError error: Error) {
        finish(failed: true)
    }

    func pictureInPictureController(_ controller: AVPictureInPictureController,
                                    restoreUserInterfaceForPictureInPictureStopWithCompletionHandler completion: @escaping (Bool) -> Void) {
        completion(layer.superlayer != nil)
    }

    func pictureInPictureController(_ controller: AVPictureInPictureController, setPlaying playing: Bool) {
        play(playing)
    }

    func pictureInPictureControllerTimeRangeForPlayback(_ controller: AVPictureInPictureController) -> CMTimeRange {
        guard duration.isNumeric else { return .invalid }
        return CMTimeRange(start: .zero, duration: duration)
    }

    func pictureInPictureControllerIsPlaybackPaused(_ controller: AVPictureInPictureController) -> Bool { paused }

    func pictureInPictureController(_ controller: AVPictureInPictureController, didTransitionToRenderSize size: CMVideoDimensions) {}

    func pictureInPictureController(_ controller: AVPictureInPictureController, skipByInterval interval: CMTime,
                                    completion: @escaping () -> Void) {
        if interval.isNumeric, abs(interval.seconds) <= 86_400 { skip(Int64(interval.seconds.rounded())) }
        completion()
    }
}
#endif
