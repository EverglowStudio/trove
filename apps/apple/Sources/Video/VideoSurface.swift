import AVFoundation
import SwiftUI
import WeftMediaApple

struct VideoSurface: UIViewRepresentable {
    let backend: AppleVideoBackend

    func makeUIView(context: Context) -> SurfaceView {
        SurfaceView(videoLayer: backend.layer)
    }

    func updateUIView(_ view: SurfaceView, context: Context) {
        view.setVideoLayer(backend.layer)
    }

    static func dismantleUIView(_ view: SurfaceView, coordinator: ()) { view.setVideoLayer(nil) }

    final class SurfaceView: UIView {
        private var videoLayer: AVPlayerLayer?

        init(videoLayer: AVPlayerLayer) {
            super.init(frame: .zero)
            backgroundColor = .black
            accessibilityIdentifier = "trove.video-surface"
            setVideoLayer(videoLayer)
        }

        required init?(coder: NSCoder) { fatalError("init(coder:) is not supported") }

        func setVideoLayer(_ value: AVPlayerLayer?) {
            if videoLayer === value { return }
            videoLayer?.removeFromSuperlayer()
            videoLayer = value
            if let value { layer.addSublayer(value) }
            setNeedsLayout()
        }

        override func layoutSubviews() {
            super.layoutSubviews()
            CATransaction.begin()
            CATransaction.setDisableActions(true)
            videoLayer?.frame = bounds
            CATransaction.commit()
        }
    }
}
