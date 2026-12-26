import QuartzCore
import UIKit

enum VideoSurface {
    @MainActor
    final class SurfaceView: UIView {
        private(set) var videoLayer: CAMetalLayer?

        init(videoLayer: CAMetalLayer? = nil) {
            super.init(frame: .zero)
            backgroundColor = .black
            accessibilityIdentifier = "trove.video-surface"
            setVideoLayer(videoLayer)
        }

        required init?(coder: NSCoder) {
            fatalError("init(coder:) is not supported")
        }

        func setVideoLayer(_ value: CAMetalLayer?) {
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
            #if !TROVE_LIBERIKA
            let scale = window?.screen.scale ?? traitCollection.displayScale
            videoLayer?.contentsScale = max(1, scale)
            videoLayer?.drawableSize = CGSize(
                width: max(1, bounds.width * max(1, scale)),
                height: max(1, bounds.height * max(1, scale))
            )
            #endif
            CATransaction.commit()
        }
    }
}
