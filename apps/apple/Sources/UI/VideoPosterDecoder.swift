import CoreGraphics
import Foundation
import TroveFfiApple

/// The Rust request owns all source reads, including cancellation and drain.
@MainActor
enum VideoPosterDecoder {
    static func decode(media: TroveMediaSession, maxEdge: UInt32) async throws -> CGImage {
        try Task.checkCancellation()
        let generation = media.snapshot().generation
        let request = media.videoPoster(generation: generation, maxEdge: maxEdge)
        let raster = try await withTaskCancellationHandler {
            try await request.wait()
        } onCancel: {
            request.cancel()
        }
        try Task.checkCancellation()
        guard media.snapshot().generation == generation else { throw MediaError.Stale }
        let width = Int(raster.width()), height = Int(raster.height())
        guard width > 0, height > 0, max(width, height) <= min(Int(maxEdge), 640) else {
            throw MediaError.Integrity
        }
        var bytes = Data(count: width * height * 4)
        try raster.copyInto(destination: &bytes)
        guard let space = CGColorSpace(name: CGColorSpace.sRGB),
              let provider = CGDataProvider(data: bytes as CFData),
              let image = CGImage(width: width, height: height, bitsPerComponent: 8, bitsPerPixel: 32,
                                  bytesPerRow: width * 4, space: space,
                                  bitmapInfo: CGBitmapInfo(rawValue: CGImageAlphaInfo.noneSkipLast.rawValue),
                                  provider: provider, decode: nil, shouldInterpolate: true, intent: .defaultIntent)
        else { throw MediaError.Backend }
        return image
    }
}
