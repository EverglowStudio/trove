import CoreGraphics
import Foundation
import ImageIO
import TroveFfiApple

/// An immutable CGImage is safe to transfer from the decoder actor to the UI.
/// Its pixels never cross FFI; Rust holds only the matching resource handle.
struct ImageIOFrame: @unchecked Sendable {
    let image: CGImage
    let durationUs: UInt64?
    let retainedBytes: UInt64
}

/// Serial platform decoder. Cancellation is checked by the Rust work handle
/// after ImageIO really returns; cancelling a Task never refunds its resources.
actor ImageIODecoder {
    private var source: CGImageSource?
    private var metadata: ImageMetadata?

    func open(_ data: Data, header: ImageHeader) throws -> ImageMetadata {
        guard let source = CGImageSourceCreateWithData(data as CFData,
            [kCGImageSourceShouldCache: false] as CFDictionary),
            let properties = CGImageSourceCopyPropertiesAtIndex(source, 0, nil) as? [CFString: Any],
            let width = properties[kCGImagePropertyPixelWidth] as? NSNumber,
            let height = properties[kCGImagePropertyPixelHeight] as? NSNumber else {
            throw MediaError.Integrity
        }
        // The image pipeline's explicit output contract is SDR RGBA8 sRGB, not HDR fidelity.
        if let depth = properties[kCGImagePropertyDepth] as? NSNumber, depth.intValue > 8 {
            throw MediaError.Unsupported
        }
        let orientation = (properties[kCGImagePropertyOrientation] as? NSNumber)?.intValue ?? 1
        guard (1...8).contains(orientation), width.uint32Value == header.storedWidth,
            height.uint32Value == header.storedHeight else { throw MediaError.Integrity }
        let swapsAxes = orientation >= 5
        let count = header.format == .gif ? CGImageSourceGetCount(source) : 1
        guard let frameCount = UInt32(exactly: count) else { throw MediaError.Unsupported }
        var loops: UInt32? = 1
        if header.format == .gif,
            let container = CGImageSourceCopyProperties(source, nil) as? [CFString: Any],
            let gif = container[kCGImagePropertyGIFDictionary] as? [CFString: Any],
            let repeats = gif[kCGImagePropertyGIFLoopCount] as? NSNumber {
            // ImageIO's GIF loop count is repeats after the first play; zero is infinite.
            loops = repeats.uint64Value == 0 ? nil : UInt32(min(repeats.uint64Value, UInt64(UInt32.max) - 1) + 1)
        }
        let result = ImageMetadata(width: swapsAxes ? height.uint32Value : width.uint32Value,
            height: swapsAxes ? width.uint32Value : height.uint32Value,
            frameCount: frameCount, loopCount: loops)
        self.source = source
        self.metadata = result
        return result
    }

    func decode(_ request: ImageDecodeRequest) throws -> ImageIOFrame {
        try autoreleasepool {
            guard let source, let metadata, request.frameIndex < metadata.frameCount else {
                throw MediaError.Closed
            }
            defer { CGImageSourceRemoveCacheAtIndex(source, Int(request.frameIndex)) }
            let options: [CFString: Any] = [
                kCGImageSourceCreateThumbnailFromImageAlways: true,
                kCGImageSourceCreateThumbnailWithTransform: true,
                kCGImageSourceThumbnailMaxPixelSize: request.decodeMaxEdge,
                kCGImageSourceShouldCacheImmediately: true,
                kCGImageSourceShouldAllowFloat: false,
            ]
            // This is a whole-image thumbnail. It is never claimed as source ROI.
            guard let thumbnail = CGImageSourceCreateThumbnailAtIndex(source, Int(request.frameIndex), options as CFDictionary),
                let color = CGColorSpace(name: CGColorSpace.sRGB) else { throw MediaError.Backend }
            guard max(thumbnail.width, thumbnail.height) <= Int(request.decodeMaxEdge) else {
                throw MediaError.Integrity
            }
            let width = Int(request.outputWidth)
            let height = Int(request.outputHeight)
            let stride = ((width * 4 + 63) / 64) * 64
            guard let context = CGContext(data: nil, width: width, height: height, bitsPerComponent: 8,
                bytesPerRow: stride, space: color,
                bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue | CGBitmapInfo.byteOrder32Big.rawValue) else {
                throw MediaError.Backend
            }
            let region = request.region
            // ImageIO already applied EXIF orientation exactly once. CGImage
            // crop coordinates use pixels; transform the oriented source ROI.
            let sx = CGFloat(thumbnail.width) / CGFloat(metadata.width)
            let sy = CGFloat(thumbnail.height) / CGFloat(metadata.height)
            let crop = CGRect(x: CGFloat(region.x) * sx, y: CGFloat(region.y) * sy,
                width: CGFloat(region.width) * sx, height: CGFloat(region.height) * sy)
            guard let cropped = thumbnail.cropping(to: crop.integral) else { throw MediaError.Backend }
            context.interpolationQuality = .high
            // Drawing converts the source profile to sRGB and preserves alpha.
            context.draw(cropped, in: CGRect(x: 0, y: 0, width: CGFloat(width), height: CGFloat(height)))
            guard let image = context.makeImage() else { throw MediaError.Backend }
            let properties = CGImageSourceCopyPropertiesAtIndex(source, Int(request.frameIndex), nil) as? [CFString: Any]
            let gif = properties?[kCGImagePropertyGIFDictionary] as? [CFString: Any]
            let delay = (gif?[kCGImagePropertyGIFUnclampedDelayTime] as? NSNumber)
                ?? (gif?[kCGImagePropertyGIFDelayTime] as? NSNumber)
            let seconds = delay?.doubleValue
            let duration = seconds.flatMap { value -> UInt64? in
                let micros = value * 1_000_000
                guard micros.isFinite, micros >= 0, micros < Double(UInt64.max) else { return nil }
                return UInt64(micros)
            }
            // Includes thumbnail and both CGContext/surface ownerships while
            // alive. ImageIO caches and compositor/GPU allocation remain unknown.
            let bytes = UInt64(thumbnail.bytesPerRow * thumbnail.height + 2 * stride * height)
            return ImageIOFrame(image: image, durationUs: duration, retainedBytes: bytes)
        }
    }

    func close() { source = nil; metadata = nil }
}
