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

/// ImageIO can ask for an arbitrary byte range, including the entire image.
/// Only the decoder thread waits. The Rust session bounds and cancels each read.
private final class ImageRangeProvider {
    private let input: TroveImageRangeInput
    private let lock = NSLock()
    private var failure: Error?

    init(_ input: TroveImageRangeInput) {
        self.input = input
    }

    func makeProvider(size: UInt64) throws -> CGDataProvider {
        guard let length = off_t(exactly: size) else { throw MediaError.Unsupported }
        var callbacks = CGDataProviderDirectCallbacks(version: 0, getBytePointer: nil,
            releaseBytePointer: nil, getBytesAtPosition: { info, buffer, position, count in
                guard let info, position >= 0 else { return 0 }
                return Unmanaged<ImageRangeProvider>.fromOpaque(info).takeUnretainedValue()
                    .copy(to: buffer, offset: UInt64(position), count: count)
            }, releaseInfo: { info in
                if let info { Unmanaged<ImageRangeProvider>.fromOpaque(info).release() }
            })
        let ref = Unmanaged.passRetained(self)
        guard let provider = CGDataProvider(directInfo: ref.toOpaque(), size: length, callbacks: &callbacks) else {
            ref.release()
            throw MediaError.Backend
        }
        return provider
    }

    func check() throws {
        lock.lock()
        defer { lock.unlock() }
        if let failure { throw failure }
    }

    private func copy(to buffer: UnsafeMutableRawPointer, offset: UInt64, count: Int) -> Int {
        lock.lock()
        defer { lock.unlock() }
        guard failure == nil else { return 0 }
        var written = 0
        do {
            while written < count {
                let data = try input.read(offset: offset + UInt64(written), length: UInt64(count - written))
                guard !data.isEmpty else { break }
                data.copyBytes(to: buffer.advanced(by: written).assumingMemoryBound(to: UInt8.self), count: data.count)
                written += data.count
            }
        } catch {
            failure = error
            return 0
        }
        return written
    }
}

/// ImageIO's direct provider waits synchronously for Rust range reads.
/// Give each source its own serial queue so those waits neither block the
/// cooperative pool nor stall decodes for other sources.
private final class ImageDecodeExecutor: SerialExecutor {
    private let queue = DispatchQueue(label: "studio.everglow.trove.image-decode",
                                      qos: .default, autoreleaseFrequency: .workItem)

    func asUnownedSerialExecutor() -> UnownedSerialExecutor {
        UnownedSerialExecutor(ordinary: self)
    }

    func enqueue(_ job: UnownedJob) {
        queue.async {
            job.runSynchronously(on: self.asUnownedSerialExecutor())
        }
    }
}

/// Serial platform decoder. Cancellation is checked by the Rust work handle
/// after ImageIO really returns; cancelling a Task never refunds its resources.
actor ImageIODecoder {
    private nonisolated let executor = ImageDecodeExecutor()
    nonisolated var unownedExecutor: UnownedSerialExecutor { executor.asUnownedSerialExecutor() }

    private var source: CGImageSource?
    private var metadata: ImageMetadata?
    private var ranges: ImageRangeProvider?

    func open(_ data: Data, header: ImageHeader) throws -> ImageMetadata {
        let source = CGImageSourceCreateWithData(data as CFData, [kCGImageSourceShouldCache: false] as CFDictionary)
        return try open(source, header: header)
    }

    func open(_ input: TroveImageRangeInput, size: UInt64, header: ImageHeader) throws -> ImageMetadata {
        let ranges = ImageRangeProvider(input)
        let provider = try ranges.makeProvider(size: size)
        let source = CGImageSourceCreateWithDataProvider(provider, [kCGImageSourceShouldCache: false] as CFDictionary)
        try ranges.check()
        self.ranges = ranges
        return try open(source, header: header)
    }

    private func open(_ source: CGImageSource?, header: ImageHeader) throws -> ImageMetadata {
        guard let source,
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
        try ranges?.check()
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
            try ranges?.check()
            return ImageIOFrame(image: image, durationUs: duration, retainedBytes: bytes)
        }
    }

    func close() { source = nil; metadata = nil; ranges = nil }
}
