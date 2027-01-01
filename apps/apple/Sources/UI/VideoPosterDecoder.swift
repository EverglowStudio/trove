import AVFoundation
import Foundation
import TroveFfiApple

/// The private asset URL only identifies this loader. Rust owns the source and all reads.
@MainActor
final class VideoPosterDecoder: NSObject, @preconcurrency AVAssetResourceLoaderDelegate {
    private let media: TroveMediaSession
    private let generation: UInt64
    private let size: Int64
    private var assetURL: URL?
    private var fileType: AVFileType = .mp4
    private var generator: AVAssetImageGenerator?
    private var pending: [ObjectIdentifier: Task<Void, Never>] = [:]
    private var stopped = false
    private var readFailure: Error?

    // Bound cumulative I/O even when AVFoundation requests data through EOF.
    private var remaining = 0
    private static let chunk = 64 * 1024

    private init(media: TroveMediaSession) throws {
        let state = media.snapshot()
        guard let size = Int64(exactly: state.source.size), size >= 12 else {
            throw MediaError.InvalidInput
        }
        self.media = media
        self.generation = state.generation
        self.size = size
        super.init()
    }

    static func decode(media: TroveMediaSession, maxEdge: UInt32) async throws -> CGImage {
        guard maxEdge > 0 else { throw MediaError.InvalidInput }
        let loader = try VideoPosterDecoder(media: media)
        return try await loader.poster(maxEdge: maxEdge)
    }

    private static func image(_ raster: TrovePosterRaster, maxEdge: UInt32) throws -> CGImage {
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

    private func poster(maxEdge: UInt32) async throws -> CGImage {
        try Task.checkCancellation()
        let request = media.videoPoster(generation: generation, maxEdge: maxEdge)
        let prepared = try await withTaskCancellationHandler {
            try await request.wait()
        } onCancel: {
            request.cancel()
        }
        try Task.checkCancellation()
        guard media.snapshot().generation == generation else { throw MediaError.Stale }
        switch prepared {
        case .mp4(let budget):
            fileType = .mp4
            remaining = Int(budget)
        case .quickTime(let budget):
            fileType = .mov
            remaining = Int(budget)
        case .image(let raster): return try Self.image(raster, maxEdge: maxEdge)
        }
        let suffix = fileType == .mov ? "mov" : "mp4"
        guard let url = URL(string: "trove-poster://\(UUID().uuidString)/frame.\(suffix)") else {
            throw MediaError.InvalidInput
        }
        assetURL = url
        let asset = AVURLAsset(url: url, options: [
            AVURLAssetReferenceRestrictionsKey: AVAssetReferenceRestrictions.forbidAll.rawValue
        ])
        asset.resourceLoader.setDelegate(self, queue: .main)
        let generator = AVAssetImageGenerator(asset: asset)
        self.generator = generator
        generator.appliesPreferredTrackTransform = true
        generator.maximumSize = CGSize(width: CGFloat(maxEdge), height: CGFloat(maxEdge))
        // Avoid black intros and empty edits without a duration round trip.
        // Include time zero so even a single-frame clip can provide a poster.
        let sample = CMTime(value: 15, timescale: 1)
        generator.requestedTimeToleranceBefore = sample
        generator.requestedTimeToleranceAfter = sample

        let result: Result<CGImage, Error> = await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                generator.generateCGImagesAsynchronously(forTimes: [NSValue(time: sample)]) {
                    _, image, _, _, error in
                    if let error { continuation.resume(returning: .failure(error)) }
                    else if let image { continuation.resume(returning: .success(image)) }
                    else { continuation.resume(returning: .failure(MediaError.Backend)) }
                }
            }
        } onCancel: {
            Task { @MainActor in self.stop() }
        }
        stop()
        asset.resourceLoader.setDelegate(nil, queue: nil)
        for task in pending.values { await task.value }
        try Task.checkCancellation()
        if let readFailure { throw readFailure }
        guard media.snapshot().generation == generation else { throw MediaError.Stale }
        return try result.get()
    }

    private func stop() {
        stopped = true
        generator?.cancelAllCGImageGeneration()
        generator = nil
        for task in pending.values { task.cancel() }
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        shouldWaitForLoadingOfRequestedResource request: AVAssetResourceLoadingRequest) -> Bool {
        guard !stopped, request.request.url == assetURL else { return false }
        let id = ObjectIdentifier(request)
        pending[id] = Task {
            defer { pending[id] = nil }
            do {
                try Task.checkCancellation()
                if let info = request.contentInformationRequest {
                    if let allowed = info.allowedContentTypes, !allowed.isEmpty,
                       !allowed.contains(fileType.rawValue) { throw MediaError.Unsupported }
                    info.contentType = fileType.rawValue
                    info.contentLength = size
                    info.isByteRangeAccessSupported = true
                }
                if let data = request.dataRequest {
                    let range = try Self.range(size: size, start: data.requestedOffset,
                                               current: data.currentOffset, length: data.requestedLength,
                                               toEnd: data.requestsAllDataToEndOfResource)
                    var offset = range.lowerBound
                    while offset < range.upperBound {
                        guard !request.isCancelled else { return }
                        let count = min(Self.chunk, Int(range.upperBound - offset))
                        try await read(offset: offset, count: count) { bytes in
                            guard !request.isCancelled else { throw CancellationError() }
                            data.respond(with: bytes)
                        }
                        offset += Int64(count)
                    }
                }
                if !request.isCancelled { request.finishLoading() }
            } catch {
                guard !request.isCancelled else { return }
                if !Task.isCancelled, readFailure == nil { readFailure = error }
                request.finishLoading(with: error)
            }
        }
        return true
    }

    func resourceLoader(_ resourceLoader: AVAssetResourceLoader,
                        didCancel request: AVAssetResourceLoadingRequest) {
        pending[ObjectIdentifier(request)]?.cancel()
    }

    static func range(size: Int64, start: Int64, current: Int64, length: Int, toEnd: Bool) throws -> Range<Int64> {
        guard start >= 0, start <= size, current >= start, toEnd || length >= 0 else {
            throw MediaError.InvalidInput
        }
        let end = toEnd ? size : start + min(size - start, Int64(length))
        guard current <= end else { throw MediaError.InvalidInput }
        return current..<end
    }

    private func read(offset: Int64, count: Int, consume: (Data) throws -> Void) async throws {
        try Task.checkCancellation()
        guard count <= remaining else {
            throw UiError(code: .resourceExhausted, message: "Video poster exceeded the read limit")
        }
        remaining -= count
        let read = try media.readAt(generation: generation, offset: UInt64(offset),
                                    length: UInt32(count), priority: .visible)
        let buffer = try await withTaskCancellationHandler {
            try await read.wait()
        } onCancel: {
            read.cancel()
        }
        try Task.checkCancellation()
        guard buffer.generation() == generation else { throw MediaError.Stale }
        guard buffer.length() == UInt32(count) else { throw MediaError.Integrity }
        let lease = try media.reserveResource(generation: generation, kind: .compressed,
                                              bytes: UInt64(count), priority: .visible)
        var bytes = Data(count: count)
        try buffer.copyInto(destination: &bytes)
        try consume(bytes)
        try lease.finish()
    }
}
