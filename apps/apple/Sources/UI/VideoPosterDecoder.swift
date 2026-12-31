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
    private var remaining = 16 * 1024 * 1024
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

    // Thumbnail keys carry no filename. Older QuickTime movies may omit the file type box.
    static func container(_ header: Data) throws -> AVFileType {
        guard header.count == 12 else { throw MediaError.InvalidInput }
        switch String(decoding: header.dropFirst(4).prefix(4), as: UTF8.self) {
        case "ftyp": return header.suffix(4).elementsEqual("qt  ".utf8) ? .mov : .mp4
        case "moov", "mdat", "wide", "free", "skip": return .mov
        default: throw MediaError.Unsupported
        }
    }

    private func poster(maxEdge: UInt32) async throws -> CGImage {
        try await read(offset: 0, count: 12) { fileType = try Self.container($0) }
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
        generator.requestedTimeToleranceBefore = .zero
        generator.requestedTimeToleranceAfter = .zero

        let result: Result<CGImage, Error> = await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                generator.generateCGImagesAsynchronously(forTimes: [NSValue(time: .zero)]) {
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
