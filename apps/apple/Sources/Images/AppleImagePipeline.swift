import Foundation
import QuartzCore
import TroveFfiApple
import UIKit

/// Abstracts coordinator-owned adjacent image prefetch access so image pipelines
/// work identically under Mac Catalyst and tvOS without referencing standalone stage handles.
protocol AdjacentImageSource: Sendable {
    func takeAdjacentImage(image: TroveImageSession) async throws -> AdjacentImageInput
    func discardAdjacentImage() throws
    func adjacentImageReady() throws -> Bool
}

struct CoordinatorAdjacentImageSource: AdjacentImageSource {
    let coordinator: TroveUiCoordinatorHandle
    let paneId: String
    let expectedInstanceId: String?
    let expectedMediaGeneration: UInt64?

    init(
        coordinator: TroveUiCoordinatorHandle,
        paneId: String,
        expectedInstanceId: String? = nil,
        expectedMediaGeneration: UInt64? = nil
    ) {
        self.coordinator = coordinator
        self.paneId = paneId
        self.expectedInstanceId = expectedInstanceId
        self.expectedMediaGeneration = expectedMediaGeneration
    }

    func takeAdjacentImage(image: TroveImageSession) async throws -> AdjacentImageInput {
        try await coordinator.mediaStageTakeAdjacentImage(
            paneId: paneId,
            expectedInstanceId: expectedInstanceId,
            expectedMediaGeneration: expectedMediaGeneration,
            image: image
        )
    }

    func discardAdjacentImage() throws {
        try coordinator.mediaStageDiscardAdjacentImage(paneId: paneId)
    }

    func adjacentImageReady() throws -> Bool {
        try coordinator.mediaStageAdjacentImageReady(paneId: paneId)
    }
}

/// Owned by the existing host, not a second product model or player. Rust owns
/// view requests, frame timing, generation, source identity and resource budgets.
@MainActor
final class AppleImagePipeline {
    let image: TroveImageSession
    let imageView = UIImageView()
    private let adjacentSource: (any AdjacentImageSource)?
    private(set) var inputReceipt: ImageInputReceipt?
    private let media: TroveMediaSession
    private let decoder = ImageIODecoder()
    private var input: Data?
    private var inputLease: TroveMediaLease?
    private var displayed: TroveImageWork?
    private var previewMetadata: ImageMetadata?
    private var previewSurface: TroveMediaLease?
    private var loading: Task<Void, Error>?
    private var rendering: Task<Void, Error>?
    private var closing: Task<Void, Error>?
    private var isClosed = false
    private let startedAt = CACurrentMediaTime()
    private(set) var realDecodes = 0
    private(set) var firstDecodeLatencyMs: Double?
    private(set) var firstSubmissionLatencyMs: Double?
    private(set) var drawSubmissions = 0
    private(set) var staleDrops = 0
    private(set) var maximumRead = 0

    init(media: TroveMediaSession, adjacentSource: (any AdjacentImageSource)? = nil) throws {
        self.adjacentSource = adjacentSource
        self.media = media
        self.image = try TroveImageSession.open(media: media)
        imageView.contentMode = .scaleAspectFit
        imageView.isAccessibilityElement = true
        imageView.accessibilityLabel = "Image preview"
        imageView.accessibilityValue = "Loading"
        imageView.backgroundColor = .clear
    }

    func load() async throws {
        if let loading { return try await loading.value }
        let task = Task { try await self.loadInput() }
        loading = task
        try await task.value
    }

    private func loadInput() async throws {
        do {
            let state = try await image.probe()
            let preview = state.phase == .derivativeRequired
            guard let header = state.header else {
                if preview, state.derivative?.reason == .metadataOutsideProbe { throw MediaError.Unsupported }
                throw MediaError.Integrity
            }
            if preview, let ranges = try image.rangePreviewInput() {
                if let adjacentSource {
                    inputReceipt = try await adjacentSource.takeAdjacentImage(image: image).receipt
                }
                guard !isClosed else { throw MediaError.Cancelled }
                let metadata: ImageMetadata
                do {
                    metadata = try await decoder.open(ranges, size: state.source.size, header: header)
                } catch MediaError.Integrity {
                    // ImageIO can report invalid metadata when a cancelled range returns no bytes.
                    let phase = image.snapshot().phase
                    if phase == .closing || phase == .closed { throw MediaError.Cancelled }
                    throw MediaError.Integrity
                }
                guard !isClosed else { throw MediaError.Cancelled }
                previewMetadata = metadata
                return
            }
            let lease: TroveMediaLease
            if preview {
                lease = try image.reservePreviewInput()
            } else {
                guard let original = try image.reserveInput() else { throw MediaError.Unsupported }
                lease = original
            }
            inputLease = lease
            var data = Data()
            if let adjacentSource {
                let adjacent = try await adjacentSource.takeAdjacentImage(image: image)
                inputReceipt = adjacent.receipt
                data = adjacent.bytes
            }
            if (inputReceipt?.prefetchedBytes ?? 0) == 0 {
                data.reserveCapacity(Int(state.source.size))
                var chunk = Data(capacity: Int(min(1024 * 1024, state.source.size)))
                var offset: UInt64 = 0
                while offset < state.source.size {
                    if isClosed { throw MediaError.Cancelled }
                    let length = UInt32(min(1024 * 1024, state.source.size - offset))
                    let task = try media.readAt(generation: state.sourceGeneration, offset: offset,
                        length: length, priority: .visible)
                    let buffer = try await task.wait()
                    // Reuse the charged scratch allocation, shortening only the final read.
                    chunk.count = Int(length)
                    try buffer.copyInto(destination: &chunk)
                    data.append(chunk)
                    maximumRead = max(maximumRead, Int(length))
                    offset += UInt64(length)
                }
            }
            input = data
            try lease.finish()
            if isClosed { throw MediaError.Cancelled }
            let metadata = try await decoder.open(data, header: header)
            if isClosed { throw MediaError.Cancelled }
            if preview {
                previewMetadata = metadata
            } else {
                try image.configure(metadata: metadata)
            }
        } catch {
            if input == nil { inputLease = nil }
            image.reportInputFailure(error: mediaError(error))
            throw error
        }
    }

    func setView(_ view: ImageViewport) async throws {
        try await requestView(view).value
    }

    /// Only a one-shot thumbnail owns its source. Cancelling a shared viewport must leave it usable.
    func decodeThumbnail(maxEdge: UInt32) async throws -> CGImage? {
        let raster: CGImage?
        do {
            try await withTaskCancellationHandler {
                try Task.checkCancellation()
                try await setView(ImageViewport(width: maxEdge, height: maxEdge, zoom: 1, centerX: 0.5, centerY: 0.5))
                try Task.checkCancellation()
            } onCancel: { [image] in
                // Rust closes the underlying media immediately, interrupting synchronous ImageIO reads.
                image.beginClose()
            }
            raster = imageView.image?.cgImage
        } catch {
            try await close()
            throw error
        }
        try await close()
        return raster
    }

    /// Commit on the UI turn so a following gesture or layout uses the new viewport.
    func requestView(_ view: ImageViewport) throws -> Task<Void, Error> {
        _ = try image.setView(view: view)
        return render()
    }

    func setAnimating(_ animating: Bool) throws { try image.setAnimating(animating: animating) }

    /// Feed the existing host CADisplayLink. A tick is not evidence of painting.
    func tick(timestamp: CFTimeInterval) async throws {
        if isClosed || rendering != nil { return }
        if try image.advance(nowUs: UInt64(max(0, timestamp) * 1_000_000)) { try await render().value }
    }

    private func render() -> Task<Void, Error> {
        if let rendering { return rendering }
        let task = Task { try await self.renderLatest() }
        rendering = task
        return task
    }

    private func renderLatest() async throws {
        // Clear the slot in the same MainActor turn as the final nextFrame check.
        // A waiter may resume after a new viewport has already requested a frame.
        defer { rendering = nil }
        guard !isClosed else { return }
        try await load()
        if let previewMetadata {
            try await renderPreview(previewMetadata)
            return
        }
        while !isClosed {
            var work = try image.nextFrame()
            guard let request = try work?.request() else { return }
            var candidate: ImageIOFrame?
            var drew = false
            defer { candidate = nil; work = nil }
            do {
                candidate = try await decoder.decode(request)
                realDecodes += 1
                if firstDecodeLatencyMs == nil { firstDecodeLatencyMs = (CACurrentMediaTime() - startedAt) * 1000 }
                guard let candidate else { throw MediaError.Backend }
                try work!.decoded(width: UInt32(candidate.image.width), height: UInt32(candidate.image.height),
                    durationUs: candidate.durationUs, retainedBytes: candidate.retainedBytes)
                try work!.ensureCurrent()
                // Same MainActor, no suspension between validation and assignment.
                imageView.image = UIImage(cgImage: candidate.image, scale: 1, orientation: .up)
                drew = true
                _ = try work!.submitted(nowUs: UInt64(CACurrentMediaTime() * 1_000_000))
                recordSubmission(value: "Loaded")
                // UIKit's old CPU surface is detached before its accounting.
                displayed = nil
                displayed = work
                work = nil
            } catch {
                if drew {
                    imageView.image = nil
                    imageView.accessibilityValue = nil
                    displayed = nil
                }
                if try work?.failed(error: mediaError(error)) == true { throw error }
                staleDrops += 1
            }
        }
    }

    // The original still requires a derivative. Keep this transient thumbnail
    // separate from original-image receipts and from durable library outputs.
    private func renderPreview(_ metadata: ImageMetadata) async throws {
        while !isClosed {
            let request = try image.previewRequest(metadata: metadata)
            let edge = UInt64(request.decodeMaxEdge)
            // Aligned thumbnail, CGContext and its retained sRGB surface.
            let bytes = ((edge * 4 + 63) / 64) * 64 * edge * 3
            let surface = try media.reserveResource(generation: request.sourceGeneration,
                kind: .decoded, bytes: bytes, priority: .visible)
            var candidate: ImageIOFrame?
            defer { candidate = nil }
            do {
                candidate = try await decoder.decode(request)
                realDecodes += 1
                if firstDecodeLatencyMs == nil { firstDecodeLatencyMs = (CACurrentMediaTime() - startedAt) * 1000 }
                guard let frame = candidate, frame.retainedBytes <= bytes else { throw MediaError.Busy }
                try surface.ensureCurrent()
                try surface.finish()
                guard !isClosed else { return }
                guard image.snapshot().generation == request.generation else {
                    staleDrops += 1
                    continue
                }
                imageView.image = UIImage(cgImage: frame.image, scale: 1, orientation: .up)
                previewSurface = surface
                recordSubmission(value: "Loaded preview")
                return
            } catch {
                guard !isClosed else { return }
                if image.snapshot().generation == request.generation {
                    image.reportInputFailure(error: mediaError(error))
                    throw error
                }
                staleDrops += 1
            }
        }
    }

    private func recordSubmission(value: String) {
        if imageView.accessibilityValue != value { imageView.accessibilityValue = value }
        drawSubmissions += 1
        if firstSubmissionLatencyMs == nil { firstSubmissionLatencyMs = (CACurrentMediaTime() - startedAt) * 1000 }
    }

    func snapshot() -> ImageState { image.snapshot() }
    func budget() -> BudgetUsage { media.snapshot().budget }

    func close() async throws {
        if let closing { return try await closing.value }
        isClosed = true
        image.beginClose()
        let task = Task { @MainActor in
            // Swift task cancellation is not ImageIO cancellation. Await actual
            // serial decoder completion before closing inputs or releasing leases.
            _ = await self.loading?.result
            _ = await self.rendering?.result
            await self.decoder.close()
            self.imageView.image = nil
            self.imageView.accessibilityValue = nil
            self.imageView.removeFromSuperview()
            self.previewSurface = nil
            self.previewMetadata = nil
            self.displayed = nil
            self.input = nil
            self.inputLease = nil
            try await self.image.close()
        }
        closing = task
        try await task.value
    }

    private func mediaError(_ error: Error) -> MediaError { (error as? MediaError) ?? .Backend }
}
