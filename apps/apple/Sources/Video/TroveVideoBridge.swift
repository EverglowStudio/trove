import Foundation
import TroveFfiApple
import WeftMediaApple

/// The only product binding adapter. Weft's Apple package imports no Trove type.
@MainActor
final class TroveVideoBridge: VideoBridge {
    let session: TroveMediaSession
    private let source: SourceDescriptor
    private let onError: (Error) -> Void
    var size: UInt64 { source.size }

    init(session: TroveMediaSession, onError: @escaping (Error) -> Void) {
        self.session = session
        self.source = session.snapshot().source
        self.onError = onError
    }

    func request(_ value: BackendRequest) throws -> VideoRequest {
        guard value.source == source else { throw MediaError.SourceChanged }
        let intent: VideoRequest.Intent
        switch value.target.intent {
        case .playing: intent = .playing
        case .paused: intent = .paused
        case .closed: intent = .closed
        }
        return VideoRequest(sequence: value.sequence, generation: value.generation, intent: intent,
            seekMicroseconds: value.target.seekUs, rate: value.target.rate,
            audioTrack: value.target.audioTrack, subtitleTrack: value.target.subtitleTrack)
    }

    func read(generation: UInt64, offset: UInt64, length: UInt32) throws -> any VideoRead {
        guard length > 0, length <= 256 * 1024 else { throw MediaError.InvalidInput }
        return TroveVideoRead(session: session, handle: try session.readAt(generation: generation,
            offset: offset, length: length, priority: .visible))
    }

    func reserveFrame(generation: UInt64, bytes: UInt64) throws -> any VideoAllocation {
        FrameAllocation(lease: try session.reserveResource(generation: generation,
            kind: .decoded, bytes: bytes, priority: .visible))
    }

    func drain(includeResident: Bool) async -> VideoCloseResult {
        let updates = session.states()
        var drained = false
        var first: VideoFailure?
        var cleanup: [VideoFailure] = []
        do {
            for try await state in updates {
                if state.budget.inFlight == 0 && (!includeResident || state.budget.resources == 0) {
                    drained = true
                    break
                }
            }
        } catch { first = classify(error) }
        if !drained, first == nil { first = .backend }
        do { try await updates.close() }
        catch {
            let failure = classify(error)
            if first == nil { first = failure }
            else { cleanup.append(failure) }
        }
        return VideoCloseResult(firstError: first, cleanupErrors: cleanup, drained: drained)
    }

    func report(_ event: VideoEvent, for request: VideoRequest) throws {
        let mapped: BackendEvent
        switch event {
        case let .opened(caps):
            #if targetEnvironment(macCatalyst)
            let platform = "Mac Catalyst"
            #else
            let platform = "iOS"
            #endif
            mapped = .opened(capabilities: BackendCapabilities(backend: caps.backend, platform: platform,
                kind: .video, container: caps.container, videoCodec: caps.videoCodec, audioCodec: caps.audioCodec,
                profile: nil, output: caps.output,
                hardwareDecode: .pending, seamlessRenewal: .pending, durationUs: caps.durationMicroseconds,
                tracks: caps.tracks.map { TrackInfo(id: $0.id, kind: $0.kind == .audio ? .audio : .subtitle, label: $0.label) }))
        case let .playback(phase, position, rate):
            let mappedPhase: MediaPhase
            switch phase {
            case .playing: mappedPhase = .playing
            case .paused: mappedPhase = .paused
            case .buffering: mappedPhase = .buffering
            case .ended: mappedPhase = .ended
            }
            mapped = .playback(phase: mappedPhase, positionUs: position, rate: rate)
        case let .seeked(position): mapped = .seeked(positionUs: position)
        case let .frameAvailable(position): mapped = .presented(positionUs: position)
        case let .tracksSelected(audio, subtitle): mapped = .tracksSelected(audio: audio, subtitle: subtitle)
        case .resourcesUnknown: mapped = .resources(decoderScratchBytes: nil, gpuBytes: nil)
        case .unsupported: mapped = .unsupported
        case let .failed(failure): mapped = .failed(error: mediaError(failure))
        case let .closed(result):
            guard result.drained else { throw MediaError.Backend }
            mapped = .closed(result: MediaCloseResult(firstError: result.firstError.map(mediaError),
                cleanupErrors: result.cleanupErrors.map(mediaError),
                omittedCleanupErrors: result.omittedCleanupErrors))
        }
        do {
            try session.reportBackend(report: BackendReport(sequence: request.sequence,
                generation: request.generation, event: mapped))
        } catch {
            if classify(error) != .stale && classify(error) != .closed { onError(error) }
            throw error
        }
    }

    func classify(_ error: Error) -> VideoFailure {
        if let failure = error as? VideoFailure { return failure }
        if error is CancellationError { return .cancelled }
        guard let failure = error as? MediaError else { return .backend }
        switch failure {
        case .Cancelled: return .cancelled
        case .Stale: return .stale
        case .Closed: return .closed
        case .Busy: return .busy
        case .SourceChanged: return .sourceChanged
        case .Io: return .io
        case .Integrity: return .integrity
        case .Unsupported: return .unsupported
        case .InvalidInput: return .invalidInput
        case .Backend: return .backend
        case .Worker: return .worker
        }
    }

    private func mediaError(_ failure: VideoFailure) -> MediaError {
        switch failure {
        case .cancelled: .Cancelled
        case .stale: .Stale
        case .closed: .Closed
        case .busy: .Busy
        case .sourceChanged: .SourceChanged
        case .io: .Io
        case .integrity: .Integrity
        case .worker: .Worker
        case .unsupported: .Unsupported
        case .invalidInput: .InvalidInput
        case .backend: .Backend
        }
    }
}

@MainActor
private final class FrameAllocation: VideoAllocation {
    let lease: TroveMediaLease
    init(lease: TroveMediaLease) { self.lease = lease }
    func finish() throws { try lease.finish() }
}

@MainActor
private final class TroveVideoRead: VideoRead {
    let session: TroveMediaSession
    let handle: TroveMediaReadTask
    private var cancelled = false

    init(session: TroveMediaSession, handle: TroveMediaReadTask) {
        self.session = session
        self.handle = handle
    }

    func cancel() { cancelled = true; handle.cancel() }

    func value() async throws -> VideoBytes {
        let handle = handle
        let buffer = try await withTaskCancellationHandler {
            try await handle.wait()
        } onCancel: { handle.cancel() }
        guard !cancelled else { throw MediaError.Cancelled }
        let length = Int(buffer.length())
        // Reserve before copyBytes: generated RustBuffer, [UInt8], Data and the
        // final immutable allocation can overlap. The original read buffer
        // remains separately charged by Rust. This is conservative, not RSS.
        let lease = try session.reserveResource(generation: buffer.generation(), kind: .compressed,
            bytes: UInt64(length) * 4, priority: .visible)
        let data = try buffer.copyBytes()
        guard data.count == length else { throw MediaError.Integrity }
        let pointer = UnsafeMutableRawPointer.allocate(byteCount: length, alignment: 16)
        data.withUnsafeBytes { bytes in
            if let address = bytes.baseAddress { pointer.copyMemory(from: address, byteCount: length) }
        }
        let result = VideoBytes(bytesNoCopy: pointer, count: length, ensureCurrent: { [lease] in
            try lease.ensureCurrent()
        }) { [buffer, lease] pointer, _ in
            pointer.deallocate()
            // Generated opaque objects are Sendable. Last release may happen on
            // a native read queue; no host actor state is touched here.
            withExtendedLifetime((buffer, lease)) {}
        }
        try lease.finish()
        try lease.ensureCurrent()
        try Task.checkCancellation()
        return result
    }
}
