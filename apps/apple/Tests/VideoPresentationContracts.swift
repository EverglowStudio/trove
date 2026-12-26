#if targetEnvironment(macCatalyst)
@preconcurrency import AVFoundation
import CryptoKit
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

private struct Presentation: Codable, Sendable {
    let generation: UInt64
    let rgb: [UInt8]
    let sampled: Double
}

/// Sample the composited view. An unavailable or blank capture cannot pass
/// the known-color fixture check. The timestamp includes UIKit capture time.
@MainActor
private func centerRGB(_ surface: UIView) -> [UInt8]? {
    let format = UIGraphicsImageRendererFormat()
    format.scale = 1
    format.preferredRange = .standard
    let size = CGSize(width: 1, height: 1)
    var captured = false
    let image = UIGraphicsImageRenderer(size: size, format: format).image { context in
        context.cgContext.translateBy(x: 0.5 - surface.bounds.midX, y: 0.5 - surface.bounds.midY)
        captured = surface.drawHierarchy(in: surface.bounds, afterScreenUpdates: true)
    }
    guard captured, let pixel = image.cgImage,
          let rgb = CGColorSpace(name: CGColorSpace.sRGB),
          let context = CGContext(data: nil, width: 1, height: 1, bitsPerComponent: 8,
                                  bytesPerRow: 4, space: rgb,
                                  bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue),
          let data = context.data else { return nil }
    context.draw(pixel, in: CGRect(origin: .zero, size: size))
    return [data.load(as: UInt8.self), data.load(fromByteOffset: 1, as: UInt8.self),
            data.load(fromByteOffset: 2, as: UInt8.self)]
}

private func matches(_ rgb: [UInt8], _ reference: [UInt8], tolerance: Int = 24) -> Bool {
    zip(rgb, reference).allSatisfy { abs(Int($0) - Int($1)) <= tolerance }
}

/// Run alone in a visible, isolated Catalyst host. TROVE_E03_VIDEO_RUNS=3
/// for diagnosis or >=100 for a threshold run. Default input is VideoFixture.
/// TROVE_E03_VIDEO_MANIFEST selects a fixed 1080p file instead. JSON fields:
/// path (absolute), sha256 (lowercase), seekUs, firstRGB and seekRGB (three
/// 8-bit channels each). Use independently verified, distinct solid center
/// patches around both timestamps. Hashing warms the input before timing.
/// TROVE_E03_PAIR_ROOT selects an isolated client/ and paired.json. Check
/// 1080p and the sample hash before import, without warming the client.
/// This measures media open and the paused seek command, including synchronous
/// UIKit capture. Transport, physical input and window occlusion need separate evidence.
@MainActor
final class VideoPresentationContracts: XCTestCase {
    private struct LocalFile: Decodable {
        let path: String
        let sha256: String
    }

    private struct Pair: Decodable {
        let workspaceId: String
        let pairingId: String
        let itemId: String
        let hash: String
        let size: UInt64
        let mediaType: String
    }

    private enum Source {
        case file(LocalFile)
        case library(TroveLibrary, Pair, shared: Bool)

        var group: String {
            switch self {
            case .file: return "file"
            case let .library(_, _, shared): return shared ? "shared" : "pair"
            }
        }
    }

    private struct Input: Decodable {
        let seekUs: UInt64
        let firstRGB: [UInt8]
        let seekRGB: [UInt8]

        init(data: Data) throws {
            self = try JSONDecoder().decode(Self.self, from: data)
            guard seekUs >= 500_000, firstRGB.count == 3, seekRGB.count == 3,
                  !matches(firstRGB, seekRGB, tolerance: 72),
                  !matches(firstRGB, [0, 0, 0]), !matches(seekRGB, [0, 0, 0])
            else { throw Failure.invalidInput }
        }

        // VideoFixture's center BGRA at frames 0 and 30, converted to RGB.
        init() {
            seekUs = 1_000_000
            firstRGB = [0, 96, 80]
            seekRGB = [210, 126, 170]
        }
    }

    private struct Sample: Codable {
        let openStart: Double
        let first: Presentation
        let seekStart: Double
        let seek: Presentation
        var openMs: Double { (first.sampled - openStart) * 1000 }
        var seekMs: Double { (seek.sampled - seekStart) * 1000 }
    }

    private enum Failure: Error { case invalidInput, pairOpen(LibraryError), targetOpen(LibraryError), version, visibility, playback, missingPresentation, incompleteClose }

    func testE03MetalPresentation() async throws {
        let environment = ProcessInfo.processInfo.environment
        guard let runs = environment["TROVE_E03_VIDEO_RUNS"] else { throw XCTSkip("Opt-in E03 video") }
        guard environment["TROVE_E03_PAIR_ROOT"] == nil else { throw Failure.invalidInput }
        let count = try XCTUnwrap(Int(runs).flatMap { $0 == 3 || $0 >= 100 ? $0 : nil })
        let manifest = environment["TROVE_E03_VIDEO_MANIFEST"]
        let temporary = FileManager.default.temporaryDirectory.appendingPathComponent("\(UUID()).mp4")
        defer { if manifest == nil { try? FileManager.default.removeItem(at: temporary) } }
        let input: Input
        let local: LocalFile
        if let manifest {
            let data = try Data(contentsOf: URL(fileURLWithPath: manifest))
            input = try Input(data: data)
            local = try JSONDecoder().decode(LocalFile.self, from: data)
            guard local.path.hasPrefix("/") else { throw Failure.invalidInput }
            let url = URL(fileURLWithPath: local.path)
            let file = try FileHandle(forReadingFrom: url)
            defer { try? file.close() }
            var digest = SHA256()
            while let bytes = try file.read(upToCount: 262_144), !bytes.isEmpty { digest.update(data: bytes) }
            guard digest.finalize().map({ String(format: "%02x", $0) }).joined() == local.sha256
            else { throw Failure.invalidInput }
            let asset = AVURLAsset(url: url)
            let tracks = try await asset.loadTracks(withMediaType: .video)
            guard tracks.count == 1, try await tracks[0].load(.naturalSize) == CGSize(width: 1920, height: 1080),
                  try await asset.load(.duration).seconds > Double(input.seekUs) / 1_000_000
            else { throw Failure.invalidInput }
        } else {
            try await VideoFixture.write(to: temporary)
            local = LocalFile(path: temporary.path, sha256: "VideoFixture")
            input = Input()
        }
        try await collect(input, .file(local), count)
    }

    func testE03PairedMetalPresentation() async throws {
        try await measureLibrary(shared: false)
    }

    func testE03SharedMetalPresentation() async throws {
        try await measureLibrary(shared: true)
    }

    private func measureLibrary(shared: Bool) async throws {
        let environment = ProcessInfo.processInfo.environment
        guard let root = environment["TROVE_E03_PAIR_ROOT"] else { throw XCTSkip("Opt-in E03 pair") }
        guard root.hasPrefix("/"), environment["TROVE_E03_VIDEO_RUNS"] == "100",
              environment["TROVE_E03_VIDEO_MANIFEST"] == nil else { throw Failure.invalidInput }
        let directory = URL(fileURLWithPath: root, isDirectory: true)
        guard let data = try? Data(contentsOf: directory.appendingPathComponent("paired.json")),
              let pair = try? JSONDecoder().decode(Pair.self, from: data),
              let input = try? Input(data: data), !pair.itemId.isEmpty, pair.size > 0,
              pair.hash.count == 64, pair.mediaType == "application/octet-stream"
        else { throw Failure.invalidInput }
        let socket = environment["TROVE_E03_SHARED_SOCK"]
        guard shared == (socket != nil) else { throw Failure.invalidInput }
        let library: TroveLibrary
        do {
            let client = directory.appendingPathComponent("client", isDirectory: true)
            if let socket {
                guard socket == client.appendingPathComponent("platform.sock").path,
                      pair.workspaceId.hasPrefix("synthetic-mg22e03")
                else { throw Failure.invalidInput }
                let cache = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
                library = try await TroveLibrary.connectDaemon(
                    platformSock: socket, managementSock: client.appendingPathComponent("management.sock").path,
                    workspaceId: pair.workspaceId, fileGrantToken: nil, mediaCacheRoot: cache.path, location: .local)
            } else {
                library = try await TroveLibrary.openExisting(
                    root: client.path, workspaceId: pair.workspaceId, location: .pair(pairingId: pair.pairingId)
                )
            }
        } catch let error as Failure { throw error }
        catch let error as LibraryError { throw Failure.pairOpen(error) }
        catch { throw Failure.playback }
        var failure: Failure?
        do { try await collect(input, .library(library, pair, shared: shared), 100, concurrentRead: shared ? directory.appendingPathComponent("trigger") : nil) }
        catch { failure = error as? Failure ?? .playback }
        guard let report = try? await library.close(), report.firstError == nil, report.cleanupErrors.isEmpty,
              report.mediaDrained, report.cacheClosed, report.clientLocalDrained, report.hostClosed == (shared ? nil : true)
        else { throw Failure.incompleteClose }
        if let failure { throw failure }
    }

    private func collect(_ input: Input, _ source: Source, _ count: Int, concurrentRead: URL? = nil) async throws {
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }
            .first { $0.activationState == .foregroundActive })
        // Wait for the launch controller to finish installing the actual Catalyst window.
        // A second UIWindow can lose key status during asynchronous workspace bootstrap.
        let delegate = try XCTUnwrap(scene.delegate as? TroveSceneDelegate)
        let deadline = CACurrentMediaTime() + 15
        while delegate.workspaceRootController?.viewIfLoaded?.window?.isKeyWindow != true {
            guard CACurrentMediaTime() < deadline else { throw Failure.visibility }
            try await Task.sleep(for: .milliseconds(10))
        }
        let container = try XCTUnwrap(delegate.workspaceRootController?.viewIfLoaded)
        let surface = VideoSurface.SurfaceView()
        surface.frame = container.bounds
        surface.autoresizingMask = [.flexibleWidth, .flexibleHeight]
        container.addSubview(surface)
        container.layoutIfNeeded()
        defer { surface.removeFromSuperview() }
        var samples: [Sample] = []
        do {
            for index in 0..<count {
                let sample = try await measure(input, source, surface, index == 0 ? concurrentRead : nil)
                samples.append(sample)
                print("E03 \(source.group) sample=\(samples.count) openMs=\(sample.openMs) seekMs=\(sample.seekMs)")
            }
        } catch {
            try attach(samples, input, source, count)
            throw error
        }
        try attach(samples, input, source, count)
    }

    private func attach(_ samples: [Sample], _ input: Input, _ source: Source, _ count: Int) throws {
        var result: [String: Any] = [
            "source": source.group, "group": source.group, "seekUs": input.seekUs, "lanVerified": false,
            "firstRGB": input.firstRGB, "seekRGB": input.seekRGB,
            "requested": count, "completed": samples.count, "timingResult": "incomplete",
            "seekOrigin": "mediaSliderCommit", "clock": "UIKit center pixel capture",
            "samples": try JSONSerialization.jsonObject(with: JSONEncoder().encode(samples)),
            "openMs": samples.map(\.openMs), "seekMs": samples.map(\.seekMs)
        ]
        if case let .file(local) = source { result["source"] = local.sha256 }
        if samples.count == count {
            func p95(_ values: [Double]) -> Double { values.sorted()[Int(ceil(Double(count) * 0.95)) - 1] }
            let open = p95(samples.map(\.openMs)), seek = p95(samples.map(\.seekMs))
            let passed = open <= 1000 && seek <= 1000
            result["openP95Ms"] = open
            result["seekP95Ms"] = seek
            result["timingResult"] = count == 3 ? "diagnostic" : (passed ? "pass" : "fail")
            print("E03 \(source.group) runs=\(count) openP95Ms=\(open) seekP95Ms=\(seek) lanVerified=false")
            if count >= 100 { XCTAssertTrue(passed, "Video presentation P95 exceeded 1 s") }
        }
        let attachment = XCTAttachment(data: try JSONSerialization.data(withJSONObject: result),
                                       uniformTypeIdentifier: "public.json")
        attachment.name = "E03-\(source.group)-presentation"
        attachment.lifetime = .keepAlways
        add(attachment)
    }

    private func measure(_ input: Input, _ source: Source, _ surface: VideoSurface.SurfaceView,
                         _ concurrentRead: URL?) async throws -> Sample {
        switch source {
        case let .file(local):
            let start = CACurrentMediaTime()
            let session = try await TroveMediaSession.openFile(path: local.path)
            return try await present(input, surface, session, start)
        case let .library(library, pair, _):
            let target = LibraryMediaOpenTarget(
                itemId: pair.itemId, entryId: pair.itemId, displayName: "E03.mp4",
                expectedHash: pair.hash, expectedSize: pair.size, mediaType: pair.mediaType)
            let start = CACurrentMediaTime()
            let selected: TroveLibraryMedia
            do { selected = try await library.openMediaTarget(target: target) }
            catch let error as LibraryError { throw Failure.targetOpen(error) }
            catch { throw Failure.playback }
            let result: Result<Sample, Error>
            do {
                let info = selected.info()
                let session = selected.media()
                let descriptor = session.snapshot().source
                guard info.itemId == pair.itemId, info.representation == .original,
                      info.file.hash == pair.hash, info.file.size == pair.size,
                      descriptor.identity == .cas(hash: pair.hash), descriptor.size == pair.size
                else { throw Failure.version }
                result = .success(try await present(input, surface, session, start, concurrentRead))
            } catch { result = .failure(error) }
            do { try await selected.close() } catch { throw Failure.incompleteClose }
            return try result.get()
        }
    }

    private struct MountRead: Decodable {
        let startedUnixUs: UInt64
        let elapsedUs: UInt64
        let readOk: Bool
        let cachedBytesBeforeRead: UInt64
    }

    private func verifyMountReadDuringPlayback(_ session: TroveMediaSession, trigger: URL, from seek: UInt64) async throws {
        let receipt = trigger.deletingLastPathComponent().appendingPathComponent("shared-read.json")
        guard !FileManager.default.fileExists(atPath: receipt.path) else { throw Failure.invalidInput }
        let request = try session.command(command: .play)
        let deadline = CACurrentMediaTime() + 5
        func nowUs() -> UInt64 { UInt64(Date().timeIntervalSince1970 * 1_000_000) }
        var start: (time: UInt64, position: UInt64)?
        while CACurrentMediaTime() < deadline {
            let state = session.snapshot()
            guard state.source == request.source, state.generation == request.generation, state.error == nil
            else { throw Failure.playback }
            if let start {
                guard state.phase == .playing else { throw Failure.playback }
                if FileManager.default.fileExists(atPath: receipt.path),
                   let position = state.observedPositionUs, position > start.position {
                    let read = try JSONDecoder().decode(MountRead.self, from: Data(contentsOf: receipt))
                    let end = nowUs()
                    guard read.readOk, read.cachedBytesBeforeRead > 0, read.elapsedUs > 0,
                          read.startedUnixUs >= start.time, end >= read.startedUnixUs,
                          end - read.startedUnixUs >= read.elapsedUs else { throw Failure.playback }
                    print("E03 mount playingUnixUs=\(start.time)..\(end) positionUs=\(start.position)..\(position) readUs=\(read.elapsedUs)")
                    return
                }
            } else if state.phase == .playing, let position = state.observedPositionUs,
                      position > seek, state.presentedReports > 0 {
                let time = nowUs()
                try Data(String(time).utf8).write(to: trigger, options: .withoutOverwriting)
                start = (time, position)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
        throw Failure.playback
    }

    private func present(_ input: Input, _ surface: VideoSurface.SurfaceView,
                         _ session: TroveMediaSession, _ openStart: Double, _ concurrentRead: URL? = nil) async throws -> Sample {
        let source = session.snapshot().source
        let backend: NativeVideoBackend
        do {
            backend = try await NativeVideoBackend.open(session: session, surface: surface) { error in
                XCTFail("E03 renderer failed: \(error)")
            }
        } catch {
            try await session.close().requireSuccess()
            throw error
        }
        let layer = backend.layer
        backend.mount()
        surface.layoutIfNeeded()
        func awaitFrame(_ generation: UInt64, _ start: Double, _ position: UInt64,
                        _ rgb: [UInt8]) async throws -> Presentation {
            var lastRGB: [UInt8]?
            var last: (phase: MediaPhase, position: UInt64?, reports: UInt64)?
            while CACurrentMediaTime() - start < 15 {
                guard let window = surface.window, window.isKeyWindow, !window.isHidden,
                      window.windowScene?.activationState == .foregroundActive,
                      surface.videoLayer === layer, layer.superlayer === surface.layer,
                      !surface.isHidden, !layer.isHidden, !layer.bounds.isEmpty
                else { throw Failure.visibility }
                let state = session.snapshot()
                guard state.source == source, state.error == nil, state.generation == generation
                else { throw Failure.playback }
                if state.phase == .paused, let observed = state.observedPositionUs,
                   observed.distance(to: position).magnitude < 100_000,
                   state.presentedReports > 0, let pixel = centerRGB(surface) {
                    lastRGB = pixel
                    if matches(pixel, rgb), session.snapshot().generation == generation {
                        return Presentation(generation: generation, rgb: pixel, sampled: CACurrentMediaTime())
                    }
                }
                last = (state.phase, state.observedPositionUs, state.presentedReports)
                try await Task.sleep(for: .milliseconds(10))
            }
            let elapsedMs = (CACurrentMediaTime() - start) * 1000
            let frames = "lastRGB=\(String(describing: lastRGB))"
            let snapshot = last.map { poll in
                "phase=\(poll.phase) observedUs=\(poll.position.map { String($0) } ?? "none") reports=\(poll.reports)"
            } ?? "snapshot=none"
            print("E03 missingPresentation operation=\(position == 0 ? "open" : "seek") elapsedMs=\(elapsedMs) timeoutMs=15000"
                  + " targetGeneration=\(generation) targetUs=\(position) targetRGB=\(rgb) \(snapshot) \(frames)")
            throw Failure.missingPresentation
        }

        let result: Result<Sample, Error>
        do {
            let initial = session.snapshot().generation
            let first = try await awaitFrame(initial, openStart, 0, input.firstRGB)
            // Time the same non-continuous slider commit used by the media pane.
            // The probe owns the Rust session directly and does not synthesize a pointer.
            let slider = MediaSeekSlider()
            slider.frame = CGRect(x: 12, y: surface.bounds.maxY - 40, width: surface.bounds.width - 24, height: 32)
            surface.addSubview(slider)
            defer { slider.removeFromSuperview() }
            let duration = try XCTUnwrap(session.snapshot().capabilities?.durationUs)
            slider.display(positionMs: 0, durationMs: duration / 1_000)
            slider.value = Float(input.seekUs / 1_000)
            var generation: UInt64?
            slider.onCommit = { positionMs in
                guard generation == nil, positionMs * 1_000 == input.seekUs,
                      let request = try? session.command(command: .seek(positionUs: positionMs * 1_000)),
                      request.source == source, request.generation > initial else {
                    XCTFail("Expected one seek on the original media session")
                    return
                }
                generation = request.generation
            }
            let seekStart = CACurrentMediaTime()
            slider.sendActions(for: .valueChanged)
            guard let generation else { throw Failure.playback }
            let seek = try await awaitFrame(generation, seekStart, input.seekUs, input.seekRGB)
            if let concurrentRead {
                // Exercise a real playing interval outside both timed samples.
                try await verifyMountReadDuringPlayback(session, trigger: concurrentRead, from: input.seekUs)
            }
            result = .success(Sample(openStart: openStart, first: first, seekStart: seekStart, seek: seek))
        } catch { result = .failure(error) }
        let close = try await backend.close()
        try close.requireSuccess()
        let final = session.snapshot()
        guard final.phase == .closed, final.budget.resources == 0, final.budget.inFlight == 0,
              final.closeResult == close, surface.videoLayer == nil else { throw Failure.incompleteClose }
        return try result.get()
    }
}
#endif
