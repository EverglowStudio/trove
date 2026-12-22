#if targetEnvironment(macCatalyst)
@preconcurrency import AVFoundation
import CryptoKit
import TroveFfiApple
import UIKit
import os
import WeftMediaMPV
@testable import WeftMediaApple
import XCTest
@testable import Trove

private struct Presentation: Codable, Sendable {
    let generation: UInt64
    let rgb: [UInt8]
    let acquired: Double
    let presented: Double
}

// ANGLE draws and swaps on the native render queue. Only accept an unambiguous
// acquisition inside that draw. Metal callbacks can arrive on arbitrary queues.
private final class PresentationLayer: CAMetalLayer, WFTMPVFrameProbe {
    private let lock = NSLock()
    private weak var drawable: (any CAMetalDrawable)?
    private var acquisitions = 0
    private var acquired = 0.0
    private let frames = OSAllocatedUnfairLock(initialState: [Presentation]())

    func beginFrame() {
        lock.withLock {
            drawable = nil
            acquisitions = 0
        }
    }

    override func nextDrawable() -> (any CAMetalDrawable)? {
        guard let value = super.nextDrawable() else { return nil }
        lock.withLock {
            acquisitions += 1
            acquired = CACurrentMediaTime()
            drawable = value
        }
        return value
    }

    // A readback that itself acquires a drawable cannot prove a video draw.
    var acquiredDrawable: Bool {
        lock.withLock { acquisitions == 1 && drawable != nil }
    }

    func sample(generation: UInt64, red: UInt8, green: UInt8, blue: UInt8) {
        let (value, time) = lock.withLock { (acquisitions == 1 ? drawable : nil, acquired) }
        value?.addPresentedHandler { [frames] result in
            let end = result.presentedTime
            guard end >= time, end > 0 else { return }
            let frame = Presentation(generation: generation, rgb: [red, green, blue],
                                     acquired: time, presented: end)
            frames.withLock { $0.append(frame) }
        }
    }

    func first(generation: UInt64, after: Double, expected: [UInt8]) -> Presentation? {
        frames.withLock { values in
            values.filter {
                $0.generation == generation && $0.acquired >= after && matches($0.rgb, expected)
            }.min { $0.presented < $1.presented }
        }
    }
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
/// This measures file open and the paused seek command, including synchronous
/// GL readback. Transport, physical input and window occlusion need separate evidence.
@MainActor
final class VideoPresentationContracts: XCTestCase {
    private struct Input: Decodable {
        let path: String
        let sha256: String
        let seekUs: UInt64
        let firstRGB: [UInt8]
        let seekRGB: [UInt8]
    }

    private struct Sample: Codable {
        let openStart: Double
        let first: Presentation
        let seekStart: Double
        let seek: Presentation
        var openMs: Double { (first.presented - openStart) * 1000 }
        var seekMs: Double { (seek.presented - seekStart) * 1000 }
    }

    private enum Failure: Error { case invalidInput, visibility, playback, missingPresentation, incompleteClose }

    func testE03MetalPresentation() async throws {
        let environment = ProcessInfo.processInfo.environment
        guard let runs = environment["TROVE_E03_VIDEO_RUNS"] else { throw XCTSkip("Opt-in E03 video") }
        let count = try XCTUnwrap(Int(runs).flatMap { $0 == 3 || $0 >= 100 ? $0 : nil })
        let manifest = environment["TROVE_E03_VIDEO_MANIFEST"]
        let temporary = FileManager.default.temporaryDirectory.appendingPathComponent("\(UUID()).mp4")
        defer { if manifest == nil { try? FileManager.default.removeItem(at: temporary) } }
        let input: Input
        if let manifest {
            input = try JSONDecoder().decode(Input.self, from: Data(contentsOf: URL(fileURLWithPath: manifest)))
            guard input.path.hasPrefix("/"), input.seekUs >= 500_000,
                  input.firstRGB.count == 3, input.seekRGB.count == 3,
                  !matches(input.firstRGB, input.seekRGB, tolerance: 72),
                  !matches(input.firstRGB, [0, 0, 0]), !matches(input.seekRGB, [0, 0, 0])
            else { throw Failure.invalidInput }
            let url = URL(fileURLWithPath: input.path)
            let file = try FileHandle(forReadingFrom: url)
            defer { try? file.close() }
            var digest = SHA256()
            while let bytes = try file.read(upToCount: 262_144), !bytes.isEmpty { digest.update(data: bytes) }
            guard digest.finalize().map({ String(format: "%02x", $0) }).joined() == input.sha256
            else { throw Failure.invalidInput }
            let asset = AVURLAsset(url: url)
            let tracks = try await asset.loadTracks(withMediaType: .video)
            guard tracks.count == 1, try await tracks[0].load(.naturalSize) == CGSize(width: 1920, height: 1080),
                  try await asset.load(.duration).seconds > Double(input.seekUs) / 1_000_000
            else { throw Failure.invalidInput }
        } else {
            try await VideoFixture.write(to: temporary)
            // VideoFixture's center BGRA at frames 0 and 30, converted to RGB.
            input = Input(path: temporary.path, sha256: "VideoFixture", seekUs: 1_000_000,
                          firstRGB: [0, 96, 80], seekRGB: [210, 126, 170])
        }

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
            for _ in 0..<count {
                let sample = try await measure(input, surface)
                samples.append(sample)
                print("E03 file sample=\(samples.count) openMs=\(sample.openMs) seekMs=\(sample.seekMs)")
            }
        } catch {
            try attach(samples, input, count)
            throw error
        }
        try attach(samples, input, count)
    }

    private func attach(_ samples: [Sample], _ input: Input, _ count: Int) throws {
        var result: [String: Any] = [
            "source": input.sha256, "seekUs": input.seekUs, "lanVerified": false,
            "firstRGB": input.firstRGB, "seekRGB": input.seekRGB,
            "requested": count, "completed": samples.count, "timingResult": "incomplete",
            "samples": try JSONSerialization.jsonObject(with: JSONEncoder().encode(samples)),
            "openMs": samples.map(\.openMs), "seekMs": samples.map(\.seekMs)
        ]
        if samples.count == count {
            func p95(_ values: [Double]) -> Double { values.sorted()[Int(ceil(Double(count) * 0.95)) - 1] }
            let open = p95(samples.map(\.openMs)), seek = p95(samples.map(\.seekMs))
            let passed = open <= 1000 && seek <= 1000
            result["openP95Ms"] = open
            result["seekP95Ms"] = seek
            result["timingResult"] = count == 3 ? "diagnostic" : (passed ? "pass" : "fail")
            print("E03 file runs=\(count) openP95Ms=\(open) seekP95Ms=\(seek) lanVerified=false")
            if count >= 100 { XCTAssertTrue(passed, "File presentation P95 exceeded 1 s") }
        }
        let attachment = XCTAttachment(data: try JSONSerialization.data(withJSONObject: result),
                                       uniformTypeIdentifier: "public.json")
        attachment.name = "E03-file-presentation"
        attachment.lifetime = .keepAlways
        add(attachment)
    }

    private func measure(_ input: Input, _ surface: VideoSurface.SurfaceView) async throws -> Sample {
        let openStart = CACurrentMediaTime()
        let session = try await TroveMediaSession.openFile(path: input.path)
        let bridge = TroveVideoBridge(session: session) { _ in XCTFail("E03 backend report failed") }
        let requests: UniFfiStream<BackendRequest>
        do { requests = try session.attachBackend() }
        catch {
            try await session.close().requireSuccess()
            throw error
        }
        let layer = PresentationLayer()
        let backend = MPVVideoBackend(bridge: bridge, layer: layer)
        surface.setVideoLayer(layer)
        surface.layoutIfNeeded()
        defer { surface.setVideoLayer(nil) }
        let reader = Task {
            do {
                for try await request in requests { backend.apply(try bridge.request(request)) }
            } catch { XCTFail("E03 request stream failed") }
        }
        func awaitFrame(_ generation: UInt64, _ start: Double, _ position: UInt64,
                        _ rgb: [UInt8]) async throws -> Presentation {
            while CACurrentMediaTime() - start < 15 {
                guard let window = surface.window, window.isKeyWindow, !window.isHidden,
                      window.windowScene?.activationState == .foregroundActive,
                      !surface.isHidden, !layer.isHidden, !layer.bounds.isEmpty, layer.superlayer === surface.layer
                else { throw Failure.visibility }
                let state = session.snapshot()
                guard state.error == nil, state.generation == generation else { throw Failure.playback }
                if state.phase == .paused, let observed = state.observedPositionUs,
                   observed.distance(to: position).magnitude < 100_000,
                   let frame = layer.first(generation: generation, after: start, expected: rgb) {
                    return frame
                }
                try await Task.sleep(for: .milliseconds(10))
            }
            throw Failure.missingPresentation
        }

        let result: Result<Sample, Error>
        do {
            let initial = session.snapshot().generation
            let first = try await awaitFrame(initial, openStart, 0, input.firstRGB)
            let seekStart = CACurrentMediaTime()
            let request = try session.command(command: .seek(positionUs: input.seekUs))
            guard request.generation > initial else { throw Failure.playback }
            let seek = try await awaitFrame(request.generation, seekStart, input.seekUs, input.seekRGB)
            result = .success(Sample(openStart: openStart, first: first, seekStart: seekStart, seek: seek))
        } catch { result = .failure(error) }
        backend.apply(try bridge.request(session.command(command: .close)))
        await reader.value
        let close = await backend.waitUntilClosed()
        do { try await session.close().requireSuccess() }
        catch {
            try await requests.close()
            throw error
        }
        try await requests.close()
        guard close.acknowledged, close.result.firstError == nil, close.result.cleanupErrors.isEmpty,
              close.result.omittedCleanupErrors == 0 else { throw Failure.incompleteClose }
        return try result.get()
    }
}
#endif
