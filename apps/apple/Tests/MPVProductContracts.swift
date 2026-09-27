import CryptoKit
import Foundation
import SwiftUI
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Actual product owners and a real window. Screen paint and audible output are
/// observed separately; a playing flag or track label cannot prove either.
@MainActor
final class MPVProductContracts: XCTestCase {
    private var model: MediaModel?
    private var window: UIWindow?

    override func tearDown() async throws {
        if let model {
            model.setOpen(false)
            try await eventually { !model.transitioning && model.sourceCloseResult != nil }
            try XCTUnwrap(model.sourceCloseResult).requireSuccess()
        }
        window?.isHidden = true
        window?.rootViewController = nil
        window = nil
        model = nil
    }

    func testH264ProductWindowSeeksAndDrains() async throws {
        try await exercise("h264")
    }

    func testHigh10ProductWindowSeeksAndDrains() async throws {
        try await exercise("high10")
    }

    func testH264BackgroundPlaybackDrainsAndForegroundReopens() async throws {
        let url = try fixture("h264")
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let model = MediaModel()
        self.model = model
        let window = UIWindow(windowScene: scene)
        window.rootViewController = UIHostingController(rootView: Form { VideoControls(model: model) })
        window.makeKeyAndVisible()
        self.window = window
        model.choose(url)
        try await eventually { !model.transitioning && model.state?.capabilities?.backend == "libmpv" }
        XCTAssertTrue(model.isOpen)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.state?.error)
        model.videoCommand(.play)
        try await eventually {
            model.state?.phase == .playing && (model.state?.observedPositionUs ?? 0) > 300_000
                && (model.state?.presentedReports ?? 0) > 0
        }
        let backend = try XCTUnwrap(model.video)
        let playingState = try XCTUnwrap(model.state)

        model.setActive(false)
        try await eventually { !model.transitioning && model.sourceCloseResult != nil }
        let backgroundReport = try XCTUnwrap(model.sourceCloseResult)
        try backgroundReport.requireSuccess()
        XCTAssertTrue(backgroundReport.complete)
        try XCTUnwrap(backgroundReport.media).requireSuccess()
        let backgroundBackendReport = try XCTUnwrap(backgroundReport.backend)
        XCTAssertTrue(backgroundBackendReport.acknowledged)
        let observed = await backend.waitUntilClosed()
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(observed, backgroundBackendReport)
        XCTAssertEqual(repeated, backgroundBackendReport)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.video)
        XCTAssertFalse(model.isOpen)
        let backgroundState = try XCTUnwrap(model.state)
        XCTAssertEqual(backgroundState.phase, .closed)
        XCTAssertEqual(backgroundState.source, playingState.source)
        XCTAssertEqual(backgroundState.closeResult, backgroundReport.media)
        XCTAssertEqual(backgroundState.budget.resources, 0)
        XCTAssertEqual(backgroundState.budget.inFlight, 0)
        XCTAssertEqual(backgroundState.budget.compressedBytes, 0)
        XCTAssertEqual(backgroundState.budget.decodedBytes, 0)

        model.setActive(true)
        try await eventually {
            !model.transitioning && model.isOpen && model.state?.capabilities?.backend == "libmpv"
        }
        let reopenedBackend = try XCTUnwrap(model.video)
        XCTAssertFalse(reopenedBackend === backend)
        XCTAssertNil(model.sourceCloseResult)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.state?.error)
        XCTAssertEqual(model.state?.source, playingState.source)
        model.videoCommand(.play)
        try await eventually {
            model.state?.phase == .playing && (model.state?.observedPositionUs ?? 0) > 300_000
                && (model.state?.presentedReports ?? 0) > 0
        }

        model.setOpen(false)
        try await eventually { !model.transitioning && model.sourceCloseResult != nil }
        let finalReport = try XCTUnwrap(model.sourceCloseResult)
        try finalReport.requireSuccess()
        XCTAssertTrue(finalReport.complete)
        try XCTUnwrap(finalReport.media).requireSuccess()
        XCTAssertTrue(try XCTUnwrap(finalReport.backend).acknowledged)
        let finalBackendReport = await reopenedBackend.waitUntilClosed()
        XCTAssertEqual(finalBackendReport, finalReport.backend)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.video)
        XCTAssertFalse(model.isOpen)
        let finalState = try XCTUnwrap(model.state)
        XCTAssertEqual(finalState.phase, .closed)
        XCTAssertEqual(finalState.source, playingState.source)
        XCTAssertEqual(finalState.closeResult, finalReport.media)
        XCTAssertEqual(finalState.budget.resources, 0)
        XCTAssertEqual(finalState.budget.inFlight, 0)
        XCTAssertEqual(finalState.budget.compressedBytes, 0)
        XCTAssertEqual(finalState.budget.decodedBytes, 0)
    }

    private struct Input: Decodable { let path: String; let sha256: String }
    private enum InputError: Error { case changed }
    private func fixture(_ name: String) throws -> URL {
        let manifest = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_MPV_PRODUCT_MANIFEST"])
        let inputs = try JSONDecoder().decode([String: Input].self, from: Data(contentsOf: URL(fileURLWithPath: manifest)))
        let input = try XCTUnwrap(inputs[name])
        let url = URL(fileURLWithPath: input.path)
        let file = try FileHandle(forReadingFrom: url)
        var hash = SHA256()
        while let bytes = try file.read(upToCount: 256 * 1024), !bytes.isEmpty { hash.update(data: bytes) }
        try file.close()
        guard hash.finalize().map({ String(format: "%02x", $0) }).joined() == input.sha256 else {
            XCTFail("MPV fixture bytes do not match the fixed manifest")
            throw InputError.changed
        }
        return url
    }

    private func exercise(_ input: String) async throws {
        let url = try fixture(input)
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let model = MediaModel()
        self.model = model
        let window = UIWindow(windowScene: scene)
        window.rootViewController = UIHostingController(rootView: Form { VideoControls(model: model) })
        window.makeKeyAndVisible()
        self.window = window
        model.choose(url)
        try await eventually { !model.transitioning && model.state?.capabilities?.backend == "libmpv" }
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.state?.error)
        XCTAssertTrue(model.state?.capabilities?.tracks.contains(where: { $0.kind == .audio }) == true)
        model.videoCommand(.play)
        try await eventually {
            model.state?.phase == .playing && (model.state?.observedPositionUs ?? 0) > 300_000
                && (model.state?.presentedReports ?? 0) > 0
        }
        model.videoCommand(.pause)
        try await eventually { model.state?.phase == .paused && model.state?.observedRate == 0 }
        let generation = try XCTUnwrap(model.state).generation
        model.videoCommand(.seek(positionUs: 2_000_000))
        model.videoCommand(.seek(positionUs: 250_000))
        try await eventually {
            (model.state?.generation ?? 0) >= generation + 2 && model.state?.phase != .seeking
                && abs(Int64(model.state?.observedPositionUs ?? 0) - 250_000) < 150_000
        }
        let backend = try XCTUnwrap(model.video)
        model.videoCommand(.play)
        try await eventually { model.state?.phase == .playing }
        let duration = try XCTUnwrap(model.state?.capabilities?.durationUs)
        XCTAssertGreaterThan(duration, 1_000_000)
        model.videoCommand(.seek(positionUs: duration > 100_000 ? duration - 100_000 : 0))
        try await eventually { model.state?.phase == .ended }
        let framesAtEOF = try XCTUnwrap(model.state).presentedReports
        model.videoCommand(.seek(positionUs: 0))
        try await eventually {
            model.state?.phase == .playing && (model.state?.observedPositionUs ?? .max) < 800_000
                && (model.state?.presentedReports ?? 0) > framesAtEOF
        }
        // A close observer is disposable; the accepted product/native close is not.
        model.videoCommand(.seek(positionUs: 1_500_000))
        model.setOpen(false)
        let observer = Task { await backend.waitUntilClosed() }
        observer.cancel()
        try await eventually { !model.transitioning && model.sourceCloseResult != nil }
        let report = try XCTUnwrap(model.sourceCloseResult)
        try report.requireSuccess()
        XCTAssertTrue(report.complete)
        XCTAssertTrue(try XCTUnwrap(report.backend).acknowledged)
        let observed = await observer.value
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(observed, report.backend)
        XCTAssertEqual(repeated, report.backend)
        XCTAssertNil(model.video)
        XCTAssertFalse(model.isOpen)
        let state = try XCTUnwrap(model.state)
        XCTAssertEqual(state.phase, .closed)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(model.state, state)
    }

    private func eventually(_ predicate: @MainActor () -> Bool,
                            file: StaticString = #filePath, line: UInt = #line) async throws {
        let deadline = ContinuousClock.now + .seconds(15)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for actual MPV product state", file: file, line: line)
                throw VideoFixture.FixtureError.timeout
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
