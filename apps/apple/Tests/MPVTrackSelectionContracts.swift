import Foundation
import SwiftUI
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

/// Real product track selection through the same command used by VideoControls.
/// Typed selections do not prove audible output or subtitle screen paint.
@MainActor
final class MPVTrackSelectionContracts: XCTestCase {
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

    func testActualAudioAndSubtitleSelectionsCompleteGenerationsAndDrain() async throws {
        let path = try XCTUnwrap(ProcessInfo.processInfo.environment["TROVE_MPV_EBML_CONTRACT_FILE"],
            "Central execution must supply the original pinned media fixture tracks.mkv; missing input is not a PASS.")
        let scene = try XCTUnwrap(UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }.first)
        let model = MediaModel()
        self.model = model
        let window = UIWindow(windowScene: scene)
        window.rootViewController = UIHostingController(rootView: Form { VideoControls(model: model) })
        window.makeKeyAndVisible()
        self.window = window
        model.choose(URL(fileURLWithPath: path))
        try await eventually { !model.transitioning && model.state?.capabilities?.backend == "libmpv" }
        XCTAssertTrue(model.isOpen)
        XCTAssertTrue(model.canControlVideo)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.state?.error)
        let opened = try XCTUnwrap(model.state)
        let capabilities = try XCTUnwrap(opened.capabilities)
        let audioTracks = capabilities.tracks.filter { $0.kind == .audio }
        let subtitle = try XCTUnwrap(capabilities.tracks.first { $0.kind == .subtitle })

        // Retain the existing product play/pause observations and their budget.
        model.videoCommand(.play)
        try await eventually {
            model.state?.phase == .playing && (model.state?.observedPositionUs ?? 0) > 300_000
                && (model.state?.presentedReports ?? 0) > 0
        }
        model.videoCommand(.pause)
        try await eventually { model.state?.phase == .paused && model.state?.observedRate == 0 }
        try await eventually {
            guard let id = model.state?.observedAudioTrack else { return false }
            return audioTracks.contains { $0.id == id }
        }

        // Rust retains observed track values while advancing the generation.
        // Change the selected ID each time so a retained value cannot pass.
        let currentAudio = try XCTUnwrap(model.state?.observedAudioTrack)
        let firstAudio = try XCTUnwrap(audioTracks.first { $0.id != currentAudio })
        let secondAudio = try XCTUnwrap(audioTracks.first { $0.id != firstAudio.id })
        try await selectTrack(.audio, id: firstAudio.id, model: model)
        try await selectTrack(.audio, id: secondAudio.id, model: model)

        // A default subtitle may already be selected. Establish Off through the
        // real command only when needed, then observe selection and disable.
        if model.state?.observedSubtitleTrack != nil {
            try await selectTrack(.subtitle, id: nil, model: model)
        }
        try await selectTrack(.subtitle, id: subtitle.id, model: model)
        try await selectTrack(.subtitle, id: nil, model: model)

        let backend = try XCTUnwrap(model.video)
        model.setOpen(false)
        try await eventually { !model.transitioning && model.sourceCloseResult != nil }
        let report = try XCTUnwrap(model.sourceCloseResult)
        try report.requireSuccess()
        XCTAssertTrue(report.complete)
        let mediaReport = try XCTUnwrap(report.media)
        try mediaReport.requireSuccess()
        let backendReport = try XCTUnwrap(report.backend)
        XCTAssertTrue(backendReport.acknowledged)
        let observed = await backend.waitUntilClosed()
        let repeated = await backend.waitUntilClosed()
        XCTAssertEqual(observed, backendReport)
        XCTAssertEqual(repeated, backendReport)
        XCTAssertNil(model.hostError)
        XCTAssertNil(model.video)
        XCTAssertFalse(model.isOpen)
        let state = try XCTUnwrap(model.state)
        XCTAssertEqual(state.source, opened.source)
        XCTAssertEqual(state.phase, .closed)
        XCTAssertEqual(state.closeResult, mediaReport)
        XCTAssertEqual(state.budget.resources, 0)
        XCTAssertEqual(state.budget.inFlight, 0)
        XCTAssertEqual(state.budget.compressedBytes, 0)
        XCTAssertEqual(state.budget.decodedBytes, 0)
        try await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(model.state, state)
    }

    private func selectTrack(_ kind: TrackKind, id: String?, model: MediaModel) async throws {
        let before = try XCTUnwrap(model.state)
        let previousID = kind == .audio ? before.observedAudioTrack : before.observedSubtitleTrack
        XCTAssertNotEqual(previousID, id, "This selection must change the actual observed track")
        XCTAssertTrue(model.canControlVideo)
        let audio = kind == .audio ? id : before.observedAudioTrack
        let subtitle = kind == .subtitle ? id : before.observedSubtitleTrack
        let desiredAudio = kind == .audio ? id : before.desired.audioTrack
        let desiredSubtitle = kind == .subtitle ? id : before.desired.subtitleTrack
        model.videoCommand(.selectTrack(kind: kind, id: id))
        try await eventually {
            guard let state = model.state else { return false }
            return state.sequence > before.sequence && state.generation == before.generation + 1
                && state.desired.audioTrack == desiredAudio && state.desired.subtitleTrack == desiredSubtitle
                && state.observedAudioTrack == audio && state.observedSubtitleTrack == subtitle
                && state.phase == .paused && state.observedRate == 0
        }
        let selected = try XCTUnwrap(model.state)
        XCTAssertEqual(selected.source, before.source)
        XCTAssertNil(selected.error)
        XCTAssertNil(model.hostError)
        XCTAssertTrue(model.isOpen)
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
