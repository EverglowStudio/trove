import Foundation
import TroveFfiApple
import XCTest
@testable import Trove

/// Central execution supplies existing isolated Libraries and a live, authorized Pair.
/// These contracts never create data, a provider, an alternate Host or a successful task DTO.
@MainActor
final class LibraryCaptureContracts: XCTestCase {
    private var presentation: LibraryPresentation?

    override func tearDown() async throws {
        guard let presentation else { return }
        self.presentation = nil
        _ = try await presentation.close()
    }

    func testPairLibraryPermissionDoesNotAuthorizeCaptureManagement() async throws {
        let library = try await open(paired: true)
        let config = try configuration(for: library)
        do {
            _ = try await library.library.enableCapture(config: config, managementToken: nil)
            XCTFail("An existing Pair must still require explicit management authorization")
        } catch {
            let error = try XCTUnwrap(error as? CaptureError)
            guard case let .Failed(first, cleanup) = error else { return XCTFail("Missing typed failure") }
            XCTAssertEqual(first.kind, .unauthenticated)
            XCTAssertTrue(cleanup.isEmpty)
        }
        let report = try await library.close()
        XCTAssertNil(report.capture, "Rejected authorization must not consume Capture admission")
        assertLibraryDrained(report)
        presentation = nil
    }

    func testLocalUnavailableDoesNotConsumeCaptureAdmissionOrFailLibraryClose() async throws {
        let library = try await open(paired: false)
        let capture = library.capture
        XCTAssertFalse(capture.paired)
        XCTAssertFalse(capture.supportsCapture)
        // This Apple entry point has no assembled Local provider and never calls Rust admission.
        capture.enable(configuration: try configuration(for: library), managementToken: nil)
        XCTAssertFalse(capture.enabling)
        let failure = try XCTUnwrap(capture.operationError as? CaptureError)
        guard case let .Failed(first, cleanup) = failure else { return XCTFail("Missing typed Unsupported") }
        XCTAssertEqual(first.kind, .unsupported)
        XCTAssertTrue(cleanup.isEmpty)
        XCTAssertNil(capture.state)
        XCTAssertFalse(capture.canCopyConnection)
        XCTAssertNil(capture.connectionExpiresAt)
        try await library.library.refresh()
        let report = try await library.close()
        XCTAssertNil(report.capture)
        XCTAssertNil(capture.closeReport)
        XCTAssertNil(capture.ownedCloseError)
        XCTAssertTrue(capture.observerErrors.isEmpty)
        XCTAssertEqual(capture.operationError as? CaptureError, failure)
        assertLibraryDrained(report)
        let repeated = try await library.library.close()
        XCTAssertEqual(repeated, report)
        XCTAssertTrue(library.state.closed)
        presentation = nil
    }

    func testPairCaptureAndLibraryJoinSurviveCloseObserverCancellation() async throws {
        let library = try await open(paired: true)
        let capture = library.capture
        XCTAssertTrue(capture.supportsCapture)
        let config = try configuration(for: library)
        capture.enable(configuration: config, managementToken: try input("TROVE_CAPTURE_TEST_MANAGEMENT_TOKEN"))
        try await eventually("actual Pair receiver connection") { !capture.enabling }
        // Never interpolate credentials or connection DTOs into assertion output.
        XCTAssertNil(capture.operationError)
        XCTAssertTrue(capture.paired)
        XCTAssertEqual(capture.configuration, config)
        XCTAssertTrue(capture.canCopyConnection)
        XCTAssertGreaterThan(try XCTUnwrap(capture.connectionExpiresAt), Date())
        let initial = try XCTUnwrap(capture.state)
        XCTAssertTrue(initial.accepting && !initial.closed)
        XCTAssertTrue(initial.transfers.isEmpty)
        XCTAssertNil(capture.readyFile(captureID: "not-received"))
        XCTAssertNil(initial.failure)

        let observer = Task { try await capture.close() }
        observer.cancel()
        let report = try await library.close()
        let rawReport = try await library.library.close()
        XCTAssertEqual(report, rawReport)
        let captureReport = try XCTUnwrap(report.capture)
        XCTAssertEqual(capture.closeReport, captureReport)
        let repeatedCapture = try await capture.close()
        XCTAssertEqual(repeatedCapture, captureReport)
        let observedCapture = try await observer.value
        XCTAssertEqual(observedCapture, captureReport)
        XCTAssertTrue(captureReport.localDrained)
        XCTAssertNil(captureReport.firstError)
        XCTAssertTrue(captureReport.cleanupErrors.isEmpty)
        XCTAssertEqual(capture.state?.closed, true)
        XCTAssertEqual(capture.state?.accepting, false)
        XCTAssertTrue(capture.observerErrors.isEmpty)
        XCTAssertNil(capture.ownedCloseError)
        XCTAssertNil(capture.connectionExpiresAt)
        XCTAssertFalse(capture.canCopyConnection)
        assertLibraryDrained(report)
        presentation = nil
    }

    func testCloseBeforeCaptureAdmissionPreservesTypedClosedWithoutAReport() async throws {
        let library = try await open(paired: true)
        let capture = library.capture
        capture.enable(configuration: try configuration(for: library),
            managementToken: try input("TROVE_CAPTURE_TEST_MANAGEMENT_TOKEN"))
        // No suspension: Rust Library admission closes before the scheduled UI start runs.
        library.beginClose()
        do {
            _ = try await library.close()
            XCTFail("The cancelled start must remain visible even when no Capture was admitted")
        } catch {
            let failure = try XCTUnwrap(error as? CaptureError)
            guard case let .Failed(first, cleanup) = failure else { return XCTFail("Missing typed Closed") }
            XCTAssertEqual(first.kind, .closed)
            XCTAssertTrue(cleanup.isEmpty)
            XCTAssertEqual(capture.operationError as? CaptureError, failure)
        }
        let report = try XCTUnwrap(library.closeReport)
        XCTAssertNil(report.capture)
        XCTAssertNil(capture.closeReport, "No successful close report may be invented for an unadmitted session")
        XCTAssertFalse(capture.canCopyConnection)
        assertLibraryDrained(report)
        presentation = nil
    }

    func testWorkerCloseFailurePrecedesCleanupAndIncompleteDrain() {
        let worker = CaptureFailure(kind: .worker, errorId: nil)
        let cleanup = CaptureFailure(kind: .io, errorId: nil)
        let report = CaptureCloseReport(localDrained: false, firstError: worker, cleanupErrors: [cleanup])
        XCTAssertThrowsError(try LibraryCapturePresentation.requireDrained(report)) { error in
            XCTAssertEqual(error as? CaptureError, .Failed(firstError: worker, cleanupErrors: [cleanup]))
        }
    }

    private func open(paired: Bool) async throws -> LibraryPresentation {
        let root = try input(paired ? "TROVE_CAPTURE_TEST_ROOT" : "TROVE_CAPTURE_LOCAL_TEST_ROOT")
        let location: LibraryLocation = paired
            ? .pair(pairingId: try input("TROVE_CAPTURE_TEST_PAIRING")) : .local
        let library = try await LibraryPresentation.open(LibraryConfiguration(
            root: URL(fileURLWithPath: root, isDirectory: true),
            workspaceID: try input(paired ? "TROVE_CAPTURE_TEST_WORKSPACE" : "TROVE_CAPTURE_LOCAL_TEST_WORKSPACE"),
            location: location))
        presentation = library
        try await eventually("existing Library directory") { library.canBrowse }
        let parent = ProcessInfo.processInfo.environment[
            paired ? "TROVE_CAPTURE_TEST_PARENT_ITEM_ID" : "TROVE_CAPTURE_LOCAL_TEST_PARENT_ITEM_ID"]
        if let parent {
            library.showDirectory(parent)
            try await eventually("selected Capture folder") {
                library.canBrowse && library.state.parentItemId == parent
            }
        }
        XCTAssertNil(library.state.error)
        return library
    }

    private func configuration(for library: LibraryPresentation) throws -> CaptureConfig {
        CaptureConfig(parentItemId: library.state.parentItemId, route: .direct, maxFileBytes: 512 * 1024 * 1024,
            extensionOrigin: try input("TROVE_CAPTURE_TEST_EXTENSION_ORIGIN"), listenPort: 0)
    }

    private func input(_ name: String) throws -> String {
        let value = try XCTUnwrap(ProcessInfo.processInfo.environment[name], "Central execution must supply \(name)")
        XCTAssertFalse(value.isEmpty, "Missing \(name)")
        return value
    }

    private func assertLibraryDrained(_ report: LibraryCloseReport, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertNil(report.firstError, file: file, line: line)
        XCTAssertTrue(report.cleanupErrors.isEmpty, file: file, line: line)
        XCTAssertTrue(report.mediaDrained && report.cacheClosed && report.clientLocalDrained, file: file, line: line)
        XCTAssertEqual(report.hostClosed, true, file: file, line: line)
        // Transport cleanup acknowledgement remains separate from local drain.
    }

    private func eventually(_ stage: String, _ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(90)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for \(stage); no result is inferred")
                throw NSError(domain: "Trove.LibraryCapture", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }
}
