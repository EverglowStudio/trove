import Foundation
import XCTest
import TroveFfiApple
import UIKit
@testable import Trove

final class MediaSourceContracts: XCTestCase {
    @MainActor
    func testFirstPairingIsOfferedAndRejectsOtherWorkspacesBeforeTrust() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "local")
        let browser = TroveMediaBrowser(library: library)
        let shelf = MediaSourcesController(browser: browser)
        shelf.loadViewIfNeeded()
        let actions = (0..<shelf.tableView(shelf.tableView, numberOfRowsInSection: 0)).compactMap { row in
            let cell = shelf.tableView(shelf.tableView, cellForRowAt: IndexPath(row: row, section: 0))
            return (cell.contentConfiguration as? UIListContentConfiguration)?.text
        }
        XCTAssertTrue(actions.contains("Pair a new library"))
        XCTAssertTrue(actions.contains("Paired library"))
        let invitation = #"{"workspace_id":"other","pairing_id":"home","base_url":"https://example.invalid","trusted_cert_pem":""}"#
        XCTAssertThrowsError(try browser.previewPairing(invitation: invitation)) { error in
            XCTAssertEqual(error as? LibraryError, .PermissionDenied)
        }
        try await browser.close()
        XCTAssertThrowsError(try browser.previewPairing(invitation: invitation)) { error in
            XCTAssertEqual(error as? LibraryError, .Closed)
        }
        let report = try await library.close()
        XCTAssertNil(report.firstError)
        XCTAssertTrue(report.mediaDrained)
    }

    @MainActor
    func testDeviceApprovalSurvivesReopenAndDisable() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "local")
        let browser = TroveMediaBrowser(library: library)
        let manifest = #"{"id":"fixture","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#
        let script = #"export function catalog() { return {items:[{key:"one",title:"Episode 1",stream:"/one.mp4"}]} }"#
        let preview = try TroveMediaPreview.local(manifest: manifest, script: script)
        XCTAssertTrue(browser.snapshot().plugins.isEmpty)
        // This in-memory catalog performs no HTTP calls.
        let grant = MediaPluginGrant(digest: preview.info().digest, instance: "test", base: "https://example.invalid/",
                                     allowLocal: false, allowPost: false, scraperId: nil, access: nil)
        let key = try await browser.install(preview: preview, grant: grant, trial: .catalog(title: ""))
        try await browser.close()
        let reopened = TroveMediaBrowser(library: library)
        try await reopened.restore()
        XCTAssertEqual(reopened.snapshot().plugins.map(\.key), [key])
        try await reopened.browse(id: key, title: "")
        XCTAssertEqual(reopened.snapshot().entries.map(\.title), ["Episode 1"])
        try await reopened.disable(id: key)
        XCTAssertTrue(reopened.snapshot().entries.isEmpty)
        try await reopened.close()
        let result = try await library.close()
        XCTAssertTrue(result.mediaDrained)
        XCTAssertNil(result.firstError)
    }
}
