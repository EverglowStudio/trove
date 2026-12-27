import Foundation

#if os(macOS)
// The standalone Swift host links the generated bindings directly.
@main
enum MediaHostSmoke {
    static func main() async throws {
        let script = #"export function catalog() { return {items:[{key:"one",title:"Episode 1",stream:"/one.mp4"},{key:"two",title:"Episode 2",stream:"/two.mp4"}]} }"#
        let titles = try await approvedCatalog(workspaceId: "personal", script: script)
        guard titles == ["Episode 1", "Episode 2"] else { throw CatalogError.wrongEntries }
        print("Swift → UniFFI → Rust: approved, reopened, observed 2 entries, disabled, drained")
    }
}
#else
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
        let script = #"export function catalog() { return {items:[{key:"one",title:"Episode 1",stream:"/one.mp4"}]} }"#
        let titles = try await approvedCatalog(workspaceId: "local", script: script)
        XCTAssertEqual(titles, ["Episode 1"])
    }
}
#endif

private enum CatalogError: Error { case notEmpty, notRestored, wrongEntries, notDisabled, notDrained }

@MainActor
private func approvedCatalog(workspaceId: String, script: String) async throws -> [String] {
    let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    defer { try? FileManager.default.removeItem(at: root) }
    let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: workspaceId)
    let browser = TroveMediaBrowser(library: library)
    let manifest = #"{"id":"fixture","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#
    let preview = try TroveMediaPreview.local(manifest: manifest, script: script)
    guard browser.snapshot().plugins.isEmpty else { throw CatalogError.notEmpty }
    // This in-memory catalog performs no HTTP calls.
    let grant = MediaPluginGrant(digest: preview.info().digest, instance: "test", base: "https://example.invalid/",
                                 allowLocal: false, allowPost: false, scraperId: nil, access: nil)
    let key = try await browser.install(preview: preview, grant: grant, trial: .catalog(title: ""))
    try await browser.close()
    let reopened = TroveMediaBrowser(library: library)
    try await reopened.restore()
    guard reopened.snapshot().plugins.map(\.key) == [key] else { throw CatalogError.notRestored }
    let stream = reopened.states()
    try await reopened.browse(id: key, title: "")
    var observed: [String]?
    for try await page in stream where page.selected == key {
        observed = page.entries.map(\.title)
        break
    }
    try await stream.close()
    let titles = reopened.snapshot().entries.map(\.title)
    try await reopened.disable(id: key)
    let disabled = reopened.snapshot().entries.isEmpty
    try await reopened.close()
    let report = try await library.close()
    guard report.mediaDrained && report.firstError == nil else { throw CatalogError.notDrained }
    guard disabled else { throw CatalogError.notDisabled }
    guard observed == titles else { throw CatalogError.wrongEntries }
    return titles
}
