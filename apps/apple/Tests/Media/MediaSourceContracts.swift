#if TROVE_LIBERIKA
import Foundation
import XCTest
import TroveFfiApple

final class MediaSourceContracts: XCTestCase {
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
        let key = try await browser.install(preview: preview, grant: grant, trialTitle: "")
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
#endif
