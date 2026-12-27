// Run with a matching libtrove_ffi.dylib and its own generated Swift interfaces.
import Foundation

@main
struct MediaHostSmoke {
    static func main() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let library = try await TroveLibrary.initializeLocal(root: root.path, workspaceId: "personal")
        let browser = TroveMediaBrowser(library: library)
        let manifest = #"{"id":"fixture","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#
        let script = #"export function catalog() { return {items:[{key:"one",title:"Episode 1",stream:"/one.mp4"},{key:"two",title:"Episode 2",stream:"/two.mp4"}]} }"#
        let preview = try TroveMediaPreview.local(manifest: manifest, script: script)
        precondition(browser.snapshot().plugins.isEmpty)
        let grant = MediaPluginGrant(digest: preview.info().digest, instance: "test", base: "https://example.invalid/",
                                     allowLocal: false, allowPost: false, scraperId: nil, access: nil)
        let key = try await browser.install(preview: preview, grant: grant, trial: .catalog(title: ""))
        try await browser.close()
        let reopened = TroveMediaBrowser(library: library)
        try await reopened.restore()
        precondition(reopened.snapshot().plugins.map(\.key) == [key])
        let stream = reopened.states()
        try await reopened.browse(id: key, title: "")
        for try await page in stream where page.selected == key {
            precondition(page.entries.map(\.title) == ["Episode 1", "Episode 2"])
            break
        }
        try await stream.close()
        try await reopened.disable(id: key)
        precondition(reopened.snapshot().entries.isEmpty)
        try await reopened.close()
        let report = try await library.close()
        precondition(report.mediaDrained && report.firstError == nil)
        print("Swift → UniFFI → Rust: approved, reopened, observed 2 entries, disabled, drained")
    }
}
