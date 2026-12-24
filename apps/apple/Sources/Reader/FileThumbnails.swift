import Combine
import Foundation
import TroveFfiApple
import UIKit

@MainActor
private struct ThumbnailEntry {
    let url: URL
    let scoped: Bool
    let media: TroveMediaSession
    let image: ImagePresentation?

    func close() async throws {
        var failure: Error?
        do { try await image?.close() } catch { failure = error }
        do { try await media.close().requireSuccess() } catch { failure = failure ?? error }
        if scoped { url.stopAccessingSecurityScopedResource() }
        if let failure { throw failure }
    }
}

/// The Rust strip issues serial tasks. Only this actor holds security scopes and views.
@MainActor
final class FileThumbnails: ObservableObject {
    @Published private var entries: [ThumbnailEntry] = []
    @Published private(set) var closeError: String?
    private var window: TroveFileThumbnails?
    private var files: [URL] = []
    private var worker: Task<Void, Never>?

    func image(for url: URL) -> ImagePresentation? {
        entries.first { $0.url == url }?.image
    }

    func show(_ urls: [URL]) {
        guard window != nil || !urls.isEmpty else { return }
        let owner = window ?? TroveFileThumbnails.open()
        window = owner
        files = urls
        handoff(owner, owner.show(images: urls.map { MediaSelectionKind(url: $0) == .image }))
    }

    func close() async {
        guard let window else { return }
        handoff(window, window.beginClose())
        await worker?.value
        if self.window === window {
            self.window = nil
            files = []
        }
    }

    private func handoff(_ owner: TroveFileThumbnails, _ first: FileThumbnailTask?) {
        for entry in entries { entry.image?.beginClose() }
        guard let first else { return }
        worker = Task {
            var next: FileThumbnailTask? = first
            while let task = next {
                switch task.action {
                case .drain:
                    let retired = entries
                    entries = []
                    for entry in retired { await release(entry) }
                    next = owner.finishDrain(id: task.id)
                case .open(let slot):
                    if owner.isCurrent(id: task.id) {
                        await attach(files[Int(slot)], owner: owner, id: task.id)
                    }
                    next = owner.finishOpen(id: task.id, slot: slot)
                }
            }
            worker = nil
        }
    }

    private func attach(_ url: URL, owner: TroveFileThumbnails, id: UInt64) async {
        let scoped = url.startAccessingSecurityScopedResource()
        guard let media = try? await TroveMediaSession.openFile(path: url.path) else {
            if scoped { url.stopAccessingSecurityScopedResource() }
            return
        }
        let image = owner.isCurrent(id: id) ? try? ImagePresentation(media: media, clock: false, report: { _ in }) : nil
        let entry = ThumbnailEntry(url: url, scoped: scoped, media: media, image: image)
        if image != nil { entries.append(entry) }
        else { await release(entry) }
    }

    private func release(_ entry: ThumbnailEntry) async {
        do { try await entry.close() }
        catch { closeError = closeError ?? String(describing: error) }
    }
}
