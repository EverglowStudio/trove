import Combine
import Foundation
import SwiftUI
import TroveFfiApple

@MainActor
private final class ThumbnailEntry {
    let url: URL
    let scoped: Bool
    let media: TroveMediaSession
    let image: ImagePresentation
    init(url: URL, scoped: Bool, media: TroveMediaSession, image: ImagePresentation) {
        self.url = url; self.scoped = scoped; self.media = media; self.image = image
    }
    func close() async throws {
        var failure: Error?
        do { try await image.close() } catch { failure = error }
        do { try await media.close().requireSuccess() } catch { failure = failure ?? error }
        if scoped { url.stopAccessingSecurityScopedResource() }
        if let failure { throw failure }
    }
}

/// Four visible thumbnails, with one serial lifecycle and no retained bitmap cache.
@MainActor
final class FileThumbnails: ObservableObject {
    @Published private(set) var images: [URL: ImagePresentation] = [:]
    @Published private(set) var closeError: String?
    private var entries: [ThumbnailEntry] = []
    private var wanted: [URL] = []
    private var revision: UInt64 = 0
    private var completed: UInt64 = 0
    private var worker: Task<Void, Never>?

    func show(_ urls: [URL]) {
        wanted = Array(urls.prefix(4))
        revision += 1
        for entry in entries { entry.image.beginClose() }
        guard worker == nil else { return }
        worker = Task {
            await reconcile()
            worker = nil
        }
    }
    func close() async {
        show([])
        await worker?.value
    }
    private func reconcile() async {
        while completed != revision {
            let current = revision
            images = [:]
            for entry in entries {
                do { try await entry.close() } catch { closeError = String(describing: error) }
            }
            entries = []
            if current != revision { continue }
            for url in wanted where MediaSelectionKind(url: url) == .image {
                if current != revision { break }
                let scoped = url.startAccessingSecurityScopedResource()
                var media: TroveMediaSession?
                do {
                    let opened = try await TroveMediaSession.openFile(path: url.path); media = opened
                    if current != revision {
                        try await opened.close().requireSuccess(); media = nil
                        if scoped { url.stopAccessingSecurityScopedResource() }; break
                    }
                    let image = try ImagePresentation(media: opened, clock: false) { _ in }
                    entries.append(ThumbnailEntry(url: url, scoped: scoped, media: opened, image: image))
                    images[url] = image
                    media = nil
                } catch {
                    if let media { do { try await media.close().requireSuccess() } catch { closeError = String(describing: error) } }
                    if scoped { url.stopAccessingSecurityScopedResource() }
                }
            }
            completed = current
        }
    }
}

struct SelectedFiles: View {
    @ObservedObject var model: MediaModel
    @ObservedObject private var thumbnails: FileThumbnails
    @State private var page = 0
    init(model: MediaModel) { self.model = model; self.thumbnails = model.thumbnails }
    private var pageCount: Int { max(1, (model.selections.count + 3) / 4) }
    private var urls: [URL] { Array(model.selections.dropFirst(min(page, pageCount - 1) * 4).prefix(4)) }
    var body: some View {
        if !model.selections.isEmpty {
            Section("Selected files") {
                ForEach(urls, id: \.self) { url in
                    Button { model.choose(url) } label: {
                        HStack {
                            FileThumbnail(presentation: thumbnails.images[url])
                            Text(url.lastPathComponent).lineLimit(2)
                        }
                    }.disabled(model.transitioning || model.quitting)
                }
                if let error = thumbnails.closeError { Text("Thumbnail close: \(error)").font(.footnote).foregroundStyle(.red) }
                if pageCount > 1 {
                    HStack {
                        Button("Previous files") { page -= 1 }.disabled(page == 0).accessibilityIdentifier("trove.files-previous")
                        Spacer(); Text("\(page + 1) / \(pageCount)")
                        Spacer()
                        Button("Next files") { page += 1 }.disabled(page == pageCount - 1).accessibilityIdentifier("trove.files-next")
                    }
                }
            }
            .onAppear { refresh() }
            .onChange(of: page) { _ in refresh() }
            .onChange(of: model.selections) { _ in page = 0; refresh() }
            .onChange(of: model.isOpen) { _ in refresh() }
        }
    }
    private func refresh() { model.thumbnails.show(model.isOpen ? urls : []) }
}

private struct FileThumbnail: View {
    let presentation: ImagePresentation?
    var body: some View {
        Group {
            if let presentation { ImageStage(presentation: presentation).id(ObjectIdentifier(presentation)) }
            else { Image(systemName: "doc").foregroundStyle(.secondary) }
        }.frame(width: 40, height: 48).accessibilityHidden(true)
    }
}
