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

/// Pure UIKit view displaying a paged strip of locally selected files and thumbnails.
@MainActor
final class SelectedFilesView: UIView {
    private let model: MediaModel
    private var page: UInt32 = 0
    private var cancellables: Set<AnyCancellable> = []
    private let stack = UIStackView()

    init(model: MediaModel) {
        self.model = model
        super.init(frame: .zero)
        stack.axis = .vertical
        stack.spacing = 6
        stack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: topAnchor),
            stack.leadingAnchor.constraint(equalTo: leadingAnchor),
            stack.trailingAnchor.constraint(equalTo: trailingAnchor),
            stack.bottomAnchor.constraint(equalTo: bottomAnchor),
        ])
        model.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
        model.thumbnails.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.rebuildRows() }
            }
            .store(in: &cancellables)
        refresh()
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    private var visiblePage: FileThumbnailPage {
        fileThumbnailPage(total: UInt32(clamping: model.selections.count), page: page)
    }

    private func refresh() {
        let range = visiblePage
        let urls = model.isOpen ? Array(model.selections[Int(range.start)..<Int(range.end)]) : []
        model.thumbnails.show(urls)
        rebuildRows()
    }

    private func rebuildRows() {
        stack.arrangedSubviews.forEach { $0.removeFromSuperview() }
        isHidden = model.selections.isEmpty
        guard !model.selections.isEmpty else { return }
        let range = visiblePage
        for url in model.selections[Int(range.start)..<Int(range.end)] {
            let row = UIStackView()
            row.axis = .horizontal
            row.spacing = 8
            row.alignment = .center
            if let pres = model.thumbnails.image(for: url) {
                let stage = ImageStageView(presentation: pres)
                stage.translatesAutoresizingMaskIntoConstraints = false
                NSLayoutConstraint.activate([
                    stage.widthAnchor.constraint(equalToConstant: 40),
                    stage.heightAnchor.constraint(equalToConstant: 48),
                ])
                row.addArrangedSubview(stage)
            }
            let button = UIButton(type: .system)
            button.setTitle(url.lastPathComponent, for: .normal)
            button.isEnabled = !model.transitioning && !model.quitting
            button.addAction(UIAction { [weak self] _ in self?.model.choose(url) }, for: .touchUpInside)
            row.addArrangedSubview(button)
            stack.addArrangedSubview(row)
        }
        if range.pageCount > 1 {
            let prev = UIButton(type: .system)
            prev.setTitle("Previous files", for: .normal)
            prev.accessibilityIdentifier = "trove.files-previous"
            prev.isEnabled = range.index > 0
            prev.addAction(UIAction { [weak self] _ in
                guard let self, self.page > 0 else { return }
                self.page -= 1
                self.refresh()
            }, for: .touchUpInside)

            let next = UIButton(type: .system)
            next.setTitle("Next files", for: .normal)
            next.accessibilityIdentifier = "trove.files-next"
            next.isEnabled = range.index + 1 < range.pageCount
            next.addAction(UIAction { [weak self] _ in
                guard let self else { return }
                self.page += 1
                self.refresh()
            }, for: .touchUpInside)

            let pager = UIStackView(arrangedSubviews: [prev, next])
            pager.axis = .horizontal
            pager.distribution = .fillEqually
            stack.addArrangedSubview(pager)
        }
    }
}
