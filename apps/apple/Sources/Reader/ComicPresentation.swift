import Combine
import SwiftUI
import TroveFfiApple
import UIKit

@MainActor
final class ComicPagePresentation: Identifiable {
    let id: UInt32
    let name: String
    let page: TroveComicPage
    let media: TroveMediaSession
    let image: ImagePresentation
    init(rank: UInt32, page: TroveComicPage, media: TroveMediaSession, image: ImagePresentation) {
        id = rank; name = page.info().name; self.page = page; self.media = media; self.image = image
    }
    func close() async throws {
        var failure: Error?
        do { try await image.close() } catch { failure = error }
        do { try await media.close().requireSuccess() } catch { failure = failure ?? error }
        if let failure { throw failure }
    }
}

/// The archive reader owns reading state. This owner retains only the current platform surfaces.
@MainActor
final class ComicPresentation: ObservableObject {
    @Published private(set) var state: ComicReaderState?
    @Published private(set) var info: ComicInfo?
    @Published private(set) var index: ComicIndexPage?
    @Published private(set) var indexStart: UInt32 = 0
    @Published private(set) var pages: [ComicPagePresentation] = []
    @Published private(set) var pageErrors: [UInt32: String] = [:]
    private let media: TroveMediaSession
    private let report: (Error) -> Void
    private var comic: TroveComicSession?
    private var stream: UniFfiStream<ComicReaderState>?
    private var reader: Task<Void, Never>?
    private var opening: Task<Void, Error>?
    private var rendering: Task<Void, Never>?
    private var closing: Task<Void, Error>?
    private var pending: ComicReaderState?
    private var renderedGeneration: UInt64?
    private var retired = false
    private var failure: Error?

    init(media: TroveMediaSession, format: ComicFormat, report: @escaping (Error) -> Void) {
        self.media = media; self.report = report
        opening = Task {
            do {
                let comic = try await TroveComicSession.open(media: media, format: format)
                self.comic = comic
                if retired { return }
                info = try comic.info()
                showIndex(0)
                let updates = comic.states(); stream = updates
                reader = Task { [weak self] in
                    do { for try await state in updates { self?.accept(state) } }
                    catch { self?.record(error) }
                }
                accept(comic.snapshot())
            } catch { record(error); throw error }
        }
    }
    private func record(_ error: Error) {
        if let error = error as? MediaError {
            switch error { case .Cancelled, .Stale, .Closed: return; default: break }
        }
        if let error = error as? ComicError {
            switch error { case .Cancelled, .Stale, .Closed: return; default: break }
        }
        failure = failure ?? error
        if !retired { report(error) }
    }
    private func accept(_ next: ComicReaderState) {
        guard !retired, !next.closed else { return }
        // Commands may advance the snapshot before queued stream values arrive.
        if let state, next.generation <= state.generation { return }
        state = next
        pending = next
        for page in pages { page.image.beginClose() }
        if rendering == nil {
            rendering = Task {
                await renderLatest()
                rendering = nil
            }
        }
    }
    private func releasePages() async {
        // Drop all page handles after their real image/media drain, before archive close.
        for page in pages { page.image.beginClose() }
        for page in pages {
            do { try await page.close() } catch { record(error) }
        }
        pages = []
    }
    private func renderLatest() async {
        while let next = pending, !retired {
            pending = nil
            if next.generation == renderedGeneration { continue }
            await releasePages()
            guard !retired, let comic, comic.snapshot().generation == next.generation else { continue }
            renderedGeneration = next.generation
            pageErrors = [:]
            for rank in next.visible {
                if retired || comic.snapshot().generation != next.generation { break }
                var candidateMedia: TroveMediaSession?
                do {
                    let page = try await comic.openPage(rank: rank)
                    let pageMedia = page.media(); candidateMedia = pageMedia
                    // Archive, page-media and image generations are distinct domains.
                    guard !retired, page.generation() == comic.snapshot().generation else {
                        try await pageMedia.close().requireSuccess(); candidateMedia = nil; break
                    }
                    let image = try ImagePresentation(media: pageMedia) { [weak self] error in
                        guard let self, self.state?.generation == next.generation, !self.retired else { return }
                        self.pageErrors[rank] = String(describing: error)
                    }
                    pages.append(ComicPagePresentation(rank: rank, page: page, media: pageMedia, image: image))
                    candidateMedia = nil
                } catch {
                    if let candidateMedia {
                        do { try await candidateMedia.close().requireSuccess() } catch { record(error) }
                    }
                    if retired { record(error); break }
                    if comic.snapshot().generation != next.generation { break }
                    pageErrors[rank] = String(describing: error)
                }
            }
        }
    }
    func layout(_ mode: ComicMode, direction: ComicDirection) {
        guard !retired, let comic else { return }
        do { accept(try comic.setLayout(mode: mode, direction: direction)) } catch { record(error) }
    }
    func turn(_ turn: ComicTurn) {
        guard !retired, let comic else { return }
        do { accept(try comic.turn(turn: turn)) } catch { record(error) }
    }
    func goTo(_ rank: UInt32) {
        guard !retired, let comic else { return }
        do { accept(try comic.goTo(rank: rank)) } catch { record(error) }
    }
    func strip(first: UInt32, count: UInt32) {
        guard !retired, let comic, state?.mode == .verticalStrip else { return }
        do { accept(try comic.setStripWindow(first: first, count: count)) } catch { record(error) }
    }
    func showIndex(_ first: UInt32) {
        guard !retired, let comic, let info, first < info.pageCount else { return }
        do {
            index = try comic.indexPage(cursor: first == 0 ? nil : ComicCursor(archiveKey: info.archiveKey, next: first), limit: 8)
            indexStart = first
        } catch { record(error) }
    }
    func close() async throws {
        if let closing { return try await closing.value }
        retired = true
        for page in pages { page.image.beginClose() }
        if comic == nil { do { _ = try media.command(command: .close) } catch { record(error) } }
        let task = Task { @MainActor in
            _ = await self.opening?.result
            // Start the archive reader's cooperative cancellation before waiting for a page
            // read. Keep the close task and all page owners until actual drain.
            let archiveClose = Task { @MainActor in
                do { try await self.comic?.close() } catch { self.record(error) }
            }
            await self.rendering?.value
            await self.releasePages()
            await archiveClose.value
            self.state = self.comic?.snapshot()
            await self.reader?.value
            do { try await self.stream?.close() } catch { self.record(error) }
            self.reader = nil; self.stream = nil; self.comic = nil; self.opening = nil
            if let failure = self.failure { throw failure }
        }
        closing = task
        try await task.value
    }
}

@MainActor
final class ComicStageView: UIScrollView, UIScrollViewDelegate {
    var presentation: ComicPresentation?
    private var views: [UInt32: ImageStageView] = [:]
    private var lastFirst: UInt32?
    override init(frame: CGRect) { super.init(frame: frame); delegate = self; backgroundColor = .secondarySystemBackground }
    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }
    func refresh(_ presentation: ComicPresentation) {
        self.presentation = presentation
        for (rank, view) in views where !presentation.pages.contains(where: { $0.id == rank && $0.image === view.presentation }) {
            view.removeFromSuperview(); views.removeValue(forKey: rank)
        }
        for page in presentation.pages where views[page.id] == nil {
            let view = ImageStageView(presentation: page.image)
            views[page.id] = view; addSubview(view)
        }
        setNeedsLayout()
    }
    override func layoutSubviews() {
        super.layoutSubviews()
        guard let presentation, let state = presentation.state else { return }
        let strip = state.mode == .verticalStrip
        isScrollEnabled = strip
        contentSize = CGSize(width: bounds.width, height: strip ? CGFloat(state.pageCount) * bounds.height : bounds.height)
        let count = max(1, state.visible.count)
        for (offset, rank) in state.visible.enumerated() {
            views[rank]?.frame = strip ? CGRect(x: 0, y: CGFloat(rank) * bounds.height, width: bounds.width, height: bounds.height)
                : CGRect(x: CGFloat(offset) * bounds.width / CGFloat(count), y: 0, width: bounds.width / CGFloat(count), height: bounds.height)
        }
        if strip, lastFirst != state.first {
            let measured = UInt32(max(0, floor(contentOffset.y / max(1, bounds.height))))
            if measured != state.first { contentOffset.y = CGFloat(state.first) * bounds.height }
        } else if !strip { contentOffset = .zero }
        lastFirst = state.first
    }
    func scrollViewDidScroll(_ scrollView: UIScrollView) {
        guard let presentation, let state = presentation.state, state.mode == .verticalStrip, state.pageCount > 0 else { return }
        let height = max(1, bounds.height)
        let offset = max(0, contentOffset.y)
        let first = min(state.pageCount - 1, UInt32(floor(offset / height)))
        let count = min(3, state.pageCount - first, UInt32(ceil((offset.truncatingRemainder(dividingBy: height) + height) / height)))
        presentation.strip(first: first, count: count)
    }
}

struct ComicStage: UIViewRepresentable {
    @ObservedObject var presentation: ComicPresentation
    func makeUIView(context: Context) -> ComicStageView { ComicStageView() }
    func updateUIView(_ view: ComicStageView, context: Context) { view.refresh(presentation) }
}

struct ComicReaderControls: View {
    @ObservedObject var presentation: ComicPresentation
    @State private var pageDraft = ""
    var body: some View {
        Section("Comic") {
            ComicStage(presentation: presentation).frame(height: 420).accessibilityIdentifier("trove.comic-surface")
            if let state = presentation.state, !state.closed {
                Text("\(state.visible.map { String($0 + 1) }.joined(separator: " · ")) / \(state.pageCount)")
                    .accessibilityIdentifier("trove.comic-position")
                HStack {
                    Button("Previous page") { presentation.turn(.backward) }.disabled(state.first == 0).accessibilityIdentifier("trove.comic-previous")
                    Spacer()
                    Button("Next page") { presentation.turn(.forward) }.disabled(state.first >= state.pageCount - 1).accessibilityIdentifier("trove.comic-next")
                }
                Picker("Layout", selection: Binding(get: { state.mode }, set: { presentation.layout($0, direction: state.direction) })) {
                    Text("Single page").tag(ComicMode.paged)
                    Text("Double page").tag(ComicMode.doublePage)
                    Text("Vertical strip").tag(ComicMode.verticalStrip)
                }.accessibilityIdentifier("trove.comic-layout")
                Picker("Direction", selection: Binding(get: { state.direction }, set: { presentation.layout(state.mode, direction: $0) })) {
                    Text("Left to right").tag(ComicDirection.leftToRight)
                    Text("Right to left").tag(ComicDirection.rightToLeft)
                }.accessibilityIdentifier("trove.comic-direction")
                HStack {
                    TextField("Page", text: $pageDraft).keyboardType(.numberPad).accessibilityIdentifier("trove.comic-page")
                    Button("Go") { if let page = UInt32(pageDraft), page > 0, page <= state.pageCount { presentation.goTo(page - 1) } }
                        .accessibilityIdentifier("trove.comic-go")
                }
            }
            if presentation.info?.access == .sequentialReplay {
                Text("This archive replays earlier entries on a cache miss. Backward navigation can take longer; decoder memory is unknown.").font(.footnote)
            }
            DisclosureGroup("Pages in natural order") {
                ForEach(Array((presentation.index?.pages ?? []).enumerated()), id: \.element.entry) { offset, page in
                    Button("\(presentation.indexStart + UInt32(offset) + 1). \(page.name)") { presentation.goTo(presentation.indexStart + UInt32(offset)) }
                }
                HStack {
                    Button("Earlier entries") { presentation.showIndex(presentation.indexStart > 8 ? presentation.indexStart - 8 : 0) }.disabled(presentation.indexStart == 0)
                    Button("Later entries") { if let next = presentation.index?.next { presentation.showIndex(next.next) } }.disabled(presentation.index?.next == nil)
                }
            }
            ForEach(presentation.pageErrors.keys.sorted(), id: \.self) { rank in
                Text("Page \(rank + 1): \(presentation.pageErrors[rank] ?? "Unavailable")").foregroundStyle(.red)
            }
        }
    }
}
