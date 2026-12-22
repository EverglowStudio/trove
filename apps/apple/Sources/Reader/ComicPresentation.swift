import Combine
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
        opening = Task { [weak self] in
            guard let self else { return }
            do {
                let comic = try await TroveComicSession.open(media: media, format: format)
                self.comic = comic
                if self.retired { return }
                self.info = try comic.info()
                self.showIndex(nil)
                let updates = comic.states(); self.stream = updates
                self.reader = Task { [weak self] in
                    do { for try await state in updates { self?.accept(state) } }
                    catch { self?.record(error) }
                }
                self.accept(comic.snapshot())
            } catch { self.record(error); throw error }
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
    func strip(offset: CGFloat, height: CGFloat) {
        guard !retired, let comic, height > 0 else { return }
        do { accept(try comic.measureStrip(offset: Double(offset), pageHeight: Double(height),
            viewportHeight: Double(height))) } catch { record(error) }
    }
    func showIndex(_ cursor: ComicCursor?) {
        guard !retired, let comic else { return }
        do { index = try comic.indexPage(cursor: cursor, limit: nil) } catch { record(error) }
    }
    func close() async throws {
        if let closing { return try await closing.value }
        retired = true
        for page in pages { page.image.beginClose() }
        if comic == nil { do { _ = try media.command(command: .close) } catch { record(error) } }
        let task = Task { @MainActor in
            _ = await self.opening?.result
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
    override init(frame: CGRect) {
        super.init(frame: frame)
        delegate = self
        backgroundColor = .secondarySystemBackground
        accessibilityIdentifier = "trove.comic-surface"
    }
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
        guard let presentation, presentation.state?.mode == .verticalStrip else { return }
        presentation.strip(offset: contentOffset.y, height: bounds.height)
    }
}

/// Pure UIKit comic reader controls hosting `ComicStageView` and archive navigation.
@MainActor
final class ComicReaderView: UIView {
    let presentation: ComicPresentation
    let stageView = ComicStageView()
    private var cancellables: Set<AnyCancellable> = []

    private let stack = UIStackView()
    private let positionLabel = UILabel()
    private let previousButton = UIButton(type: .system)
    private let nextButton = UIButton(type: .system)
    private let layoutControl = UISegmentedControl(items: ["Single", "Double", "Strip"])
    private let directionControl = UISegmentedControl(items: ["LTR", "RTL"])
    private let pageField = UITextField()
    private let goButton = UIButton(type: .system)
    private let errorLabel = UILabel()

    init(presentation: ComicPresentation, minStageHeight: CGFloat = 420) {
        self.presentation = presentation
        super.init(frame: .zero)
        configureUI(minStageHeight: minStageHeight)
        presentation.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
        refresh()
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    private func configureUI(minStageHeight: CGFloat) {
        stack.axis = .vertical
        stack.spacing = 8
        stack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stack)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: topAnchor),
            stack.leadingAnchor.constraint(equalTo: leadingAnchor),
            stack.trailingAnchor.constraint(equalTo: trailingAnchor),
            stack.bottomAnchor.constraint(equalTo: bottomAnchor),
        ])

        stageView.translatesAutoresizingMaskIntoConstraints = false
        let minimum = stageView.heightAnchor.constraint(greaterThanOrEqualToConstant: minStageHeight)
        minimum.priority = .defaultHigh
        minimum.isActive = true
        stack.addArrangedSubview(stageView)

        positionLabel.font = .monospacedDigitSystemFont(ofSize: 12, weight: .medium)
        positionLabel.accessibilityIdentifier = "trove.comic-position"
        stack.addArrangedSubview(positionLabel)

        previousButton.setTitle("Previous page", for: .normal)
        previousButton.accessibilityIdentifier = "trove.comic-previous"
        previousButton.addTarget(self, action: #selector(handlePrev), for: .touchUpInside)

        nextButton.setTitle("Next page", for: .normal)
        nextButton.accessibilityIdentifier = "trove.comic-next"
        nextButton.addTarget(self, action: #selector(handleNext), for: .touchUpInside)

        let navRow = UIStackView(arrangedSubviews: [previousButton, nextButton])
        navRow.axis = .horizontal
        navRow.spacing = 12
        navRow.distribution = .fillEqually
        stack.addArrangedSubview(navRow)

        layoutControl.selectedSegmentIndex = 0
        layoutControl.accessibilityIdentifier = "trove.comic-layout"
        layoutControl.addTarget(self, action: #selector(handleLayoutChanged), for: .valueChanged)
        stack.addArrangedSubview(layoutControl)

        directionControl.selectedSegmentIndex = 0
        directionControl.accessibilityIdentifier = "trove.comic-direction"
        directionControl.addTarget(self, action: #selector(handleDirectionChanged), for: .valueChanged)
        stack.addArrangedSubview(directionControl)

        pageField.borderStyle = .roundedRect
        pageField.placeholder = "Page"
        pageField.keyboardType = .numberPad
        pageField.accessibilityIdentifier = "trove.comic-page"

        goButton.setTitle("Go", for: .normal)
        goButton.accessibilityIdentifier = "trove.comic-go"
        goButton.addTarget(self, action: #selector(handleGo), for: .touchUpInside)

        let pageRow = UIStackView(arrangedSubviews: [pageField, goButton])
        pageRow.axis = .horizontal
        pageRow.spacing = 8
        stack.addArrangedSubview(pageRow)

        errorLabel.font = .systemFont(ofSize: 12)
        errorLabel.textColor = .systemRed
        errorLabel.numberOfLines = 0
        stack.addArrangedSubview(errorLabel)
    }

    func refresh() {
        stageView.refresh(presentation)
        if let state = presentation.state, !state.closed {
            positionLabel.text = "\(state.visible.map { String($0 + 1) }.joined(separator: " · ")) / \(state.pageCount)"
            previousButton.isEnabled = state.canTurnBackward
            nextButton.isEnabled = state.canTurnForward
            switch state.mode {
            case .paged: layoutControl.selectedSegmentIndex = 0
            case .doublePage: layoutControl.selectedSegmentIndex = 1
            case .verticalStrip: layoutControl.selectedSegmentIndex = 2
            }
            directionControl.selectedSegmentIndex = state.direction == .leftToRight ? 0 : 1
        } else {
            previousButton.isEnabled = false
            nextButton.isEnabled = false
        }
        let errors = presentation.pageErrors.keys.sorted().compactMap { rank in
            presentation.pageErrors[rank].map { "Page \(rank + 1): \($0)" }
        }
        errorLabel.text = errors.joined(separator: "\n")
        errorLabel.isHidden = errors.isEmpty
    }

    @objc private func handlePrev() { presentation.turn(.backward) }
    @objc private func handleNext() { presentation.turn(.forward) }

    @objc private func handleLayoutChanged() {
        let direction = presentation.state?.direction ?? .leftToRight
        let mode: ComicMode
        switch layoutControl.selectedSegmentIndex {
        case 1: mode = .doublePage
        case 2: mode = .verticalStrip
        default: mode = .paged
        }
        presentation.layout(mode, direction: direction)
    }

    @objc private func handleDirectionChanged() {
        let mode = presentation.state?.mode ?? .paged
        let direction: ComicDirection = directionControl.selectedSegmentIndex == 1 ? .rightToLeft : .leftToRight
        presentation.layout(mode, direction: direction)
    }

    @objc private func handleGo() {
        guard let state = presentation.state,
              let text = pageField.text,
              let page = UInt32(text),
              page > 0, page <= state.pageCount else { return }
        presentation.goTo(page - 1)
    }
}

@MainActor
final class ComicReaderViewController: UIViewController {
    let readerView: ComicReaderView

    init(presentation: ComicPresentation) {
        readerView = ComicReaderView(presentation: presentation)
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        readerView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(readerView)
        NSLayoutConstraint.activate([
            readerView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 12),
            readerView.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 12),
            readerView.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -12),
            readerView.bottomAnchor.constraint(lessThanOrEqualTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -12),
        ])
    }
}
