import Combine
import CoreGraphics
import TroveFfiApple
import UIKit

struct LibraryThumbnailMeasurement: Equatable, Sendable {
    let revision: UInt64
    let frame: CGRect
}

/// Pure UIKit directory list view controller with real scroll-viewport thumbnail measurement,
/// withdrawal, and remounting (migrating `LibraryThumbnailViewport` off SwiftUI).
@MainActor
final class LibraryDirectoryViewController: UIViewController, UIScrollViewDelegate {
    let presentation: LibraryPresentation
    var onSelectEntry: ((LibraryEntry) -> Void)?
    var canProbeEntry: ((LibraryEntry) -> Bool)?
    var onProbeEntry: ((LibraryEntry) -> Void)?
    var onMeasurementsChanged: (([String: LibraryThumbnailMeasurement]) -> Void)?

    private let toolbarStack = UIStackView()
    private let rootButton = UIButton(type: .system)
    private let refreshButton = UIButton(type: .system)
    private let nextPageButton = UIButton(type: .system)
    private let scrollView = UIScrollView()
    private let stackView = UIStackView()
    private var rowViews: [(entry: LibraryEntry, container: UIView, thumb: LibraryThumbnailRowView)] = []
    private var cancellables: Set<AnyCancellable> = []
    private(set) var measurements: [String: LibraryThumbnailMeasurement] = [:]
    var isDirectoryMounted = true {
        didSet {
            guard oldValue != isDirectoryMounted else { return }
            if !isDirectoryMounted {
                clearRowsAndWithdraw()
            } else {
                rebuildRows()
                measureVisibleRows()
            }
        }
    }

    init(
        presentation: LibraryPresentation,
        onSelectEntry: ((LibraryEntry) -> Void)? = nil,
        canProbeEntry: ((LibraryEntry) -> Bool)? = nil,
        onProbeEntry: ((LibraryEntry) -> Void)? = nil
    ) {
        self.presentation = presentation
        self.onSelectEntry = onSelectEntry
        self.canProbeEntry = canProbeEntry
        self.onProbeEntry = onProbeEntry
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground

        // 3A-P1-18: Reachable pure-UIKit library browsing controls (Root / Refresh / Next Page).
        rootButton.setTitle("Root", for: .normal)
        rootButton.accessibilityIdentifier = "trove.library.root"
        rootButton.addTarget(self, action: #selector(handleRootTapped), for: .touchUpInside)

        refreshButton.setTitle("Refresh", for: .normal)
        refreshButton.accessibilityIdentifier = "trove.library.refresh"
        refreshButton.addTarget(self, action: #selector(handleRefreshTapped), for: .touchUpInside)

        nextPageButton.setTitle("Next Page", for: .normal)
        nextPageButton.accessibilityIdentifier = "trove.library.next-page"
        nextPageButton.addTarget(self, action: #selector(handleNextPageTapped), for: .touchUpInside)

        toolbarStack.axis = .horizontal
        toolbarStack.spacing = 8
        toolbarStack.alignment = .center
        toolbarStack.translatesAutoresizingMaskIntoConstraints = false
        toolbarStack.addArrangedSubview(rootButton)
        toolbarStack.addArrangedSubview(refreshButton)
        toolbarStack.addArrangedSubview(nextPageButton)
        toolbarStack.addArrangedSubview(UIView())
        view.addSubview(toolbarStack)

        scrollView.delegate = self
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scrollView)

        stackView.axis = .vertical
        stackView.spacing = 4
        stackView.translatesAutoresizingMaskIntoConstraints = false
        scrollView.addSubview(stackView)

        NSLayoutConstraint.activate([
            toolbarStack.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 4),
            toolbarStack.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 8),
            toolbarStack.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -8),
            toolbarStack.heightAnchor.constraint(equalToConstant: 30),

            scrollView.topAnchor.constraint(equalTo: toolbarStack.bottomAnchor, constant: 4),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor),

            stackView.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor, constant: 8),
            stackView.leadingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.leadingAnchor, constant: 8),
            stackView.trailingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.trailingAnchor, constant: -8),
            stackView.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor, constant: -8),
        ])

        presentation.$state
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                self?.rebuildRows()
                self?.measureVisibleRows()
            }
            .store(in: &cancellables)

        rebuildRows()
    }

    @objc private func handleRootTapped() {
        presentation.showDirectory(nil)
    }

    @objc private func handleRefreshTapped() {
        presentation.refresh()
    }

    @objc private func handleNextPageTapped() {
        presentation.nextPage()
    }

    override func viewDidLayoutSubviews() {
        super.viewDidLayoutSubviews()
        measureVisibleRows()
    }

    override func viewWillDisappear(_ animated: Bool) {
        super.viewWillDisappear(animated)
        presentation.thumbnails.withdraw()
    }

    func scrollViewDidScroll(_ scrollView: UIScrollView) {
        measureVisibleRows()
    }

    private func clearRowsAndWithdraw() {
        stackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
        rowViews = []
        measurements = [:]
        onMeasurementsChanged?([:])
        presentation.thumbnails.withdraw()
    }

    private func rebuildRows() {
        guard isDirectoryMounted else {
            clearRowsAndWithdraw()
            return
        }
        stackView.arrangedSubviews.forEach { $0.removeFromSuperview() }
        rowViews = []
        let state = presentation.state
        rootButton.isEnabled = presentation.canBrowse && state.parentItemId != nil
        refreshButton.isEnabled = presentation.canBrowse
        nextPageButton.isEnabled = presentation.canBrowse && state.hasMore

        for entry in state.entries {
            let row = UIView()
            row.accessibilityIdentifier = "trove.library-entry.\(entry.rowIdentity)"
            let thumb = LibraryThumbnailRowView(presentation: presentation.thumbnails, entry: entry)

            // 3A-P1-18: Make every folder & file entry clickable to browse or open!
            let entryButton = UIButton(type: .system)
            entryButton.setTitle(entry.displayName, for: .normal)
            entryButton.titleLabel?.font = .systemFont(ofSize: 13)
            entryButton.titleLabel?.lineBreakMode = .byTruncatingTail
            entryButton.contentHorizontalAlignment = .leading
            entryButton.accessibilityIdentifier = "trove.library-entry.open.\(entry.rowIdentity)"
            entryButton.addAction(UIAction { [weak self] _ in
                self?.onSelectEntry?(entry)
            }, for: .touchUpInside)

            var arranged: [UIView] = [thumb, entryButton]
            if canProbeEntry?(entry) == true {
                let probeBtn = UIButton(type: .system)
                probeBtn.setTitle("Remux", for: .normal)
                probeBtn.titleLabel?.font = .systemFont(ofSize: 11, weight: .medium)
                probeBtn.accessibilityIdentifier = "trove.library-entry.probe.\(entry.rowIdentity)"
                probeBtn.setContentHuggingPriority(.required, for: .horizontal)
                probeBtn.addAction(UIAction { [weak self] _ in
                    self?.onProbeEntry?(entry)
                }, for: .touchUpInside)
                arranged.append(probeBtn)
            }

            let hstack = UIStackView(arrangedSubviews: arranged)
            hstack.axis = .horizontal
            hstack.spacing = 8
            hstack.alignment = .center
            hstack.translatesAutoresizingMaskIntoConstraints = false
            row.addSubview(hstack)
            NSLayoutConstraint.activate([
                hstack.topAnchor.constraint(equalTo: row.topAnchor, constant: 2),
                hstack.leadingAnchor.constraint(equalTo: row.leadingAnchor),
                hstack.trailingAnchor.constraint(equalTo: row.trailingAnchor),
                hstack.bottomAnchor.constraint(equalTo: row.bottomAnchor, constant: -2),
                row.heightAnchor.constraint(equalToConstant: 52),
            ])
            stackView.addArrangedSubview(row)
            rowViews.append((entry: entry, container: row, thumb: thumb))
        }
        view.layoutIfNeeded()
    }

    func measureVisibleRows() {
        guard isDirectoryMounted, view.window != nil else {
            if !measurements.isEmpty {
                measurements = [:]
                onMeasurementsChanged?([:])
            }
            presentation.thumbnails.withdraw()
            return
        }
        let revision = presentation.state.revision
        let viewport = CGRect(origin: .zero, size: scrollView.bounds.size)
        guard viewport.width > 0, viewport.height > 0 else { return }

        var nextMeasurements: [String: LibraryThumbnailMeasurement] = [:]
        var frames: [String: CGRect] = [:]
        for item in rowViews {
            let rectInViewport = item.container.convert(item.container.bounds, to: scrollView)
            let shifted = rectInViewport.offsetBy(dx: -scrollView.contentOffset.x, dy: -scrollView.contentOffset.y)
            nextMeasurements[item.entry.rowIdentity] = LibraryThumbnailMeasurement(revision: revision, frame: shifted)
            frames[item.entry.rowIdentity] = shifted
        }
        measurements = nextMeasurements
        onMeasurementsChanged?(nextMeasurements)
        // Local Apple libraries cannot derive thumbnails. An unsupported request
        // would become the library's first error even when only browsing files.
        guard case .pair = presentation.location else { return }
        if frames.isEmpty {
            presentation.thumbnails.withdraw()
        } else {
            presentation.thumbnails.show(pageRevision: revision, viewport: viewport, frames: frames)
        }
    }
}
