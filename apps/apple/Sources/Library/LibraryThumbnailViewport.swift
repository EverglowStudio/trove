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
    let model: MediaModel
    let presentation: LibraryPresentation
    var onMeasurementsChanged: (([String: LibraryThumbnailMeasurement]) -> Void)?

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

    init(model: MediaModel, presentation: LibraryPresentation) {
        self.model = model
        self.presentation = presentation
        super.init(nibName: nil, bundle: nil)
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        scrollView.delegate = self
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(scrollView)

        stackView.axis = .vertical
        stackView.spacing = 4
        stackView.translatesAutoresizingMaskIntoConstraints = false
        scrollView.addSubview(stackView)

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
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
        for entry in state.entries {
            let row = UIView()
            row.accessibilityIdentifier = "trove.library-entry.\(entry.rowIdentity)"
            let thumb = LibraryThumbnailRowView(presentation: presentation.thumbnails, entry: entry)
            let label = UILabel()
            label.text = entry.displayName
            label.font = .systemFont(ofSize: 13)
            label.lineBreakMode = .byTruncatingTail

            let hstack = UIStackView(arrangedSubviews: [thumb, label])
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
        if frames.isEmpty {
            presentation.thumbnails.withdraw()
        } else {
            presentation.thumbnails.show(pageRevision: revision, viewport: viewport, frames: frames)
        }
    }
}
