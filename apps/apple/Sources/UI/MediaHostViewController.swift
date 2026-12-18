import Combine
import TroveFfiApple
import UIKit
import UniformTypeIdentifiers
import WeftMediaApple

/// Pure UIKit host view controller wrapping `MediaModel` for standalone file/library inspection
/// and migrated media/comic/image/video/remux/capture XCTest contracts (retiring SwiftUI `MediaView`).
@MainActor
final class MediaHostViewController: UIViewController, UIDocumentPickerDelegate {
    let model: MediaModel

    private var cancellables: Set<AnyCancellable> = []

    private let scrollView = UIScrollView()
    private let stackView = UIStackView()

    // Status & receipt labels
    private let sourceNameLabel = UILabel()
    private let lifecycleLabel = UILabel()
    private let readReceiptLabel = UILabel()
    private let errorLabel = UILabel()

    // Action buttons preserving all accessibility identifiers + reachable library/preview/remux controls (3A-P1-18)
    private let chooseButton = UIButton(type: .system)
    private let openLibraryButton = UIButton(type: .system)
    private let closeLibraryButton = UIButton(type: .system)
    private let openButton = UIButton(type: .system)
    private let closeButton = UIButton(type: .system)
    private let playAsVideoButton = UIButton(type: .system)
    private let readButton = UIButton(type: .system)
    private let cancelButton = UIButton(type: .system)
    private let releaseButton = UIButton(type: .system)
    private let previewButton = UIButton(type: .system)
    private let originalButton = UIButton(type: .system)
    private let remuxPanel = UIStackView()
    private let remuxHeaderLabel = UILabel()
    private let remuxStreamsStack = UIStackView()
    private let submitRemuxButton = UIButton(type: .system)
    private let remuxOriginalButton = UIButton(type: .system)
    private var pickingLibraryFolder = false

    // Embedded pure UIKit sub-surfaces
    private let videoControlsView: VideoControlsView
    private let selectedFilesView: SelectedFilesView
    private let imageReaderSlot = UIView()
    private var mountedImageReader: ImageReaderView?
    private let comicReaderSlot = UIView()
    private var mountedComicReader: ComicReaderView?
    private let libraryImageSlot = UIView()
    private var mountedLibraryImageReader: LibraryImageReaderView?
    private let captureContainer = UIView()
    private var captureControlsView: LibraryCaptureControlsView?
    private let libraryDirectoryContainer = UIView()
    private var libraryDirectoryController: LibraryDirectoryViewController?
    private var mountedLibrary: LibraryPresentation?

    init(model: MediaModel = MediaModel()) {
        self.model = model
        self.videoControlsView = VideoControlsView(model: model)
        self.selectedFilesView = SelectedFilesView(model: model)
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.media-host"

        buildHierarchy()
        bindModel()
        syncFromModel()
    }

    private func buildHierarchy() {
        scrollView.translatesAutoresizingMaskIntoConstraints = false
        scrollView.alwaysBounceVertical = true
        view.addSubview(scrollView)

        stackView.axis = .vertical
        stackView.spacing = 10
        stackView.layoutMargins = UIEdgeInsets(top: 12, left: 12, bottom: 12, right: 12)
        stackView.isLayoutMarginsRelativeArrangement = true
        stackView.translatesAutoresizingMaskIntoConstraints = false
        scrollView.addSubview(stackView)

        sourceNameLabel.font = .systemFont(ofSize: 15, weight: .semibold)
        sourceNameLabel.accessibilityIdentifier = "trove.source-name"

        lifecycleLabel.font = .systemFont(ofSize: 12)
        lifecycleLabel.textColor = .secondaryLabel
        lifecycleLabel.accessibilityIdentifier = "trove.lifecycle"

        readReceiptLabel.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
        readReceiptLabel.textColor = .secondaryLabel
        readReceiptLabel.numberOfLines = 0
        readReceiptLabel.accessibilityIdentifier = "trove.read-receipt"

        errorLabel.font = .systemFont(ofSize: 12, weight: .medium)
        errorLabel.textColor = .systemRed
        errorLabel.numberOfLines = 0
        errorLabel.isHidden = true
        errorLabel.accessibilityIdentifier = "trove.error"

        configureButton(chooseButton, title: "Choose File", id: "trove.choose", action: #selector(handleChoose))
        configureButton(openLibraryButton, title: "Open Library", id: "trove.open-library", action: #selector(handleOpenLibrary))
        configureButton(closeLibraryButton, title: "Close Library", id: "trove.close-library", action: #selector(handleCloseLibrary))
        configureButton(openButton, title: "Open", id: "trove.open", action: #selector(handleOpen))
        configureButton(closeButton, title: "Close", id: "trove.close", action: #selector(handleClose))
        configureButton(playAsVideoButton, title: "Play as Video", id: "trove.play-as-video", action: #selector(handlePlayAsVideo))
        configureButton(readButton, title: "Read", id: "trove.read", action: #selector(handleRead))
        configureButton(cancelButton, title: "Cancel", id: "trove.cancel", action: #selector(handleCancel))
        configureButton(releaseButton, title: "Release", id: "trove.release", action: #selector(handleRelease))
        configureButton(previewButton, title: "Preview Image", id: "trove.library-preview", action: #selector(handleLibraryPreview))
        configureButton(originalButton, title: "Original", id: "trove.library-original", action: #selector(handleLibraryOriginal))
        configureButton(submitRemuxButton, title: "Create Remux MP4", id: "trove.remux-submit", action: #selector(handleSubmitRemux))
        configureButton(remuxOriginalButton, title: "Open Original", id: "trove.remux-original", action: #selector(handleRemuxOriginal))

        let row1 = UIStackView(arrangedSubviews: [chooseButton, openLibraryButton, closeLibraryButton, openButton, closeButton, playAsVideoButton])
        row1.axis = .horizontal
        row1.spacing = 6
        row1.distribution = .fillProportionally

        let row2 = UIStackView(arrangedSubviews: [readButton, cancelButton, releaseButton, previewButton, originalButton])
        row2.axis = .horizontal
        row2.spacing = 6
        row2.distribution = .fillProportionally

        remuxPanel.axis = .vertical
        remuxPanel.spacing = 6
        remuxPanel.isHidden = true
        remuxPanel.accessibilityIdentifier = "trove.remux-panel"
        remuxHeaderLabel.font = .systemFont(ofSize: 13, weight: .semibold)
        remuxHeaderLabel.text = "Select Streams for MP4 Remux"
        remuxStreamsStack.axis = .vertical
        remuxStreamsStack.spacing = 4
        let remuxActions = UIStackView(arrangedSubviews: [submitRemuxButton, remuxOriginalButton])
        remuxActions.axis = .horizontal
        remuxActions.spacing = 8
        remuxPanel.addArrangedSubview(remuxHeaderLabel)
        remuxPanel.addArrangedSubview(remuxStreamsStack)
        remuxPanel.addArrangedSubview(remuxActions)

        for sub in [
            sourceNameLabel,
            lifecycleLabel,
            row1,
            row2,
            remuxPanel,
            readReceiptLabel,
            errorLabel,
            selectedFilesView,
            videoControlsView,
            imageReaderSlot,
            comicReaderSlot,
            libraryImageSlot,
            captureContainer,
            libraryDirectoryContainer,
        ] {
            stackView.addArrangedSubview(sub)
        }

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            stackView.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor),
            stackView.leadingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.leadingAnchor),
            stackView.trailingAnchor.constraint(equalTo: scrollView.contentLayoutGuide.trailingAnchor),
            stackView.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor),
            stackView.widthAnchor.constraint(equalTo: scrollView.frameLayoutGuide.widthAnchor),
        ])
    }

    private func configureButton(_ button: UIButton, title: String, id: String, action: Selector) {
        var config = UIButton.Configuration.tinted()
        config.title = title
        config.contentInsets = NSDirectionalEdgeInsets(top: 6, leading: 10, bottom: 6, trailing: 10)
        button.configuration = config
        button.accessibilityIdentifier = id
        button.addTarget(self, action: action, for: .touchUpInside)
    }

    private func bindModel() {
        model.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in
                    self?.syncFromModel()
                }
            }
            .store(in: &cancellables)
    }

    private func syncFromModel() {
        sourceNameLabel.text = model.sourceName
        lifecycleLabel.text = model.lifecycle
        readReceiptLabel.text = model.readReceipt

        if let err = model.hostError {
            errorLabel.isHidden = false
            errorLabel.text = err
        } else {
            errorLabel.isHidden = true
        }

        chooseButton.isEnabled = !model.transitioning && !model.quitting
        openLibraryButton.isEnabled = !model.transitioning && !model.quitting
        closeLibraryButton.isHidden = (model.library == nil)
        closeLibraryButton.isEnabled = (model.library != nil && !model.quitting)
        openButton.isEnabled = model.canOpen
        closeButton.isEnabled = model.canCloseMedia
        playAsVideoButton.isHidden = !model.canPlayAsVideo
        playAsVideoButton.isEnabled = model.canPlayAsVideo
        readButton.isEnabled = model.canRead
        cancelButton.isEnabled = model.reading
        releaseButton.isEnabled = model.hasBytes
        previewButton.isHidden = !model.canRequestLibraryPreview
        previewButton.isEnabled = model.canRequestLibraryPreview
        originalButton.isHidden = !model.canOpenLibraryOriginal && !model.isLibraryRemux
        originalButton.isEnabled = model.canOpenLibraryOriginal || model.canOpenRemuxOriginal

        // Sync Remux stream selection controls (3A-P1-18).
        let showRemux = !model.remuxStreams.isEmpty
        remuxPanel.isHidden = !showRemux
        if showRemux {
            remuxStreamsStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
            let selectedSet = Set(model.remuxSelection)
            let selectableSet = Set(model.remuxDraft?.selectable ?? [])
            for stream in model.remuxStreams {
                let row = UIStackView()
                row.axis = .horizontal
                row.spacing = 8
                row.alignment = .center
                let toggle = UISwitch()
                toggle.isOn = selectedSet.contains(stream.index)
                toggle.isEnabled = selectableSet.contains(stream.index) && !model.transitioning
                toggle.accessibilityIdentifier = "trove.remux-stream.\(stream.index)"
                let streamIdx = stream.index
                toggle.addAction(UIAction { [weak self] action in
                    guard let sw = action.sender as? UISwitch else { return }
                    self?.model.selectRemuxStream(streamIdx, selected: sw.isOn)
                }, for: .valueChanged)
                let lbl = UILabel()
                lbl.font = .systemFont(ofSize: 12)
                lbl.text = "#\(stream.index) \(stream.kind) (\(stream.codec))"
                row.addArrangedSubview(toggle)
                row.addArrangedSubview(lbl)
                remuxStreamsStack.addArrangedSubview(row)
            }
            submitRemuxButton.isEnabled = model.canSubmitLibraryRemux
            remuxOriginalButton.isEnabled = model.canOpenRemuxOriginal
        }

        selectedFilesView.isHidden = model.selections.isEmpty
        videoControlsView.isHidden = (model.video == nil)

        // Sync ImageReaderView
        if let image = model.image {
            imageReaderSlot.isHidden = false
            if mountedImageReader?.presentation !== image {
                mountedImageReader?.removeFromSuperview()
                let reader = ImageReaderView(presentation: image)
                mountFill(reader, in: imageReaderSlot)
                mountedImageReader = reader
            }
        } else {
            imageReaderSlot.isHidden = true
            mountedImageReader?.removeFromSuperview()
            mountedImageReader = nil
        }

        // Sync ComicReaderView
        if let comic = model.comic {
            comicReaderSlot.isHidden = false
            if mountedComicReader?.presentation !== comic {
                mountedComicReader?.removeFromSuperview()
                let reader = ComicReaderView(presentation: comic)
                mountFill(reader, in: comicReaderSlot)
                mountedComicReader = reader
            }
        } else {
            comicReaderSlot.isHidden = true
            mountedComicReader?.removeFromSuperview()
            mountedComicReader = nil
        }

        // Sync LibraryImageReaderView
        if let libImage = model.libraryImage {
            libraryImageSlot.isHidden = false
            if mountedLibraryImageReader?.presentation !== libImage {
                mountedLibraryImageReader?.removeFromSuperview()
                let reader = LibraryImageReaderView(presentation: libImage)
                mountFill(reader, in: libraryImageSlot)
                mountedLibraryImageReader = reader
            }
        } else {
            libraryImageSlot.isHidden = true
            mountedLibraryImageReader?.removeFromSuperview()
            mountedLibraryImageReader = nil
        }

        // Sync Library Directory & Capture Controls
        if let library = model.library {
            if mountedLibrary !== library {
                mountedLibrary = library
                captureControlsView?.removeFromSuperview()
                captureControlsView = nil
                captureContainer.isHidden = false
                let controls = LibraryCaptureControlsView(
                    model: model,
                    presentation: library,
                    capture: library.capture,
                    revealDirectory: { [weak self] in
                        self?.libraryDirectoryContainer.isHidden = false
                    }
                )
                mountFill(controls, in: captureContainer)
                captureControlsView = controls

                if let existing = libraryDirectoryController {
                    existing.willMove(toParent: nil)
                    existing.view.removeFromSuperview()
                    existing.removeFromParent()
                    libraryDirectoryController = nil
                }
                libraryDirectoryContainer.isHidden = false
                let dirVC = LibraryDirectoryViewController(model: model, presentation: library)
                addChild(dirVC)
                mountFill(dirVC.view, in: libraryDirectoryContainer, minHeight: 240)
                dirVC.didMove(toParent: self)
                libraryDirectoryController = dirVC
            }
        } else {
            mountedLibrary = nil
            captureContainer.isHidden = true
            captureControlsView?.removeFromSuperview()
            captureControlsView = nil

            libraryDirectoryContainer.isHidden = true
            if let existing = libraryDirectoryController {
                existing.willMove(toParent: nil)
                existing.view.removeFromSuperview()
                existing.removeFromParent()
                libraryDirectoryController = nil
            }
        }
    }

    private func mountFill(_ child: UIView, in container: UIView, minHeight: CGFloat? = nil) {
        child.translatesAutoresizingMaskIntoConstraints = false
        container.addSubview(child)
        var constraints: [NSLayoutConstraint] = [
            child.topAnchor.constraint(equalTo: container.topAnchor),
            child.leadingAnchor.constraint(equalTo: container.leadingAnchor),
            child.trailingAnchor.constraint(equalTo: container.trailingAnchor),
            child.bottomAnchor.constraint(equalTo: container.bottomAnchor),
        ]
        if let minHeight {
            constraints.append(child.heightAnchor.constraint(greaterThanOrEqualToConstant: minHeight))
        }
        NSLayoutConstraint.activate(constraints)
    }

    // MARK: - Actions

    @objc private func handleChoose() {
        pickingLibraryFolder = false
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: [.item], asCopy: false)
        picker.allowsMultipleSelection = true
        picker.delegate = self
        present(picker, animated: true)
    }

    @objc private func handleOpenLibrary() {
        pickingLibraryFolder = true
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: [.folder], asCopy: false)
        picker.allowsMultipleSelection = false
        picker.delegate = self
        present(picker, animated: true)
    }

    @objc private func handleCloseLibrary() { model.closeLibrary() }
    @objc private func handleOpen() { model.setOpen(true) }
    @objc private func handleClose() { model.setOpen(false) }
    @objc private func handlePlayAsVideo() { model.playAsVideo() }
    @objc private func handleRead() { model.read() }
    @objc private func handleCancel() { model.cancelRead() }
    @objc private func handleRelease() { model.releaseBytes() }
    @objc private func handleLibraryPreview() { model.requestLibraryPreview() }
    @objc private func handleLibraryOriginal() {
        if model.canOpenLibraryOriginal {
            model.openLibraryOriginal()
        } else if model.canOpenRemuxOriginal {
            model.openRemuxOriginal()
        }
    }
    @objc private func handleSubmitRemux() { model.submitLibraryRemux() }
    @objc private func handleRemuxOriginal() { model.openRemuxOriginal() }

    func documentPicker(_ controller: UIDocumentPickerViewController, didPickDocumentsAt urls: [URL]) {
        if pickingLibraryFolder {
            pickingLibraryFolder = false
            if let root = urls.first {
                model.openLibrary(LibraryConfiguration(root: root, workspaceID: "default", location: .local))
            }
            return
        }
        model.select(.success(urls))
    }
}
