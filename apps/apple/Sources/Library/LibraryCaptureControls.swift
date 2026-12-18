import Combine
import TroveFfiApple
import UIKit

/// Pure UIKit controls for Browser Capture (paired NAS with separate management authorization).
@MainActor
final class LibraryCaptureControlsView: UIView {
    private let model: MediaModel
    private let presentation: LibraryPresentation
    private let capture: LibraryCapturePresentation
    private let revealDirectory: () -> Void
    private var cancellables: Set<AnyCancellable> = []

    private let stack = UIStackView()
    private let statusLabel = UILabel()
    private let extensionField = UITextField()
    private let tokenField = UITextField()
    private let limitField = UITextField()
    private let routeControl = UISegmentedControl(items: ["Direct", "Node", "Pool"])
    private let routeIDField = UITextField()
    private let enableButton = UIButton(type: .system)
    private let copyCodeButton = UIButton(type: .system)
    private let transfersStack = UIStackView()

    init(
        model: MediaModel,
        presentation: LibraryPresentation,
        capture: LibraryCapturePresentation,
        revealDirectory: @escaping () -> Void
    ) {
        self.model = model
        self.presentation = presentation
        self.capture = capture
        self.revealDirectory = revealDirectory
        super.init(frame: .zero)
        configureUI()
        capture.objectWillChange
            .receive(on: RunLoop.main)
            .sink { [weak self] _ in
                Task { @MainActor [weak self] in self?.refresh() }
            }
            .store(in: &cancellables)
        refresh()
    }

    required init?(coder: NSCoder) { fatalError("init(coder:) is unavailable") }

    private func configureUI() {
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

        statusLabel.font = .systemFont(ofSize: 12)
        statusLabel.numberOfLines = 0
        statusLabel.accessibilityIdentifier = "trove.capture-status"
        stack.addArrangedSubview(statusLabel)

        extensionField.borderStyle = .roundedRect
        extensionField.placeholder = "Browser Helper extension ID"
        extensionField.autocapitalizationType = .none
        extensionField.autocorrectionType = .no
        extensionField.accessibilityIdentifier = "trove.capture-extension-id"

        routeControl.selectedSegmentIndex = 0
        routeControl.accessibilityIdentifier = "trove.capture-route"
        routeControl.addTarget(self, action: #selector(routeChanged), for: .valueChanged)

        routeIDField.borderStyle = .roundedRect
        routeIDField.placeholder = "Node or Pool ID"
        routeIDField.autocapitalizationType = .none
        routeIDField.autocorrectionType = .no
        routeIDField.accessibilityIdentifier = "trove.capture-route-id"

        limitField.borderStyle = .roundedRect
        limitField.placeholder = "Per-file limit (MiB)"
        limitField.text = "512"
        limitField.keyboardType = .numberPad
        limitField.accessibilityIdentifier = "trove.capture-limit"

        tokenField.borderStyle = .roundedRect
        tokenField.placeholder = "NAS management authorization"
        tokenField.isSecureTextEntry = true
        tokenField.autocapitalizationType = .none
        tokenField.autocorrectionType = .no
        tokenField.accessibilityIdentifier = "trove.capture-management-token"

        enableButton.setTitle("Enable Capture to this folder", for: .normal)
        enableButton.accessibilityIdentifier = "trove.capture-enable"
        enableButton.addTarget(self, action: #selector(handleEnable), for: .touchUpInside)

        copyCodeButton.setTitle("Copy connection code", for: .normal)
        copyCodeButton.accessibilityIdentifier = "trove.capture-copy-code"
        copyCodeButton.addTarget(self, action: #selector(handleCopy), for: .touchUpInside)

        transfersStack.axis = .vertical
        transfersStack.spacing = 6

        for view in [extensionField, routeControl, routeIDField, limitField, tokenField, enableButton, copyCodeButton, transfersStack] {
            stack.addArrangedSubview(view)
        }
    }

    private func buildDraft() -> CaptureConfig? {
        let identity = (extensionField.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        guard identity.utf8.count == 32,
              identity.utf8.allSatisfy({ (97...112).contains($0) }),
              let limit = UInt64(limitField.text ?? ""),
              limit > 0, limit <= UInt64(Int64.max) / (1024 * 1024) else { return nil }
        let selection: CaptureRoute
        switch routeControl.selectedSegmentIndex {
        case 1:
            let id = routeIDField.text ?? ""
            guard !id.isEmpty else { return nil }
            selection = .node(nodeId: id)
        case 2:
            let id = routeIDField.text ?? ""
            guard !id.isEmpty else { return nil }
            selection = .pool(poolId: id)
        default:
            selection = .direct
        }
        return CaptureConfig(
            parentItemId: presentation.state.parentItemId,
            route: selection,
            maxFileBytes: limit * 1024 * 1024,
            extensionOrigin: "chrome-extension://\(identity)",
            listenPort: 19281
        )
    }

    func refresh() {
        if !capture.supportsCapture {
            statusLabel.text = "Browser Capture is unavailable for Local Libraries."
            statusLabel.accessibilityIdentifier = "trove.capture-local-unavailable"
            for view in [extensionField, routeControl, routeIDField, limitField, tokenField, enableButton, copyCodeButton] {
                view.isHidden = true
            }
            return
        }
        statusLabel.accessibilityIdentifier = "trove.capture-status"
        let hasConfig = capture.configuration != nil
        extensionField.isHidden = hasConfig
        routeControl.isHidden = hasConfig
        routeIDField.isHidden = hasConfig || routeControl.selectedSegmentIndex == 0
        limitField.isHidden = hasConfig
        tokenField.isHidden = hasConfig || !capture.paired
        enableButton.isHidden = hasConfig
        copyCodeButton.isHidden = capture.connectionExpiresAt == nil
        copyCodeButton.isEnabled = capture.canCopyConnection && !model.transitioning && !model.quitting

        if capture.retiring { tokenField.text = "" }

        if let state = capture.state {
            statusLabel.text = state.closed ? "Capture closed" : (state.accepting ? "Receiving browser handoffs" : "Capture is not accepting handoffs")
            transfersStack.arrangedSubviews.forEach { $0.removeFromSuperview() }
            for transfer in state.transfers {
                let label = UILabel()
                label.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
                label.numberOfLines = 0
                label.text = "Capture \(transfer.receipt.captureId) · \(transfer.receipt.state)"
                label.accessibilityIdentifier = "trove.capture-task.\(transfer.receipt.captureId)"
                transfersStack.addArrangedSubview(label)
            }
        } else {
            statusLabel.text = "Save to paired Library"
        }
    }

    @objc private func routeChanged() { refresh() }

    @objc private func handleEnable() {
        guard !model.transitioning, !model.quitting, presentation.canBrowse, let draft = buildDraft() else { return }
        let directory = presentation.library.snapshot()
        guard !directory.loading, !directory.closing, !directory.closed,
              directory.parentItemId == draft.parentItemId else { return }
        let token = capture.paired ? tokenField.text : nil
        tokenField.text = ""
        capture.enable(configuration: draft, managementToken: token)
    }

    @objc private func handleCopy() {
        capture.copyConnectionCode()
    }
}
