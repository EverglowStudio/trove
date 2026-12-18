import UIKit

/// Pure-UIKit modal confirmation sheet displaying a Rust `MountDiffPreview` before committing
/// changes that alter a published Finder/directory mount (`mount_plan_digest` or `publish` change).
@MainActor
final class MountDiffConfirmationViewController: UIViewController {
    let diff: MountDiffPreview
    let proposedSubroot: [String]
    let proposedPublish: Bool
    let onConfirm: () -> Void
    let onCancel: () -> Void

    private let scrollView = UIScrollView()
    private let contentStack = UIStackView()
    let summaryLabel = UILabel()
    let digestLabel = UILabel()
    let truncatedBannerLabel = UILabel()
    let confirmButton = UIButton(type: .system)
    let cancelButton = UIButton(type: .system)

    init(
        diff: MountDiffPreview,
        proposedSubroot: [String],
        proposedPublish: Bool,
        onConfirm: @escaping () -> Void,
        onCancel: @escaping () -> Void
    ) {
        self.diff = diff
        self.proposedSubroot = proposedSubroot
        self.proposedPublish = proposedPublish
        self.onConfirm = onConfirm
        self.onCancel = onCancel
        super.init(nibName: nil, bundle: nil)
        title = "Confirm Finder Mount Changes"
        modalPresentationStyle = .formSheet
        preferredContentSize = CGSize(width: 560, height: 520)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .systemBackground
        view.accessibilityIdentifier = "trove.editor.mount-diff-sheet"

        navigationItem.leftBarButtonItem = UIBarButtonItem(
            title: "Cancel",
            style: .plain,
            target: self,
            action: #selector(handleCancel)
        )

        scrollView.translatesAutoresizingMaskIntoConstraints = false
        contentStack.axis = .vertical
        contentStack.spacing = 12
        contentStack.translatesAutoresizingMaskIntoConstraints = false

        let footerBar = UIStackView(arrangedSubviews: [cancelButton, confirmButton])
        footerBar.axis = .horizontal
        footerBar.spacing = 12
        footerBar.distribution = .fillEqually
        footerBar.translatesAutoresizingMaskIntoConstraints = false

        var cancelCfg = UIButton.Configuration.tinted()
        cancelCfg.title = "Cancel"
        cancelButton.configuration = cancelCfg
        cancelButton.accessibilityIdentifier = "trove.editor.mount-diff.cancel"
        cancelButton.addTarget(self, action: #selector(handleCancel), for: .touchUpInside)

        var confirmCfg = UIButton.Configuration.filled()
        confirmCfg.title = "Confirm Mount Changes"
        confirmCfg.baseBackgroundColor = diff.conflicts.isEmpty ? .systemBlue : .systemOrange
        confirmButton.configuration = confirmCfg
        confirmButton.accessibilityIdentifier = "trove.editor.mount-diff.confirm"
        confirmButton.addTarget(self, action: #selector(handleConfirm), for: .touchUpInside)

        view.addSubview(scrollView)
        scrollView.addSubview(contentStack)
        view.addSubview(footerBar)

        NSLayoutConstraint.activate([
            scrollView.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor),
            scrollView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            scrollView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            scrollView.bottomAnchor.constraint(equalTo: footerBar.topAnchor, constant: -12),

            contentStack.topAnchor.constraint(equalTo: scrollView.contentLayoutGuide.topAnchor, constant: 16),
            contentStack.leadingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.leadingAnchor, constant: 16),
            contentStack.trailingAnchor.constraint(equalTo: scrollView.frameLayoutGuide.trailingAnchor, constant: -16),
            contentStack.bottomAnchor.constraint(equalTo: scrollView.contentLayoutGuide.bottomAnchor, constant: -16),

            footerBar.leadingAnchor.constraint(equalTo: view.leadingAnchor, constant: 16),
            footerBar.trailingAnchor.constraint(equalTo: view.trailingAnchor, constant: -16),
            footerBar.bottomAnchor.constraint(equalTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -16),
            footerBar.heightAnchor.constraint(equalToConstant: 40),
        ])

        populateContent()
    }

    private func populateContent() {
        summaryLabel.font = .systemFont(ofSize: 14, weight: .semibold)
        summaryLabel.numberOfLines = 0
        summaryLabel.accessibilityIdentifier = "trove.editor.mount-diff.summary"
        let subrootText = proposedSubroot.isEmpty ? "(root)" : proposedSubroot.joined(separator: "/")
        var flags: [String] = []
        if diff.publishChanged { flags.append("Publish state changed → \(proposedPublish ? "Published" : "Unpublished")") }
        if diff.mountChanged { flags.append("Mount plan changed (subroot: \(subrootText))") }
        if flags.isEmpty { flags.append("Mount review required (subroot: \(subrootText))") }
        summaryLabel.text = flags.joined(separator: "\n")
        contentStack.addArrangedSubview(summaryLabel)

        digestLabel.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
        digestLabel.textColor = .secondaryLabel
        digestLabel.numberOfLines = 0
        digestLabel.text = "Current digest: \(diff.currentDigest ?? "none")\nProposed digest: \(diff.proposedDigest ?? "none")"
        contentStack.addArrangedSubview(digestLabel)

        if diff.truncated {
            truncatedBannerLabel.font = .systemFont(ofSize: 12, weight: .medium)
            truncatedBannerLabel.textColor = .systemOrange
            truncatedBannerLabel.numberOfLines = 0
            truncatedBannerLabel.text = "Preview list was truncated to bounded entries; full mount tree will update upon confirmation."
            contentStack.addArrangedSubview(truncatedBannerLabel)
        }

        if !diff.conflicts.isEmpty {
            contentStack.addArrangedSubview(makeSectionBox(
                title: "Conflicts (\(diff.conflicts.count))",
                tint: .systemRed,
                lines: diff.conflicts,
                accessibilityId: "trove.editor.mount-diff.conflicts"
            ))
        }
        if !diff.addedPaths.isEmpty {
            contentStack.addArrangedSubview(makeSectionBox(
                title: "Added Paths (\(diff.addedPaths.count))",
                tint: .systemGreen,
                lines: diff.addedPaths.map { "+ \($0)" },
                accessibilityId: "trove.editor.mount-diff.added"
            ))
        }
        if !diff.removedPaths.isEmpty {
            contentStack.addArrangedSubview(makeSectionBox(
                title: "Removed Paths (\(diff.removedPaths.count))",
                tint: .systemRed,
                lines: diff.removedPaths.map { "- \($0)" },
                accessibilityId: "trove.editor.mount-diff.removed"
            ))
        }
        if !diff.renamedPaths.isEmpty {
            contentStack.addArrangedSubview(makeSectionBox(
                title: "Renamed Paths (\(diff.renamedPaths.count))",
                tint: .systemBlue,
                lines: diff.renamedPaths.map { "\($0.fromPath) → \($0.toPath)" },
                accessibilityId: "trove.editor.mount-diff.renamed"
            ))
        }
        if diff.addedPaths.isEmpty && diff.removedPaths.isEmpty && diff.renamedPaths.isEmpty && diff.conflicts.isEmpty {
            let emptyLabel = UILabel()
            emptyLabel.font = .systemFont(ofSize: 13)
            emptyLabel.textColor = .secondaryLabel
            emptyLabel.numberOfLines = 0
            emptyLabel.text = "No individual path diffs reported; confirming updates the mount publication state."
            contentStack.addArrangedSubview(emptyLabel)
        }
    }

    private func makeSectionBox(title: String, tint: UIColor, lines: [String], accessibilityId: String) -> UIView {
        let box = UIView()
        box.backgroundColor = tint.withAlphaComponent(0.08)
        box.layer.cornerRadius = 8
        box.layer.borderColor = tint.withAlphaComponent(0.3).cgColor
        box.layer.borderWidth = 1
        box.accessibilityIdentifier = accessibilityId

        let stack = UIStackView()
        stack.axis = .vertical
        stack.spacing = 4
        stack.translatesAutoresizingMaskIntoConstraints = false
        box.addSubview(stack)

        let titleLabel = UILabel()
        titleLabel.font = .systemFont(ofSize: 12, weight: .semibold)
        titleLabel.textColor = tint
        titleLabel.text = title
        stack.addArrangedSubview(titleLabel)

        for line in lines {
            let label = UILabel()
            label.font = .monospacedSystemFont(ofSize: 11, weight: .regular)
            label.textColor = .label
            label.numberOfLines = 0
            label.text = line
            stack.addArrangedSubview(label)
        }

        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: box.topAnchor, constant: 10),
            stack.leadingAnchor.constraint(equalTo: box.leadingAnchor, constant: 10),
            stack.trailingAnchor.constraint(equalTo: box.trailingAnchor, constant: -10),
            stack.bottomAnchor.constraint(equalTo: box.bottomAnchor, constant: -10),
        ])
        return box
    }

    @objc func handleConfirm() {
        onConfirm()
    }

    @objc func handleCancel() {
        onCancel()
    }
}
