import UIKit

/// Native macOS/Catalyst `⌘K` floating modal Command Palette powered directly by Rust
/// `TroveUiCoordinatorHandle.presentationBuildCommandPaletteJson(contextJson:query:)`.
/// Supports live multi-token fuzzy filtering, keyboard arrow navigation, `Enter` execute,
/// `Esc` dismiss, keyboard shortcut badges, and strict capability/read-only gating.
@MainActor
final class CommandPaletteViewController: UIViewController {
    let host: UiHostController
    private let contextProvider: () -> CommandPaletteContext
    var onExecuteAction: ((CommandPaletteActionKind) -> Void)?
    var onDismiss: (() -> Void)?

    private(set) var currentContext: CommandPaletteContext
    private(set) var entries: [CommandPaletteEntry] = []
    private(set) var selectedIndex: Int = 0
    private(set) var currentQuery: String = ""

    private let backdropView = UIView()
    private let cardContainer = UIView()
    private let cardSurface = UIView()
    private let blurView = UIVisualEffectView(effect: UIBlurEffect(style: .systemThickMaterial))
    private let searchContainer = UIView()
    private let searchIconView = UIImageView()
    let searchField = UITextField()
    private let escHintBadge = UILabel()
    private let searchDivider = UIView()
    let tableView = UITableView(frame: .zero, style: .plain)
    private let emptyLabel = UILabel()
    private let footerDivider = UIView()
    private let footerHintLabel = UILabel()

    init(
        host: UiHostController,
        contextProvider: @escaping () -> CommandPaletteContext
    ) {
        self.host = host
        self.contextProvider = contextProvider
        self.currentContext = contextProvider()
        super.init(nibName: nil, bundle: nil)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    override func viewDidLoad() {
        super.viewDidLoad()
        view.backgroundColor = .clear
        view.accessibilityIdentifier = "trove.command-palette"

        buildHierarchy()
        reloadEntries(query: "")
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        searchField.becomeFirstResponder()
    }

    override func traitCollectionDidChange(_ previousTraitCollection: UITraitCollection?) {
        super.traitCollectionDidChange(previousTraitCollection)
        cardSurface.layer.borderColor = UIColor.separator.withAlphaComponent(0.75).cgColor
    }

    // MARK: - Public Programmatic & Interactive API

    func refreshContextAndReload() {
        currentContext = contextProvider()
        reloadEntries(query: currentQuery)
    }

    func updateQuery(_ query: String) {
        if searchField.text != query {
            searchField.text = query
        }
        reloadEntries(query: query)
    }

    func moveSelection(delta: Int) {
        guard !entries.isEmpty else { return }
        let count = entries.count
        var next = (selectedIndex + delta) % count
        if next < 0 { next += count }
        selectedIndex = next
        tableView.reloadData()
        let path = IndexPath(row: selectedIndex, section: 0)
        if tableView.numberOfRows(inSection: 0) > selectedIndex {
            tableView.scrollToRow(at: path, at: .none, animated: false)
        }
    }

    @discardableResult
    func executeSelectedEntry() -> Bool {
        executeEntry(at: selectedIndex)
    }

    @discardableResult
    func executeEntry(at index: Int) -> Bool {
        guard entries.indices.contains(index) else { return false }
        let entry = entries[index]
        guard entry.enabled else { return false }
        let action = entry.actionKind
        dismissPalette()
        onExecuteAction?(action)
        return true
    }

    func dismissPalette() {
        searchField.resignFirstResponder()
        onDismiss?()
    }

    // MARK: - Keyboard Navigation Inside Palette

    override var keyCommands: [UIKeyCommand]? {
        [
            makeCommand(input: UIKeyCommand.inputEscape, modifiers: [], action: #selector(handleEscapeKey), title: "Close Command Palette"),
            makeCommand(input: UIKeyCommand.inputDownArrow, modifiers: [], action: #selector(handleDownArrowKey), title: "Next Command"),
            makeCommand(input: UIKeyCommand.inputUpArrow, modifiers: [], action: #selector(handleUpArrowKey), title: "Previous Command"),
            makeCommand(input: "\r", modifiers: [], action: #selector(handleEnterKey), title: "Run Command"),
            makeCommand(input: "k", modifiers: .command, action: #selector(handleEscapeKey), title: "Close Command Palette"),
        ]
    }

    private func makeCommand(
        input: String,
        modifiers: UIKeyModifierFlags,
        action: Selector,
        title: String
    ) -> UIKeyCommand {
        let cmd = UIKeyCommand(title: title, action: action, input: input, modifierFlags: modifiers)
        cmd.wantsPriorityOverSystemBehavior = true
        return cmd
    }

    @objc private func handleEscapeKey() {
        dismissPalette()
    }

    @objc private func handleDownArrowKey() {
        moveSelection(delta: 1)
    }

    @objc private func handleUpArrowKey() {
        moveSelection(delta: -1)
    }

    @objc private func handleEnterKey() {
        _ = executeSelectedEntry()
    }

    // MARK: - Data Loading via Rust `presentationBuildCommandPaletteJson`

    private func reloadEntries(query: String) {
        currentQuery = query
        currentContext = contextProvider()
        entries = host.buildCommandPalette(context: currentContext, query: query)
        if let firstEnabled = entries.firstIndex(where: \.enabled) {
            selectedIndex = firstEnabled
        } else {
            selectedIndex = 0
        }
        emptyLabel.isHidden = !entries.isEmpty
        tableView.reloadData()
    }

    // MARK: - UI Construction

    private func buildHierarchy() {
        backdropView.translatesAutoresizingMaskIntoConstraints = false
        backdropView.backgroundColor = UIColor.black.withAlphaComponent(0.28)
        backdropView.accessibilityIdentifier = "trove.command-palette.backdrop"
        let backdropTap = UITapGestureRecognizer(target: self, action: #selector(handleBackdropTapped))
        backdropView.addGestureRecognizer(backdropTap)
        view.addSubview(backdropView)

        cardContainer.translatesAutoresizingMaskIntoConstraints = false
        cardContainer.backgroundColor = .clear
        cardContainer.layer.shadowColor = UIColor.black.cgColor
        cardContainer.layer.shadowOpacity = 0.28
        cardContainer.layer.shadowRadius = 24
        cardContainer.layer.shadowOffset = CGSize(width: 0, height: 10)
        view.addSubview(cardContainer)

        cardSurface.translatesAutoresizingMaskIntoConstraints = false
        cardSurface.layer.cornerRadius = 14
        cardSurface.layer.cornerCurve = .continuous
        cardSurface.clipsToBounds = true
        cardSurface.layer.borderWidth = 0.75
        cardSurface.layer.borderColor = UIColor.separator.withAlphaComponent(0.75).cgColor
        cardSurface.backgroundColor = .secondarySystemGroupedBackground
        cardSurface.accessibilityIdentifier = "trove.command-palette.card"
        cardContainer.addSubview(cardSurface)

        blurView.translatesAutoresizingMaskIntoConstraints = false
        cardSurface.addSubview(blurView)

        searchContainer.translatesAutoresizingMaskIntoConstraints = false
        cardSurface.addSubview(searchContainer)

        let iconCfg = UIImage.SymbolConfiguration(pointSize: 15, weight: .medium)
        searchIconView.image = UIImage(systemName: "magnifyingglass", withConfiguration: iconCfg)
        searchIconView.tintColor = .secondaryLabel
        searchIconView.contentMode = .scaleAspectFit
        searchIconView.translatesAutoresizingMaskIntoConstraints = false
        searchContainer.addSubview(searchIconView)

        searchField.translatesAutoresizingMaskIntoConstraints = false
        searchField.placeholder = "Type a command or search views…"
        searchField.font = .systemFont(ofSize: 15, weight: .regular)
        searchField.textColor = .label
        searchField.borderStyle = .none
        searchField.autocorrectionType = .no
        searchField.autocapitalizationType = .none
        searchField.returnKeyType = .go
        searchField.clearButtonMode = .whileEditing
        searchField.delegate = self
        searchField.accessibilityIdentifier = "trove.command-palette.input"
        searchField.addTarget(self, action: #selector(handleSearchChanged), for: .editingChanged)
        searchContainer.addSubview(searchField)

        escHintBadge.translatesAutoresizingMaskIntoConstraints = false
        escHintBadge.text = "ESC"
        escHintBadge.font = .monospacedSystemFont(ofSize: 10, weight: .semibold)
        escHintBadge.textColor = .secondaryLabel
        escHintBadge.backgroundColor = .tertiarySystemFill
        escHintBadge.textAlignment = .center
        escHintBadge.layer.cornerRadius = 5
        escHintBadge.clipsToBounds = true
        searchContainer.addSubview(escHintBadge)

        searchDivider.translatesAutoresizingMaskIntoConstraints = false
        searchDivider.backgroundColor = .separator
        cardSurface.addSubview(searchDivider)

        tableView.translatesAutoresizingMaskIntoConstraints = false
        tableView.backgroundColor = .clear
        tableView.separatorStyle = .none
        tableView.rowHeight = 46
        tableView.dataSource = self
        tableView.delegate = self
        tableView.register(CommandPaletteCell.self, forCellReuseIdentifier: CommandPaletteCell.reuseId)
        tableView.accessibilityIdentifier = "trove.command-palette.list"
        cardSurface.addSubview(tableView)

        emptyLabel.translatesAutoresizingMaskIntoConstraints = false
        emptyLabel.text = "No matching commands"
        emptyLabel.font = .systemFont(ofSize: 13, weight: .medium)
        emptyLabel.textColor = .secondaryLabel
        emptyLabel.textAlignment = .center
        emptyLabel.isHidden = true
        emptyLabel.accessibilityIdentifier = "trove.command-palette.empty"
        cardSurface.addSubview(emptyLabel)

        footerDivider.translatesAutoresizingMaskIntoConstraints = false
        footerDivider.backgroundColor = .separator.withAlphaComponent(0.6)
        cardSurface.addSubview(footerDivider)

        footerHintLabel.translatesAutoresizingMaskIntoConstraints = false
        footerHintLabel.text = "↑↓ Navigate   ↩ Run   Esc Close"
        footerHintLabel.font = .systemFont(ofSize: 11, weight: .medium)
        footerHintLabel.textColor = .tertiaryLabel
        cardSurface.addSubview(footerHintLabel)

        let hairline = 1.0 / max(1.0, UIScreen.main.scale)
        let preferredWidth = cardContainer.widthAnchor.constraint(equalToConstant: 540)
        preferredWidth.priority = .defaultHigh
        let preferredHeight = cardContainer.heightAnchor.constraint(equalToConstant: 420)
        preferredHeight.priority = .defaultHigh

        NSLayoutConstraint.activate([
            backdropView.topAnchor.constraint(equalTo: view.topAnchor),
            backdropView.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            backdropView.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            backdropView.bottomAnchor.constraint(equalTo: view.bottomAnchor),

            cardContainer.centerXAnchor.constraint(equalTo: view.centerXAnchor),
            cardContainer.topAnchor.constraint(equalTo: view.safeAreaLayoutGuide.topAnchor, constant: 64),
            cardContainer.leadingAnchor.constraint(greaterThanOrEqualTo: view.leadingAnchor, constant: 24),
            cardContainer.trailingAnchor.constraint(lessThanOrEqualTo: view.trailingAnchor, constant: -24),
            cardContainer.bottomAnchor.constraint(lessThanOrEqualTo: view.safeAreaLayoutGuide.bottomAnchor, constant: -32),
            preferredWidth,
            preferredHeight,

            cardSurface.topAnchor.constraint(equalTo: cardContainer.topAnchor),
            cardSurface.leadingAnchor.constraint(equalTo: cardContainer.leadingAnchor),
            cardSurface.trailingAnchor.constraint(equalTo: cardContainer.trailingAnchor),
            cardSurface.bottomAnchor.constraint(equalTo: cardContainer.bottomAnchor),

            blurView.topAnchor.constraint(equalTo: cardSurface.topAnchor),
            blurView.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor),
            blurView.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor),
            blurView.bottomAnchor.constraint(equalTo: cardSurface.bottomAnchor),

            searchContainer.topAnchor.constraint(equalTo: cardSurface.topAnchor),
            searchContainer.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor),
            searchContainer.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor),
            searchContainer.heightAnchor.constraint(equalToConstant: 48),

            searchIconView.leadingAnchor.constraint(equalTo: searchContainer.leadingAnchor, constant: 14),
            searchIconView.centerYAnchor.constraint(equalTo: searchContainer.centerYAnchor),
            searchIconView.widthAnchor.constraint(equalToConstant: 18),
            searchIconView.heightAnchor.constraint(equalToConstant: 18),

            searchField.leadingAnchor.constraint(equalTo: searchIconView.trailingAnchor, constant: 10),
            searchField.trailingAnchor.constraint(equalTo: escHintBadge.leadingAnchor, constant: -8),
            searchField.centerYAnchor.constraint(equalTo: searchContainer.centerYAnchor),
            searchField.heightAnchor.constraint(equalToConstant: 32),

            escHintBadge.trailingAnchor.constraint(equalTo: searchContainer.trailingAnchor, constant: -14),
            escHintBadge.centerYAnchor.constraint(equalTo: searchContainer.centerYAnchor),
            escHintBadge.widthAnchor.constraint(equalToConstant: 34),
            escHintBadge.heightAnchor.constraint(equalToConstant: 20),

            searchDivider.topAnchor.constraint(equalTo: searchContainer.bottomAnchor),
            searchDivider.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor),
            searchDivider.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor),
            searchDivider.heightAnchor.constraint(equalToConstant: hairline),

            tableView.topAnchor.constraint(equalTo: searchDivider.bottomAnchor, constant: 4),
            tableView.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor),
            tableView.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor),
            tableView.bottomAnchor.constraint(equalTo: footerDivider.topAnchor, constant: -4),

            emptyLabel.centerXAnchor.constraint(equalTo: tableView.centerXAnchor),
            emptyLabel.centerYAnchor.constraint(equalTo: tableView.centerYAnchor),

            footerDivider.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor),
            footerDivider.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor),
            footerDivider.bottomAnchor.constraint(equalTo: footerHintLabel.topAnchor, constant: -6),
            footerDivider.heightAnchor.constraint(equalToConstant: hairline),

            footerHintLabel.leadingAnchor.constraint(equalTo: cardSurface.leadingAnchor, constant: 14),
            footerHintLabel.trailingAnchor.constraint(equalTo: cardSurface.trailingAnchor, constant: -14),
            footerHintLabel.bottomAnchor.constraint(equalTo: cardSurface.bottomAnchor, constant: -7),
        ])
    }

    @objc private func handleBackdropTapped() {
        dismissPalette()
    }

    @objc private func handleSearchChanged() {
        guard searchField.markedTextRange == nil else { return }
        reloadEntries(query: searchField.text ?? "")
    }
}

extension CommandPaletteViewController: UITextFieldDelegate {
    func textFieldShouldReturn(_ textField: UITextField) -> Bool {
        guard textField.markedTextRange == nil else { return false }
        _ = executeSelectedEntry()
        return true
    }
}

extension CommandPaletteViewController: UITableViewDataSource, UITableViewDelegate {
    func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        entries.count
    }

    func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        let cell = tableView.dequeueReusableCell(
            withIdentifier: CommandPaletteCell.reuseId,
            for: indexPath
        ) as! CommandPaletteCell
        let entry = entries[indexPath.row]
        cell.configure(entry: entry, highlighted: indexPath.row == selectedIndex)
        return cell
    }

    func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: false)
        selectedIndex = indexPath.row
        _ = executeEntry(at: indexPath.row)
    }
}

private final class CommandPaletteCell: UITableViewCell {
    static let reuseId = "TroveCommandPaletteCell"

    private let highlightSurface = UIView()
    private let iconView = UIImageView()
    private let titleLabel = UILabel()
    private let subtitleLabel = UILabel()
    private let categoryBadge = UILabel()
    private let shortcutBadge = UILabel()

    override init(style: UITableViewCell.CellStyle, reuseIdentifier: String?) {
        super.init(style: style, reuseIdentifier: reuseIdentifier)
        backgroundColor = .clear
        contentView.backgroundColor = .clear
        selectionStyle = .none

        highlightSurface.translatesAutoresizingMaskIntoConstraints = false
        highlightSurface.layer.cornerRadius = 8
        highlightSurface.layer.cornerCurve = .continuous
        contentView.addSubview(highlightSurface)

        iconView.translatesAutoresizingMaskIntoConstraints = false
        iconView.contentMode = .scaleAspectFit
        highlightSurface.addSubview(iconView)

        titleLabel.font = .systemFont(ofSize: 13, weight: .medium)
        titleLabel.lineBreakMode = .byTruncatingTail

        subtitleLabel.font = .systemFont(ofSize: 11, weight: .regular)
        subtitleLabel.lineBreakMode = .byTruncatingTail

        let textStack = UIStackView(arrangedSubviews: [titleLabel, subtitleLabel])
        textStack.axis = .vertical
        textStack.spacing = 1
        textStack.translatesAutoresizingMaskIntoConstraints = false
        highlightSurface.addSubview(textStack)

        categoryBadge.translatesAutoresizingMaskIntoConstraints = false
        categoryBadge.font = .systemFont(ofSize: 10.5, weight: .medium)
        categoryBadge.textColor = .tertiaryLabel
        categoryBadge.setContentCompressionResistancePriority(.required, for: .horizontal)
        categoryBadge.setContentHuggingPriority(.required, for: .horizontal)
        highlightSurface.addSubview(categoryBadge)

        shortcutBadge.translatesAutoresizingMaskIntoConstraints = false
        shortcutBadge.font = .monospacedSystemFont(ofSize: 11, weight: .semibold)
        shortcutBadge.textColor = .secondaryLabel
        shortcutBadge.backgroundColor = .tertiarySystemFill
        shortcutBadge.textAlignment = .center
        shortcutBadge.layer.cornerRadius = 5
        shortcutBadge.clipsToBounds = true
        shortcutBadge.setContentCompressionResistancePriority(.required, for: .horizontal)
        shortcutBadge.setContentHuggingPriority(.required, for: .horizontal)
        highlightSurface.addSubview(shortcutBadge)

        NSLayoutConstraint.activate([
            highlightSurface.topAnchor.constraint(equalTo: contentView.topAnchor, constant: 2),
            highlightSurface.bottomAnchor.constraint(equalTo: contentView.bottomAnchor, constant: -2),
            highlightSurface.leadingAnchor.constraint(equalTo: contentView.leadingAnchor, constant: 8),
            highlightSurface.trailingAnchor.constraint(equalTo: contentView.trailingAnchor, constant: -8),

            iconView.leadingAnchor.constraint(equalTo: highlightSurface.leadingAnchor, constant: 10),
            iconView.centerYAnchor.constraint(equalTo: highlightSurface.centerYAnchor),
            iconView.widthAnchor.constraint(equalToConstant: 16),
            iconView.heightAnchor.constraint(equalToConstant: 16),

            textStack.leadingAnchor.constraint(equalTo: iconView.trailingAnchor, constant: 10),
            textStack.centerYAnchor.constraint(equalTo: highlightSurface.centerYAnchor),
            textStack.trailingAnchor.constraint(lessThanOrEqualTo: categoryBadge.leadingAnchor, constant: -8),

            categoryBadge.centerYAnchor.constraint(equalTo: highlightSurface.centerYAnchor),
            categoryBadge.trailingAnchor.constraint(equalTo: shortcutBadge.leadingAnchor, constant: -8),

            shortcutBadge.centerYAnchor.constraint(equalTo: highlightSurface.centerYAnchor),
            shortcutBadge.trailingAnchor.constraint(equalTo: highlightSurface.trailingAnchor, constant: -10),
            shortcutBadge.heightAnchor.constraint(equalToConstant: 20),
            shortcutBadge.widthAnchor.constraint(greaterThanOrEqualToConstant: 24),
        ])
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) {
        fatalError("init(coder:) has not been implemented")
    }

    func configure(entry: CommandPaletteEntry, highlighted: Bool) {
        accessibilityIdentifier = "trove.command-palette.row.\(entry.id)"
        isUserInteractionEnabled = entry.enabled

        let symbolCfg = UIImage.SymbolConfiguration(pointSize: 13, weight: .medium)
        iconView.image = UIImage(systemName: Self.symbol(for: entry.category), withConfiguration: symbolCfg)

        titleLabel.text = entry.title
        if !entry.enabled, let reason = entry.disabledReason, !reason.isEmpty {
            subtitleLabel.text = reason
            subtitleLabel.isHidden = false
        } else if let subtitle = entry.subtitle, !subtitle.isEmpty {
            subtitleLabel.text = subtitle
            subtitleLabel.isHidden = false
        } else {
            subtitleLabel.text = nil
            subtitleLabel.isHidden = true
        }

        categoryBadge.text = entry.category.displayLabel

        if let hint = entry.shortcutHint, !hint.isEmpty {
            shortcutBadge.isHidden = false
            shortcutBadge.text = " \(hint) "
        } else {
            shortcutBadge.isHidden = true
            shortcutBadge.text = nil
        }

        if highlighted && entry.enabled {
            highlightSurface.backgroundColor = UIColor.tintColor.withAlphaComponent(0.16)
            iconView.tintColor = .tintColor
            titleLabel.textColor = .label
            subtitleLabel.textColor = .secondaryLabel
        } else if highlighted {
            highlightSurface.backgroundColor = UIColor.secondarySystemFill.withAlphaComponent(0.5)
            iconView.tintColor = .tertiaryLabel
            titleLabel.textColor = .tertiaryLabel
            subtitleLabel.textColor = .tertiaryLabel
        } else {
            highlightSurface.backgroundColor = .clear
            iconView.tintColor = entry.enabled ? .secondaryLabel : .tertiaryLabel
            titleLabel.textColor = entry.enabled ? .label : .tertiaryLabel
            subtitleLabel.textColor = entry.enabled ? .secondaryLabel : .tertiaryLabel
        }
        highlightSurface.alpha = entry.enabled ? 1.0 : 0.6
    }

    private static func symbol(for category: CommandPaletteCategory) -> String {
        switch category {
        case .views: return "square.grid.2x2"
        case .tabs: return "rectangle.stack"
        case .quickFilters: return "line.3.horizontal.decrease.circle"
        case .layout: return "sidebar.right"
        case .rating: return "star.fill"
        case .media: return "play.rectangle"
        case .editing: return "slider.horizontal.3"
        case .management: return "gearshape"
        }
    }
}
