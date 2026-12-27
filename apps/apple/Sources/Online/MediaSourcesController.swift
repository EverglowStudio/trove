import UIKit
import TroveFfiApple

private enum TrialInput {
    case catalog
    case webDav
    case metadata(MetadataInput)
    case danmaku

    var label: String {
        switch self {
        case .catalog: "Catalog"
        case .webDav: "WebDAV folder"
        case .metadata(let input): "Metadata · \(input.label)"
        case .danmaku: "Danmaku"
        }
    }

    var fields: [String] {
        switch self {
        case .catalog: ["Search or leave blank to browse"]
        case .webDav: []
        case .metadata(let input): input.fields
        case .danmaku: ["Episode key"]
        }
    }

    func trial(_ values: [String]) -> MediaTrial? {
        guard values.count == fields.count else { return nil }
        switch self {
        case .catalog: return .catalog(title: values[0])
        case .webDav: return .webDav
        case .metadata(let input):
            guard let query = input.query(values) else { return nil }
            return .metadata(query: query)
        case .danmaku:
            guard !values[0].isEmpty else { return nil }
            return .danmaku(episodeKey: values[0])
        }
    }
}

@MainActor
final class MediaSourcesController: UITableViewController {
    private let browser: TroveMediaBrowser
    private var projection: MediaBrowserState
    private var updates: Task<Void, Never>?
    private var directoryWatch: Task<Void, Never>?
    private var directoryDrain: Task<Void, Never>?
    private var action: Task<Void, Never>?
    private let busy = UIActivityIndicatorView(style: .medium)

    #if os(tvOS)
    private let library: TroveLibrary

    init(library: TroveLibrary) {
        self.library = library
        browser = TroveMediaBrowser(library: library)
        projection = browser.snapshot()
        super.init(style: .plain)
        title = "Media"
    }
    #else
    init(browser: TroveMediaBrowser) {
        self.browser = browser
        projection = browser.snapshot()
        super.init(style: .plain)
        title = "Media"
    }
    #endif

    required init?(coder: NSCoder) { nil }

    deinit { directoryWatch?.cancel() }

    override func viewDidLoad() {
        super.viewDidLoad()
        tableView.accessibilityIdentifier = "trove.media.browser"
        tableView.register(UITableViewCell.self, forCellReuseIdentifier: "row")
        tableView.remembersLastFocusedIndexPath = true
        #if !os(tvOS)
        navigationItem.leftBarButtonItem = UIBarButtonItem(systemItem: .close, primaryAction: UIAction { [weak self] _ in
            self?.dismiss(animated: true)
        })
        navigationItem.rightBarButtonItem = UIBarButtonItem(customView: busy)
        #endif
        let stream = browser.states()
        updates = Task { @MainActor [weak self] in
            do {
                for try await state in stream {
                    guard let self, !Task.isCancelled else { break }
                    projection = state
                    tableView.reloadData()
                    if state.closed {
                        #if !os(tvOS)
                        navigationController?.presentingViewController?.dismiss(animated: false)
                        #endif
                        break
                    }
                }
            } catch { self?.failure(error) }
            try? await stream.close()
        }
        perform { [browser] in try await browser.restore() }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        stopDirectoryWatch()
        if isBeingDismissed || navigationController?.isBeingDismissed == true {
            updates?.cancel()
            action?.cancel()
        }
    }

    override func numberOfSections(in tableView: UITableView) -> Int { 3 }

    override func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        switch section {
        #if os(tvOS)
        case 0: 5
        #else
        case 0: 8
        #endif
        case 1: projection.plugins.count + projection.inactive.count
        default: projection.entries.count + (projection.hasNext ? 1 : 0) + (projection.hasParent ? 1 : 0)
        }
    }

    override func tableView(_ tableView: UITableView, titleForHeaderInSection section: Int) -> String? {
        switch section {
        case 0: "Library and sources"
        case 1: "Installed"
        default: projection.plugins.first { $0.key == projection.selected }?.name
        }
    }

    override func tableView(_ tableView: UITableView, cellForRowAt indexPath: IndexPath) -> UITableViewCell {
        let cell = tableView.dequeueReusableCell(withIdentifier: "row", for: indexPath)
        var config = cell.defaultContentConfiguration()
        switch indexPath.section {
        case 0:
            config.text = ["Plugin repository", "Manifest URL", "WebDAV folder", "Paired library", "Pair a new library", "Continue offline", "Subscriptions", "Downloads"][indexPath.row]
            let symbol = ["plus.circle", "plus.circle", "plus.circle", "externaldrive.connected.to.line.below", "link.badge.plus", "play.circle", "calendar", "arrow.down.circle"][indexPath.row]
            config.image = UIImage(systemName: symbol)
        case 1:
            let plugin = (projection.plugins + projection.inactive)[indexPath.row]
            config.text = plugin.name
            config.secondaryText = plugin.capabilities.isEmpty ? "Sign in or reinstall the approved package"
                : "\(plugin.version)   \(plugin.capabilities.joined(separator: ", "))"
            config.image = UIImage(systemName: "puzzlepiece.extension")
        default:
            let number = indexPath.row - (projection.hasParent ? 1 : 0)
            if number < 0 {
                config.text = "Back to list"
                config.image = UIImage(systemName: "arrow.uturn.backward")
            } else if number < projection.entries.count {
                let row = projection.entries[number]
                config.text = row.title
                config.image = UIImage(systemName: row.folder ? "folder" : "play.rectangle")
            } else {
                config.text = "Next page"
                config.image = UIImage(systemName: "arrow.right")
            }
        }
        cell.contentConfiguration = config
        return cell
    }

    override func tableView(_ tableView: UITableView, didSelectRowAt indexPath: IndexPath) {
        tableView.deselectRow(at: indexPath, animated: true)
        guard action == nil else { return }
        switch indexPath.section {
        case 0:
            if indexPath.row == 3 {
                pairedLibrary()
                return
            }
            if indexPath.row == 4 {
                previewInvitation()
                return
            }
            #if !os(tvOS)
            if indexPath.row == 5 {
                perform { [browser] in try await browser.continueOffline() }
                return
            }
            if indexPath.row == 6 {
                let feeds = MediaSubscriptionsController(service: browser.subscriptions())
                navigationController?.pushViewController(feeds, animated: true)
                return
            }
            if indexPath.row == 7 {
                perform { [browser] in try await browser.downloads() }
                return
            }
            #endif
            address(kind: indexPath.row)
        case 1: actions(for: (projection.plugins + projection.inactive)[indexPath.row])
        default:
            let page = projection
            let row = indexPath.row - (page.hasParent ? 1 : 0)
            perform { [self] in
                if row < 0 {
                    try browser.parent(revision: page.revision)
                } else if row == page.entries.count {
                    try await browser.nextPage(revision: page.revision)
                } else if page.entries[row].folder {
                    try await browser.folder(revision: page.revision, index: UInt32(row))
                } else {
                    let playback: TroveOnlinePlayback
                    do {
                        playback = try await browser.play(revision: page.revision, index: UInt32(row),
                                                          device: UIDevice.current.identifierForVendor?.uuidString ?? "local")
                    } catch {
                        showResult("Playback unavailable", "Check the source, its permissions and the selected media version.")
                        return
                    }
                    guard !Task.isCancelled, viewIfLoaded?.window != nil else {
                        _ = try? await playback.media().close()
                        return
                    }
                    let player = OnlinePlayerController(playback: playback, browser: browser)
                    player.modalPresentationStyle = .fullScreen
                    present(player, animated: true)
                }
            }
        }
    }

    private func previewInvitation() {
        let panel = UIAlertController(title: "Pair a new library",
            message: "Paste the public invitation from your NAS. Keep the Library token separate.",
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Invitation JSON"
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
            $0.smartQuotesType = .no
            $0.smartDashesType = .no
            $0.accessibilityIdentifier = "trove.media.invitation"
        }
        panel.addAction(UIAlertAction(title: "Review", style: .default) { [weak self, weak panel] _ in
            guard let self, let field = panel?.textFields?.first, let input = field.text else { return }
            field.text = nil
            do { confirmPairing(try browser.previewPairing(invitation: input)) }
            catch { showResult("Invalid invitation", "Check the workspace, HTTPS address and certificate.") }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func confirmPairing(_ pairing: TroveMediaPairing) {
        let prefix = "Check the SHA-256 fingerprint on your NAS before entering the Library token."
        let scope = "Saves access on this device and syncs workspace items both ways. No NAS management access."
        let panel = UIAlertController(title: "Trust \(pairing.pairingId())?",
            message: "\(pairing.origin())\nWorkspace \(pairing.workspace())\n\(prefix)\n\(pairing.fingerprint())\n\(scope)",
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Library token"
            $0.isSecureTextEntry = true
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
            $0.accessibilityIdentifier = "trove.media.libraryToken"
        }
        panel.addAction(UIAlertAction(title: "Verify and pair", style: .default) { [weak self, weak panel] _ in
            guard let self, let field = panel?.textFields?.first, let token = field.text else { return }
            field.text = nil
            perform { [weak self] in
                do {
                    try await pairing.confirm(libraryToken: token)
                    self?.showResult("Library paired", "Use \(pairing.pairingId()) in Paired library to browse episodes.")
                } catch LibraryError.VersionChanged {
                    self?.showResult("Pairing ID in use", "Choose another ID. The existing pairing has been kept.")
                } catch {
                    self?.showResult("Could not confirm pairing", "Check the Library permission, certificate and network. Check existing IDs before retrying.")
                }
            }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func showResult(_ title: String, _ message: String) {
        guard !Task.isCancelled, viewIfLoaded?.window != nil else { return }
        let alert = UIAlertController(title: title, message: message, preferredStyle: .alert)
        alert.addAction(UIAlertAction(title: "OK", style: .default))
        present(alert, animated: true)
    }

    private func pairedLibrary() {
        let panel = UIAlertController(title: "Paired library",
            message: "Enter an existing pairing ID for this workspace. Playback progress is saved on the paired library.",
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Pairing ID"
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
        }
        for (label, all) in [("Continue watching", false), ("Browse episodes", true)] {
            panel.addAction(UIAlertAction(title: label, style: .default) { [weak self, weak panel] _ in
                guard let self, let field = panel?.textFields?.first, let key = field.text, !key.isEmpty else { return }
                perform { [browser] in try await browser.pairedFiles(pairingId: key, all: all) }
            })
        }
        panel.addAction(UIAlertAction(title: "Download to NAS…", style: .default) { [weak self, weak panel] _ in
            guard let self, let key = panel?.textFields?.first?.text, !key.isEmpty else { return }
            #if os(tvOS)
            let imports = MediaNasImportsController(library: library, pairingId: key)
            #else
            let imports = MediaNasImportsController(browser: browser, pairingId: key)
            #endif
            navigationController?.pushViewController(imports, animated: true)
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    @discardableResult
    func stopDirectoryWatch() -> Task<Void, Never>? {
        if let directoryDrain { return directoryDrain }
        guard let running = directoryWatch else { return nil }
        running.cancel()
        directoryWatch = nil
        let drain = Task { @MainActor [weak self, browser] in
            do { try await browser.stopDirectoryUpdates() } catch { self?.failure(error) }
            await running.value
            self?.directoryDrain = nil
        }
        directoryDrain = drain
        return drain
    }

    private func watchDirectory() {
        guard directoryWatch == nil, directoryDrain == nil,
              UIApplication.shared.applicationState == .active else { return }
        #if !os(tvOS)
        guard viewIfLoaded?.window?.windowScene?.activationState == .foregroundActive else { return }
        #endif
        let revisions = browser.directoryUpdates(revision: projection.revision)
        directoryWatch = Task { @MainActor [weak self] in
            defer {
                if !Task.isCancelled { self?.directoryWatch = nil }
            }
            do {
                // The existing browser state stream carries the full listing.
                for try await _ in revisions {
                    if Task.isCancelled || self == nil { break }
                }
            } catch { self?.failure(error) }
        }
    }

    private func perform(_ work: @escaping @MainActor () async throws -> Void) {
        guard action == nil else { return }
        let drain = stopDirectoryWatch()
        busy.startAnimating()
        action = Task { @MainActor [weak self] in
            defer {
                self?.busy.stopAnimating()
                self?.action = nil
            }
            await drain?.value
            guard !Task.isCancelled else { return }
            do { try await work() } catch { self?.failure(error) }
        }
    }

    private func failure(_ error: Error) {
        guard viewIfLoaded?.window != nil, !Task.isCancelled else { return }
        let message = "Check the source, its permissions and the selected media version."
        let panel = UIAlertController(title: "Media unavailable", message: message, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "OK", style: .cancel))
        present(panel, animated: true)
    }

    private func address(kind: Int) {
        let panel = UIAlertController(title: "Source address", message: "Use a URL without credentials.", preferredStyle: .alert)
        panel.addTextField { field in
            field.placeholder = "https://"
            field.autocapitalizationType = .none
            field.autocorrectionType = .no
        }
        for local in [false, true] {
            panel.addAction(UIAlertAction(title: local ? "Allow local network" : "HTTPS only", style: .default) {
                [weak self, weak panel] _ in
                guard let self, let address = panel?.textFields?.first?.text, !address.isEmpty else { return }
                perform { [self] in
                    if kind == 0 {
                        let repo = try await TroveMediaIndex.fetch(url: address, allowLocal: local)
                        choose(repo, local: local)
                    } else if kind == 1 {
                        let preview = try await TroveMediaPreview.fetch(url: address, allowLocal: local)
                        approve(preview, local: local)
                    } else {
                        let settings = ["id": "personal.dav", "type": "webdav", "base": address, "version": "1"]
                        let bytes = try JSONEncoder().encode(settings)
                        let preview = try TroveMediaPreview.local(manifest: String(decoding: bytes, as: UTF8.self), script: nil)
                        approve(preview, local: local)
                    }
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func choose(_ repo: TroveMediaIndex, local: Bool) {
        let panel = UIAlertController(title: "Repository", message: nil, preferredStyle: .alert)
        for (index, name) in repo.plugins().enumerated() {
            panel.addAction(UIAlertAction(title: name, style: .default) { [weak self] _ in
                self?.perform { [weak self] in
                    let preview = try await repo.inspect(index: UInt32(index))
                    self?.approve(preview, local: local)
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func signIn(_ confirm: @escaping (MediaPluginAccess) -> Void) {
        let panel = UIAlertController(title: "Sign in for this session",
                                      message: "Credentials go to the approved origin. They are never saved with the plugin.",
                                      preferredStyle: .alert)
        panel.addTextField { field in
            field.placeholder = "Username for Basic authentication"
            field.autocapitalizationType = .none
            field.autocorrectionType = .no
        }
        panel.addTextField { field in
            field.placeholder = "Password, key or token"
            field.isSecureTextEntry = true
        }
        for name in ["Basic", "API key", "Bearer"] {
            panel.addAction(UIAlertAction(title: name, style: .default) { [weak panel] _ in
                guard let fields = panel?.textFields, let secret = fields[1].text, !secret.isEmpty else { return }
                fields[1].text = nil
                switch name {
                case "Basic": confirm(.basic(username: fields[0].text ?? "", password: secret))
                case "API key": confirm(.apiKey(key: secret))
                default: confirm(.bearer(token: secret))
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func approve(_ preview: TroveMediaPreview, local: Bool) {
        let info = preview.info()
        var choices = [TrialInput]()
        if info.capabilities.contains("catalog") { choices.append(.catalog) }
        if info.capabilities.contains("webdav") { choices.append(.webDav) }
        if info.capabilities.contains("lookupDanmaku") { choices.append(.danmaku) }
        choices += MetadataInput.available(for: info).map(TrialInput.metadata)
        guard let first = choices.first else {
            showResult(info.name, "This package has no supported read-only test.")
            return
        }
        guard choices.count > 1 else {
            approve(preview, local: local, input: first)
            return
        }
        let panel = UIAlertController(title: info.name, message: "Choose one test before installation.", preferredStyle: .alert)
        for choice in choices {
            panel.addAction(UIAlertAction(title: choice.label, style: .default) { [weak self] _ in
                self?.approve(preview, local: local, input: choice)
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func approve(_ preview: TroveMediaPreview, local: Bool, input: TrialInput) {
        let info = preview.info()
        let details = ["Test only · \(input.label)", info.id, info.capabilities.joined(separator: ", "), info.base,
                       info.domains.joined(separator: ", "), local ? "Local network allowed" : "Public HTTPS only",
                       "Digest \(info.digest.prefix(16))"].compactMap { $0 }.filter { !$0.isEmpty }
        let panel = UIAlertController(title: "\(info.name) \(info.version)", message: details.joined(separator: "\n"), preferredStyle: .alert)
        panel.addTextField { field in
            field.placeholder = "Base URL"
            field.text = info.base
            field.isEnabled = info.base == nil
            field.autocapitalizationType = .none
        }
        panel.addLookupFields(["Account label (no secrets)"])
        let hasScraper = info.capabilities.contains("lookupMetadata")
        if hasScraper { panel.addLookupFields(["Server scraper ID (optional)"]) }
        panel.addLookupFields(input.fields)
        for (name, post, login) in [
            ("Install and test", false, false), ("Sign in and test", false, true),
            ("Allow POST and test", true, false), ("Sign in and allow POST", true, true),
        ] {
            panel.addAction(UIAlertAction(title: name, style: .default) { [weak self, weak panel] _ in
                let inputStart = hasScraper ? 3 : 2
                guard let self, let values = panel?.lookupValues, values.count >= inputStart else { return }
                let base = values[0]
                let label = values[1]
                let scraper = hasScraper ? values[2] : ""
                guard let trial = input.trial(Array(values.dropFirst(inputStart))) else {
                    showResult(input.label, "Enter all required test fields.")
                    return
                }
                guard !login || !label.isEmpty else {
                    let alert = UIAlertController(title: "Name this account",
                        message: "Use a different label for each account, for example home or work.", preferredStyle: .alert)
                    alert.addAction(UIAlertAction(title: "OK", style: .cancel))
                    self.present(alert, animated: true)
                    return
                }
                let install: (MediaPluginAccess?) -> Void = { [weak self] access in
                    guard let self else { return }
                    let grant = MediaPluginGrant(digest: info.digest, instance: label.isEmpty ? "public" : label, base: base,
                                                 allowLocal: local, allowPost: post,
                                                 scraperId: scraper.isEmpty ? nil : scraper, access: access)
                    perform { [self] in
                        do {
                            let key = try await browser.install(preview: preview, grant: grant, trial: trial)
                            installed(key, trial: trial, label: input.label)
                        } catch {
                            showResult("Could not install · \(input.label)",
                                       "Check the test input, source and permissions.")
                        }
                    }
                }
                if login { signIn { install($0) } } else { install(nil) }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func installed(_ key: String, trial: MediaTrial, label: String) {
        guard !Task.isCancelled, viewIfLoaded?.window != nil else { return }
        let panel = UIAlertController(title: "Installed", message: "Tested only · \(label)", preferredStyle: .alert)
        let title: String?
        switch trial {
        case .catalog(let query): title = query
        case .webDav: title = ""
        case .metadata, .danmaku: title = nil
        @unknown default: title = nil
        }
        if let title {
            panel.addAction(UIAlertAction(title: "Browse", style: .default) { [weak self] _ in
                guard let self else { return }
                perform { [browser] in try await browser.browse(id: key, title: title) }
            })
        }
        panel.addAction(UIAlertAction(title: "Done", style: .cancel))
        present(panel, animated: true)
    }

    private func actions(for plugin: MediaPluginInfo) {
        let panel = UIAlertController(title: plugin.name, message: plugin.base, preferredStyle: .alert)
        if plugin.capabilities.contains("catalog") || plugin.capabilities.contains("webdav") {
            if plugin.capabilities.contains("catalog") {
                panel.addLookupFields(["Search or leave blank to browse"])
            }
            panel.addAction(UIAlertAction(title: "Browse", style: .default) { [weak self, weak panel] _ in
                guard let self else { return }
                let query = panel?.textFields?.first?.text ?? ""
                perform { [self] in try await browser.browse(id: plugin.key, title: query) }
            })
        }
        if projection.canWatchDirectory, projection.selected == plugin.key, directoryDrain == nil {
            if directoryWatch != nil {
                panel.addAction(UIAlertAction(title: "Stop folder checks", style: .default) { [weak self] _ in
                    self?.stopDirectoryWatch()
                })
            } else {
                let revision = projection.revision
                panel.addAction(UIAlertAction(title: "Recheck this folder every 3 hours while open", style: .default) { [weak self] _ in
                    guard let self, projection.revision == revision, projection.selected == plugin.key else { return }
                    watchDirectory()
                })
            }
        }
        if plugin.capabilities.isEmpty {
            panel.addAction(UIAlertAction(title: "Sign in", style: .default) { [weak self] _ in
                self?.signIn { [weak self] access in
                    guard let self else { return }
                    perform { [self] in try await browser.unlock(key: plugin.key, access: access) }
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Disable", style: .destructive) { [weak self] _ in
            guard let self else { return }
            perform { [self] in try await browser.disable(id: plugin.key) }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }
}
