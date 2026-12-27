import UIKit
import TroveFfiApple

@MainActor
final class MediaNasImportsController: UITableViewController {
    #if os(tvOS)
    private let library: TroveLibrary
    private var managementApp: TroveUiApp?
    #else
    private let browser: TroveMediaBrowser
    #endif
    private let pairingId: String
    private var service: TroveNasImports?
    private var page: NasImportPage?
    private var updates: Task<Void, Never>?
    private var action: Task<Void, Never>?
    private weak var prompt: UIAlertController?
    private var needsRefresh = false
    private var message = "Management authorization required."
    private var firstAppearance = true

    #if os(tvOS)
    init(library: TroveLibrary, pairingId: String) {
        self.library = library
        self.pairingId = pairingId
        super.init(style: .plain)
        title = "Download to NAS"
    }
    #else
    init(browser: TroveMediaBrowser, pairingId: String) {
        self.browser = browser
        self.pairingId = pairingId
        super.init(style: .plain)
        title = "Download to NAS"
    }
    #endif

    required init?(coder: NSCoder) { nil }

    override func viewDidLoad() {
        super.viewDidLoad()
        tableView.accessibilityIdentifier = "trove.media.nasImports"
        tableView.register(UITableViewCell.self, forCellReuseIdentifier: "row")
        tableView.remembersLastFocusedIndexPath = true
        for name in [UIScene.didEnterBackgroundNotification, UIApplication.didEnterBackgroundNotification] {
            NotificationCenter.default.addObserver(self, selector: #selector(background(_:)), name: name, object: nil)
        }
    }

    override func viewDidAppear(_ animated: Bool) {
        super.viewDidAppear(animated)
        if firstAppearance {
            firstAppearance = false
            authorize()
        }
    }

    override func viewWillDisappear(_ animated: Bool) {
        super.viewWillDisappear(animated)
        if isMovingFromParent || isBeingDismissed || navigationController?.isBeingDismissed == true {
            close()
        }
    }

    @objc private func background(_ notification: Notification) {
        if let scene = notification.object as? UIScene, scene !== view.window?.windowScene { return }
        close()
    }

    private func close() {
        prompt?.textFields?.first?.text = nil
        prompt?.dismiss(animated: false)
        prompt = nil
        action?.cancel()
        action = nil
        updates?.cancel()
        updates = nil
        if let service {
            self.service = nil
            drain(service)
        }
        #if os(tvOS)
        if let app = managementApp {
            managementApp = nil
            // Rust seals new calls and drains the panel browser, including any pending open.
            Task { @MainActor [weak self] in
                if (try? await app.close().clean) != true { self?.unconfirmedClose() }
            }
        }
        #endif
        page = nil
        needsRefresh = false
        message = "Session closed. Authorize again to check NAS status before requesting a download."
        tableView.reloadData()
    }

    // The opener can be cancelled as Rust returns the service. Close it in its own task.
    private func drain(_ service: TroveNasImports) {
        Task { @MainActor [weak self] in
            do { try await service.close() }
            catch { self?.unconfirmedClose() }
        }
    }

    private func unconfirmedClose() {
        guard service == nil, action == nil, prompt == nil else { return }
        message = "Could not confirm session closure. Check NAS status before requesting another download."
        tableView.reloadData()
    }

    private func authorize() {
        let panel = UIAlertController(title: "Paired library \(pairingId)",
            message: "Enter the NAS Management token for this panel only. Library access alone cannot start downloads. Listing approved episodes contacts the NAS.",
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "NAS Management token"
            $0.isSecureTextEntry = true
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
        }
        #if os(tvOS)
        let confirm = "Allow Remote Management and List Episodes"
        #else
        let confirm = "List episodes"
        #endif
        panel.addAction(UIAlertAction(title: confirm, style: .default) { [weak self, weak panel] _ in
            guard let field = panel?.textFields?.first, let token = field.text else { return }
            field.text = nil
            guard let self, let panel, self.prompt === panel, !token.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { return }
            prompt = nil
            open(token: token)
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel) { [weak panel] _ in
            panel?.textFields?.first?.text = nil
        })
        prompt = panel
        present(panel, animated: true)
    }

    private func open(token: String) {
        message = "Checking NAS access…"
        action = Task { @MainActor [weak self] in
            guard let self, !Task.isCancelled else { return }
            do {
                #if os(tvOS)
                let app = try TroveUiApp.fromLibrary(library: library, nodeId: "apple-local", commandStorePath: nil)
                managementApp = app
                _ = try await app.setManagementAuthorization(
                    localManagement: true, remoteManagement: true, managementNodeId: nil)
                try Task.checkCancellation()
                guard let browser = try await app.onlineMedia() else {
                    throw LibraryError.Unsupported
                }
                try Task.checkCancellation()
                #endif
                let service = try await browser.pairedImports(pairingId: pairingId, managementToken: token)
                guard !Task.isCancelled else {
                    drain(service)
                    return
                }
                action = nil
                observe(service)
            } catch {
                guard !Task.isCancelled else { return }
                close()
                message = "Unable to list episodes. Check the connection, library pairing and Management permission."
                tableView.reloadData()
            }
        }
        tableView.reloadData()
    }

    private func observe(_ service: TroveNasImports) {
        self.service = service
        let stream = service.states()
        updates = Task { @MainActor [weak self] in
            do {
                for try await state in stream {
                    guard let self, !Task.isCancelled else { break }
                    page = state
                    tableView.reloadData()
                }
            } catch {
                // Both a failed stream and a normal end invalidate this panel's authorization.
            }
            if !Task.isCancelled { self?.close() }
            try? await stream.close()
        }
    }

    override func numberOfSections(in tableView: UITableView) -> Int { 2 }

    override func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        section == 0 ? 1 : (page?.episodes.count ?? 0)
    }

    override func tableView(_ tableView: UITableView, titleForHeaderInSection section: Int) -> String? {
        if section == 0 { return "Paired library \(pairingId)" }
        guard let page else { return nil }
        return page.episodes.isEmpty ? "No approved episodes" : "Approved episodes"
    }

    override func tableView(_ tableView: UITableView, cellForRowAt path: IndexPath) -> UITableViewCell {
        let cell = tableView.dequeueReusableCell(withIdentifier: "row", for: path)
        var content = cell.defaultContentConfiguration()
        content.secondaryTextProperties.numberOfLines = 0
        if path.section == 0 {
            content.text = service == nil ? "Authorize NAS access…" : "Refresh NAS status"
            content.secondaryText = action != nil || page == nil || needsRefresh
                ? message : "Choose an available episode to review the download."
        } else if let episode = page?.episodes[path.row] {
            content.text = "\(episode.title) · S\(episode.season) E\(episode.number) · \(episode.edition.capitalized)"
            switch episode.phase {
            case .available: content.secondaryText = needsRefresh ? "Refresh before requesting" : "Available"
            case .pending: content.secondaryText = "Pending on NAS"
            case .published: content.secondaryText = "Published"
            case .failed: content.secondaryText = "Failed · Resolve on the NAS, then refresh"
            }
        }
        cell.contentConfiguration = content
        return cell
    }

    override func tableView(_ tableView: UITableView, didSelectRowAt path: IndexPath) {
        tableView.deselectRow(at: path, animated: true)
        guard action == nil else { return }
        if path.section == 0 {
            if let service { performImportAction(service, selection: nil) }
            else { authorize() }
            return
        }
        guard !needsRefresh, let page, page.episodes.indices.contains(path.row) else { return }
        let episode = page.episodes[path.row]
        guard episode.phase == .available else { return }
        let revision = page.revision
        let panel = UIAlertController(title: "Download to paired library \(pairingId)?",
            message: "\(episode.title) · Season \(episode.season), episode \(episode.number) · \(episode.edition.capitalized)\nThe NAS may use network bandwidth and disk space to download and publish this episode. No file is saved on this device. Leaving this panel does not cancel an accepted request.",
            preferredStyle: .alert)
        #if os(tvOS)
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel) { [weak self, weak panel] _ in
            guard let self, let panel, self.prompt === panel else { return }
            prompt = nil
            close()
        })
        #else
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        #endif
        panel.addAction(UIAlertAction(title: "Download to NAS", style: .default) { [weak self, weak panel] _ in
            guard let self, let panel, self.prompt === panel, let service = self.service,
                  self.action == nil, !self.needsRefresh, self.page?.revision == revision else { return }
            prompt = nil
            performImportAction(service, selection: (revision, UInt32(path.row)))
        })
        prompt = panel
        present(panel, animated: true)
    }

    private func performImportAction(_ service: TroveNasImports, selection: (revision: UInt64, index: UInt32)?) {
        // The updated page may arrive before or after the operation returns.
        page = nil
        message = selection == nil ? "Refreshing…" : "Requesting download…"
        action = Task { @MainActor [weak self] in
            do {
                try Task.checkCancellation()
                if let selection {
                    try await service.request(revision: selection.revision, index: selection.index)
                } else {
                    try await service.reload()
                }
                guard let self, !Task.isCancelled else { return }
                needsRefresh = false
                message = "Waiting for NAS status…"
            } catch {
                guard let self, !Task.isCancelled else { return }
                needsRefresh = true
                message = "NAS status unknown. Refresh before requesting again. If access was revoked, go back and authorize again."
            }
            guard let self, !Task.isCancelled else { return }
            action = nil
            tableView.reloadData()
        }
        tableView.reloadData()
    }
}
