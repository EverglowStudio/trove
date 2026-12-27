#if !os(tvOS)
import UIKit
import TroveFfiApple

@MainActor
final class MediaSubscriptionsController: UITableViewController {
    private let service: TroveSubscriptions
    private var projection: MediaSubscriptionState
    private var updates: Task<Void, Never>?
    private var refresh: Task<Void, Never>?

    init(service: TroveSubscriptions) {
        self.service = service
        projection = service.snapshot()
        super.init(style: .insetGrouped)
        title = "Subscriptions"
    }

    required init?(coder: NSCoder) { nil }

    override func viewDidLoad() {
        super.viewDidLoad()
        tableView.accessibilityIdentifier = "trove.media.subscriptions"
        tableView.register(UITableViewCell.self, forCellReuseIdentifier: "feed")
        navigationItem.rightBarButtonItem = UIBarButtonItem(systemItem: .add, primaryAction: UIAction { [weak self] _ in
            self?.addFeed()
        })
        let stream = service.states()
        updates = Task { @MainActor [weak self, service] in
            do {
                try await service.restore()
                for try await state in stream {
                    guard let self, !Task.isCancelled else { break }
                    projection = state
                    tableView.reloadData()
                }
            } catch { self?.failed() }
            try? await stream.close()
        }
    }

    override func viewDidDisappear(_ animated: Bool) {
        super.viewDidDisappear(animated)
        if isMovingFromParent || navigationController?.isBeingDismissed == true {
            updates?.cancel()
            refresh?.cancel()
        }
    }

    override func tableView(_ tableView: UITableView, numberOfRowsInSection section: Int) -> Int {
        projection.subscriptions.count
    }

    override func tableView(_ tableView: UITableView, titleForFooterInSection section: Int) -> String? {
        "New feeds start paused. An automatic check downloads matching episodes every 14 minutes while Trove is active. Changing the scope stops automatic checks."
    }

    override func tableView(_ tableView: UITableView, cellForRowAt path: IndexPath) -> UITableViewCell {
        let row = projection.subscriptions[path.row]
        let cell = tableView.dequeueReusableCell(withIdentifier: "feed", for: path)
        var content = cell.defaultContentConfiguration()
        content.text = row.title
        let label: String
        switch row.scope {
        case .paused: label = "Paused"
        case .all: label = "All seasons"
        case .season(let number): label = "Season \(number)"
        case .newEpisodes: label = "New episodes"
        case .newSeason(let number): label = "New episodes in season \(number)"
        case .episodes: label = "Selected episodes only"
        }
        var details = [label]
        let seasons = Dictionary(grouping: row.selected, by: \.season)
        for season in seasons.keys.sorted() {
            let numbers = seasons[season, default: []].map(\.number).sorted()
            details.append("Season \(season) · Episodes " + numbers.map { String($0) }.joined(separator: ", "))
        }
        details.append(row.origin)
        if row.automatic {
            if let next = row.nextPollMs, projection.schedulerRunning {
                let date = Date(timeIntervalSince1970: Double(next) / 1000)
                details.append("Next check \(date.formatted(date: .abbreviated, time: .shortened))")
            } else { details.append("Automatic check enabled") }
        }
        if let height = row.height { details.append("\(height)p") }
        if let group = row.subtitleGroup { details.append(group) }
        if row.simplifiedChinese { details.append("Simplified Chinese") }
        if projection.refreshing == row.id {
            details.append("Checking…")
        } else if projection.failedId == row.id {
            details.append("Check failed")
        } else if let last = projection.last, last.id == row.id {
            details.append("\(last.clipIds.count) saved · \(last.skipped) skipped · \(last.unmatched) unmatched · \(last.failed) failed")
        }
        content.secondaryText = details.joined(separator: "\n")
        content.secondaryTextProperties.numberOfLines = 0
        cell.contentConfiguration = content
        cell.accessoryType = .disclosureIndicator
        return cell
    }

    private func addFeed() {
        let panel = UIAlertController(title: "Add RSS feed",
            message: "Enter the exact show title and an approved URL without credentials. A manual check can download files from the same origin.",
            preferredStyle: .alert)
        panel.addTextField { $0.placeholder = "Show title" }
        panel.addTextField {
            $0.placeholder = "Feed URL"
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
            $0.keyboardType = .URL
        }
        panel.addAction(UIAlertAction(title: "Add paused", style: .default) { [weak self, weak panel] _ in
            guard let self, let fields = panel?.textFields,
                  let title = fields[0].text, let url = fields[1].text else { return }
            Task {
                do { _ = try await service.approveRss(title: title, url: url, scope: .paused) }
                catch { failed() }
            }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    override func tableView(_ tableView: UITableView, didSelectRowAt path: IndexPath) {
        tableView.deselectRow(at: path, animated: true)
        let row = projection.subscriptions[path.row]
        let panel = UIAlertController(title: row.title, message: row.origin, preferredStyle: .alert)
        panel.addTextField { $0.placeholder = "Season number"; $0.keyboardType = .numberPad }
        panel.addAction(UIAlertAction(title: "Choose episodes…", style: .default) { [weak self] _ in
            self?.chooseEpisodes(row)
        })
        panel.addAction(UIAlertAction(title: "Only this season", style: .default) { [weak self, weak panel] _ in
            guard let text = panel?.textFields?.first?.text, let number = UInt32(text) else { return }
            self?.setScope(row.id, .season(number: number))
        })
        panel.addAction(UIAlertAction(title: "All seasons", style: .default) { [weak self] _ in
            self?.setScope(row.id, .all)
        })
        panel.addAction(UIAlertAction(title: "Only new episodes", style: .default) { [weak self, weak panel] _ in
            let text = panel?.textFields?.first?.text ?? ""
            if text.isEmpty { self?.setScope(row.id, .newEpisodes) }
            else if let number = UInt32(text) { self?.setScope(row.id, .newSeason(number: number)) }
            else { self?.failed() }
        })
        panel.addAction(UIAlertAction(title: "Quality and subtitles", style: .default) { [weak self] _ in
            self?.filters(row)
        })
        panel.addAction(UIAlertAction(title: "Episode history", style: .default) { [weak self] _ in
            self?.calendar(row)
        })
        if case .paused = row.scope {} else {
            let toggle = row.automatic ? "Stop automatic checks" : "Check and download every 14 minutes"
            panel.addAction(UIAlertAction(title: toggle, style: .default) { [weak self] _ in
                guard let self else { return }
                Task {
                    do { try await self.service.setAutomatic(id: row.id, enabled: !row.automatic) }
                    catch { self.failed() }
                }
            })
            if refresh == nil {
                panel.addAction(UIAlertAction(title: "Check now and download", style: .default) { [weak self] _ in
                    self?.check(row.id)
                })
            }
            panel.addAction(UIAlertAction(title: "Pause", style: .default) { [weak self] _ in
                self?.setScope(row.id, .paused)
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func chooseEpisodes(_ row: MediaSubscription) {
        let panel = UIAlertController(title: "Choose episodes",
            message: """
            Enter a season (1–999) and comma-separated episodes (1–99999). Select up to 256 distinct episodes across all seasons.

            Add keeps your current scope and selections. If paused, only these episodes will be selected.
            Replace clears the entire scope and selects only these episodes.

            Changes stop automatic checks. Use Check now to download.
            """,
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Season number"
            $0.keyboardType = .numberPad
            switch row.scope {
            case .episodes(let season, _), .season(let season), .newSeason(let season):
                $0.text = String(season)
            default: break
            }
        }
        panel.addTextField {
            $0.placeholder = "Episodes, e.g. 1, 3, 5"
            $0.keyboardType = .numbersAndPunctuation
        }
        for replace in [false, true] {
            let title = replace ? "Replace entire scope" : "Add episodes"
            panel.addAction(UIAlertAction(title: title, style: replace ? .destructive : .default) { [weak self, weak panel] _ in
                guard let self, let fields = panel?.textFields else { return }
                let parts = (fields[1].text ?? "").components(separatedBy: ",")
                let numbers = parts.compactMap { UInt32($0.trimmingCharacters(in: .whitespaces)) }
                guard let season = UInt32(fields[0].text ?? ""), numbers.count == parts.count else {
                    failedSelection()
                    return
                }
                Task { [weak self, service] in
                    do {
                        if replace {
                            try await service.setScope(id: row.id, scope: .episodes(season: season, numbers: numbers))
                        } else {
                            try await service.addEpisodes(id: row.id, season: season, numbers: numbers)
                        }
                    } catch LibraryError.InvalidInput {
                        self?.failedSelection()
                    } catch { self?.failed() }
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func filters(_ row: MediaSubscription) {
        let panel = UIAlertController(title: "Quality and subtitles", message: "Leave a field blank for any match.", preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Video height in pixels"
            $0.text = row.height.map { String($0) }
            $0.keyboardType = .numberPad
        }
        panel.addTextField { $0.placeholder = "Subtitle group"; $0.text = row.subtitleGroup }
        for simplified in [true, false] {
            let title = simplified ? "Save with Simplified Chinese" : "Save with any language"
            panel.addAction(UIAlertAction(title: title, style: .default) { [weak self, weak panel] _ in
                guard let self, let fields = panel?.textFields else { return }
                let height = fields[0].text ?? ""
                let group = (fields[1].text ?? "").trimmingCharacters(in: .whitespaces)
                guard height.isEmpty || UInt16(height) != nil else { self.failed(); return }
                Task {
                    do {
                        try await self.service.setFilters(id: row.id, height: UInt16(height),
                            subtitleGroup: group.isEmpty ? nil : group, simplifiedChinese: simplified)
                    } catch { self.failed() }
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func calendar(_ row: MediaSubscription) {
        let lines = row.calendar.suffix(30).reversed().map { episode in
            let seen = Date(timeIntervalSince1970: Double(episode.firstSeenMs) / 1000)
            let label = seen.formatted(date: .abbreviated, time: .omitted)
            return "\(label)  S\(episode.season) E\(episode.number)  \(episode.published ? "Saved" : "Seen")"
        }
        let panel = UIAlertController(title: "Recently discovered",
            message: lines.isEmpty ? "No episodes found yet" : lines.joined(separator: "\n"), preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Done", style: .cancel))
        present(panel, animated: true)
    }

    private func setScope(_ id: String, _ scope: MediaDownloadScope) {
        Task { [weak self, service] in
            do { try await service.setScope(id: id, scope: scope) }
            catch { self?.failed() }
        }
    }

    private func check(_ id: String) {
        guard refresh == nil else { return }
        refresh = Task { [weak self, service] in
            defer { self?.refresh = nil }
            do { _ = try await service.refresh(id: id) }
            catch { self?.failed() }
        }
    }

    private func failedSelection() {
        failed("Check the season (1–999) and comma-separated episode numbers (1–99999). The limit is 256 distinct episodes across all seasons.")
    }

    private func failed(_ message: String = "Check the feed, download scope and available storage.") {
        guard !Task.isCancelled, viewIfLoaded?.window != nil else { return }
        let panel = UIAlertController(title: "Subscription unavailable",
            message: message, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "OK", style: .cancel))
        present(panel, animated: true)
    }
}
#endif
