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
        var details = ["Default · " + scopeLabel(row.series)]
        if !row.canCheck { details.insert("Paused", at: 0) }
        if let season = row.nextSeason {
            details.append("Waiting for season \(season)")
        }
        for rule in row.seasons {
            details.append("Season \(rule.season) override · " + scopeLabel(rule.scope))
        }
        let seasons = Dictionary(grouping: row.selected, by: \.season)
        for season in seasons.keys.sorted() {
            let numbers = seasons[season, default: []].map(\.number).sorted()
            details.append("Season \(season) · Selected episodes " + numbers.map { String($0) }.joined(separator: ", "))
        }
        details.append(contentsOf: sourceLabels(row))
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

    private func scopeLabel(_ scope: MediaSeasonScope) -> String {
        switch scope {
        case .all: "All episodes"
        case .newEpisodes: "New episodes only"
        case .off: "Off"
        }
    }

    private let sourcePermission = "Enter a URL without credentials. Adding it authorizes Trove to read this RSS feed and download videos from the same origin."
    private let sourceNotice = "Changing sources stops automatic checks and cancels any manual check in progress. Turn automatic checks back on or start a new check manually."

    private func addURLField(to panel: UIAlertController) {
        panel.addTextField {
            $0.placeholder = "Feed URL"
            $0.autocapitalizationType = .none
            $0.autocorrectionType = .no
            $0.keyboardType = .URL
        }
    }

    private func addFeed() {
        let panel = UIAlertController(title: "Add RSS feed",
            message: "Enter the exact show title. " + sourcePermission,
            preferredStyle: .alert)
        panel.addTextField { $0.placeholder = "Show title" }
        addURLField(to: panel)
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
        let panel = UIAlertController(title: row.title, message: sourceLabels(row).joined(separator: "\n"), preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Manage RSS sources…", style: .default) { [weak self] _ in
            self?.manageSources(row)
        })
        let reservation = row.nextSeason == nil ? "Reserve next season…" : "Change reservation…"
        panel.addAction(UIAlertAction(title: reservation, style: .default) { [weak self] _ in
            self?.reserveSeason(row)
        })
        panel.addAction(UIAlertAction(title: "Edit one season…", style: .default) { [weak self] _ in
            self?.editSeason(row, replaceAll: false)
        })
        panel.addAction(UIAlertAction(title: "Choose episodes…", style: .default) { [weak self] _ in
            self?.chooseEpisodes(row)
        })
        panel.addAction(UIAlertAction(title: "Reset all seasons…", style: .default) { [weak self] _ in
            self?.resetScope(row)
        })
        panel.addAction(UIAlertAction(title: "Quality and subtitles", style: .default) { [weak self] _ in
            self?.filters(row)
        })
        panel.addAction(UIAlertAction(title: "Episode history", style: .default) { [weak self] _ in
            self?.calendar(row)
        })
        if row.automatic || row.canCheck {
            let toggle = row.automatic ? "Stop automatic checks" : "Check and download every 14 minutes"
            panel.addAction(UIAlertAction(title: toggle, style: .default) { [weak self] _ in
                guard let self else { return }
                Task {
                    do { try await self.service.setAutomatic(id: row.id, enabled: !row.automatic) }
                    catch { self.failed() }
                }
            })
        }
        if row.canCheck && refresh == nil {
            panel.addAction(UIAlertAction(title: "Check now and download", style: .default) { [weak self] _ in
                self?.check(row.id)
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func sourceLabels(_ row: MediaSubscription) -> [String] {
        row.feeds.enumerated().map { index, feed in
            "\(index + 1). #\(feed.key.suffix(6)) · \(feed.origin)"
        }
    }

    private func manageSources(_ row: MediaSubscription) {
        let panel = UIAlertController(title: row.title,
            message: "Keep 1–8 RSS sources in priority order. The first source is preferred.\n\n" + sourceNotice,
            preferredStyle: .alert)
        for (index, label) in sourceLabels(row).enumerated() {
            let action = UIAlertAction(title: label, style: .default) { [weak self] _ in
                self?.editSource(row, index: index, label: label)
            }
            action.isEnabled = row.feeds.count > 1
            panel.addAction(action)
        }
        let add = UIAlertAction(title: "Add RSS source…", style: .default) { [weak self] _ in
            self?.addSource(row)
        }
        add.isEnabled = row.feeds.count < 8
        panel.addAction(add)
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func editSource(_ row: MediaSubscription, index: Int, label: String) {
        let key = row.feeds[index].key
        let panel = UIAlertController(title: row.title, message: label + "\n\n" + sourceNotice, preferredStyle: .alert)
        if index > 0 {
            panel.addAction(UIAlertAction(title: "Move to top", style: .default) { [weak self] _ in
                self?.changeSource(row, .prefer(key: key))
            })
        }
        panel.addAction(UIAlertAction(title: "Remove source", style: .destructive) { [weak self] _ in
            self?.changeSource(row, .remove(key: key))
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func addSource(_ row: MediaSubscription) {
        let panel = UIAlertController(title: row.title,
            message: sourcePermission + "\n\n" + sourceNotice, preferredStyle: .alert)
        addURLField(to: panel)
        panel.addAction(UIAlertAction(title: "Add to end of list", style: .default) { [weak self, weak panel] _ in
            guard let url = panel?.textFields?.first?.text else { return }
            self?.changeSource(row, .add(url: url))
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func changeSource(_ row: MediaSubscription, _ change: MediaFeedEdit) {
        Task { [weak self, service] in
            do {
                try await service.editRssSource(id: row.id, expected: row.feeds.map(\.key), change: change)
            } catch { self?.failed("Review the current RSS sources and try again.") }
        }
    }

    private let checkNotice = "Changes stop automatic checks. Turn them back on manually or use Check now."

    private func resetScope(_ row: MediaSubscription) {
        let panel = UIAlertController(title: "Reset all seasons",
            message: "Replace the default and clear all season overrides, reservations and selected episodes. Pause turns everything off.\n\n" + checkNotice,
            preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "All episodes in all seasons", style: .destructive) { [weak self] _ in
            self?.setScope(row, .all)
        })
        panel.addAction(UIAlertAction(title: "New episodes in all seasons", style: .destructive) { [weak self] _ in
            self?.setScope(row, .newEpisodes)
        })
        panel.addAction(UIAlertAction(title: "Only one season…", style: .default) { [weak self] _ in
            self?.editSeason(row, replaceAll: true)
        })
        panel.addAction(UIAlertAction(title: "Pause and clear all", style: .destructive) { [weak self] _ in
            self?.setScope(row, .paused)
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func reserveSeason(_ row: MediaSubscription) {
        let panel = UIAlertController(title: "Reserve next season",
            message: "Enter the season after one already found in this feed. When a matching episode is released, all episodes of that season will be included. " + checkNotice,
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Season number"
            $0.keyboardType = .numberPad
            if let season = row.nextSeason { $0.text = String(season) }
        }
        panel.addAction(UIAlertAction(title: "Reserve", style: .default) { [weak self, weak panel] _ in
            guard let self, let text = panel?.textFields?.first?.text else { return }
            guard let season = UInt32(text) else { self.failed(); return }
            self.saveReservation(row, season: season)
        })
        if row.nextSeason != nil {
            panel.addAction(UIAlertAction(title: "Remove reservation", style: .destructive) { [weak self] _ in
                self?.saveReservation(row, season: nil)
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func saveReservation(_ row: MediaSubscription, season: UInt32?) {
        Task { [weak self, service] in
            do { try await service.reserveNextSeason(id: row.id, season: season) }
            catch { self?.failed("Check the current season in Episode history and try again.") }
        }
    }

    private func editSeason(_ row: MediaSubscription, replaceAll: Bool) {
        let message = replaceAll
            ? "Turn off all other seasons and clear all overrides and selected episodes."
            : "Clear only this season’s selected episodes. Other seasons stay unchanged. Default · " + scopeLabel(row.series)
        let panel = UIAlertController(title: replaceAll ? "Only one season" : "Edit one season",
            message: message + "\n\n" + checkNotice, preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Season number (1–999)"
            $0.keyboardType = .numberPad
        }
        let choices: [MediaSeasonScope?] = replaceAll ? [.all, .newEpisodes] : [.all, .newEpisodes, .off, nil]
        for scope in choices {
            let title = scope.map { scopeLabel($0) } ?? "Use default"
            panel.addAction(UIAlertAction(title: title, style: replaceAll ? .destructive : .default) { [weak self, weak panel] _ in
                guard let self else { return }
                guard let season = UInt32(panel?.textFields?.first?.text ?? "") else {
                    failed("Enter a season number from 1 to 999.")
                    return
                }
                if replaceAll {
                    setScope(row, scope == .all ? .season(number: season) : .newSeason(number: season))
                    return
                }
                changeScope(row) { service in
                    try await service.setSeasonRule(id: row.id, season: season, scope: scope)
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func chooseEpisodes(_ row: MediaSubscription) {
        let panel = UIAlertController(title: "Choose episodes",
            message: """
            Enter a season (1–999) and comma-separated episodes (1–99999). Select up to 256 distinct episodes across all seasons.

            Add keeps the default, season overrides and existing selections.
            Replace turns off the default, clears all overrides and selects only these episodes.

            \(checkNotice)
            """,
            preferredStyle: .alert)
        panel.addTextField {
            $0.placeholder = "Season number"
            $0.keyboardType = .numberPad
            let seasons = Set(row.seasons.map(\.season) + row.selected.map(\.season))
            if seasons.count == 1, let season = seasons.first { $0.text = String(season) }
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
                changeScope(row) { service in
                    if replace {
                        try await service.setScope(id: row.id, scope: .episodes(season: season, numbers: numbers))
                    } else {
                        try await service.addEpisodes(id: row.id, season: season, numbers: numbers)
                    }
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

    private func setScope(_ row: MediaSubscription, _ scope: MediaDownloadScope) {
        changeScope(row) { service in
            try await service.setScope(id: row.id, scope: scope)
        }
    }

    private func changeScope(_ row: MediaSubscription, apply: @escaping @MainActor (TroveSubscriptions) async throws -> Void) {
        let save: @MainActor () -> Void = { [weak self, service] in
            Task {
                do { try await apply(service) }
                catch LibraryError.InvalidInput { self?.failedSelection() }
                catch { self?.failed() }
            }
        }
        guard row.automatic else {
            save()
            return
        }
        let panel = UIAlertController(title: "Change download scope?", message: checkNotice, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Apply changes", style: .destructive) { _ in save() })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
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
