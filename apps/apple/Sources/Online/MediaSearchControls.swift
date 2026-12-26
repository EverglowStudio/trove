import UIKit
import TroveFfiApple

@MainActor
extension OnlinePlayerController {
    func confirmPreferredSearch(_ title: String, sources: [MediaPluginInfo]) {
        Task { [weak self] in
            guard let self else { return }
            do {
                let order = try await browser.metadataPriority()
                let selected = sources.filter { order.title.contains($0.id) || order.summary.contains($0.id) }
                guard !selected.isEmpty else { showMetadataPriorities(); return }
                let names = selected.map { "\($0.name) · \($0.base ?? $0.id)" }.joined(separator: "\n")
                let panel = UIAlertController(title: "Send title to these sources?", message: "\(title)\n\n\(names)",
                                              preferredStyle: .alert)
                panel.addAction(UIAlertAction(title: "Search", style: .default) { [weak self] _ in
                    guard let self else { return }
                    Task {
                        do {
                            let rows = try await self.browser.lookupGroup(instances: selected.map(\.key), title: title)
                            self.confirmCandidates(rows)
                        } catch { self.message("Search each source separately to resolve this result") }
                    }
                })
                panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                present(panel, animated: true)
            } catch { message("Cannot load library priorities") }
        }
    }

    func searchByKey(_ plugin: MediaPluginInfo, title: String) {
        let panel = UIAlertController(title: plugin.name, message: plugin.base, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Search for “\(title)”", style: .default) { [weak self] _ in
            self?.query(plugin, .title(text: title))
        })
        @MainActor func key(_ label: String, _ first: String, _ second: String? = nil,
                            _ build: @escaping (String, String) -> MediaMetadataQuery) {
            panel.addAction(UIAlertAction(title: label, style: .default) { [weak self] _ in
                guard let self else { return }
                let edit = UIAlertController(title: label, message: "Send to \(plugin.name)", preferredStyle: .alert)
                edit.addTextField { $0.placeholder = first }
                if let second { edit.addTextField { $0.placeholder = second } }
                edit.addAction(UIAlertAction(title: "Search", style: .default) { [weak self, weak edit] _ in
                    guard let fields = edit?.textFields, let value = fields.first?.text else { return }
                    self?.query(plugin, build(value, fields.count > 1 ? fields[1].text ?? "" : ""))
                })
                edit.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                self.present(edit, animated: true)
            })
        }
        key("Public page", "URL without credentials or query") { value, _ in .publicPage(address: value) }
        key("External ID", "Provider", "ID") { .external(provider: $0, key: $1) }
        key("Release code", "Code") { value, _ in .release(code: value) }
        key("Share a fingerprint", "Algorithm", "Hex digest") { .fingerprint(algorithm: $0, digest: $1) }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func query(_ plugin: MediaPluginInfo, _ key: MediaMetadataQuery) {
        Task { [weak self] in
            guard let self else { return }
            do {
                let rows = try await browser.lookup(id: plugin.key, query: key)
                guard rows.count > 1 else { confirmCandidates(rows); return }
                let panel = UIAlertController(title: "Choose a match", message: plugin.name, preferredStyle: .alert)
                for row in rows {
                    let year = row.year().map { " · \($0)" } ?? ""
                    let title = "\(row.title())\(year) · \(row.externalId())"
                    panel.addAction(UIAlertAction(title: title, style: .default) { [weak self] _ in
                        self?.confirmCandidates([row])
                    })
                }
                panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                present(panel, animated: true)
            } catch { message("This source could not use the selected search key") }
        }
    }

    private func confirmCandidates(_ rows: [TroveMediaCandidate]) {
        guard !rows.isEmpty else { message("No match"); return }
        let details = rows.map { "\($0.providerId()) · \($0.externalId())\n\($0.title())\n\($0.summary() ?? "")" }
        let panel = UIAlertController(title: "Apply using library priorities?",
                                      message: details.joined(separator: "\n\n"), preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Apply title and summary", style: .default) { [weak self] _ in
            guard let self else { return }
            Task {
                do {
                    if try await self.playback.accept(candidates: rows) {
                        self.showMetadataFields()
                    } else { self.message("No changes. Check field locks and library priorities.") }
                } catch { self.message("Metadata was not applied") }
            }
        })
        for row in rows where !row.authors().isEmpty {
            panel.addAction(UIAlertAction(title: "Review credits · \(row.providerId())", style: .default) { [weak self] _ in
                self?.reviewCredits(row)
            })
        }
        panel.addAction(UIAlertAction(title: "Library priorities", style: .default) { [weak self] _ in
            self?.showMetadataPriorities()
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func reviewCredits(_ row: TroveMediaCandidate) {
        let credits = row.authors().map { "\($0.name) · \($0.role)" }.joined(separator: "\n")
        let panel = UIAlertController(title: row.title(), message: "\(row.providerId()) · \(row.externalId())\n\n\(credits)",
                                      preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Add these credits", style: .default) { [weak self] _ in
            guard let self else { return }
            Task {
                do {
                    guard try await self.playback.acceptAuthors(row: row) != nil else {
                        self.message("No credits added. Check existing roles and field locks.")
                        return
                    }
                    self.showMetadataFields()
                } catch { self.message("Unable to confirm changes. Check credits before trying again.") }
            }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }
}
