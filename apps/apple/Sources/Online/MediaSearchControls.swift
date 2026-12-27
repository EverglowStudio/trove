import UIKit
import TroveFfiApple

enum MetadataInput: String, CaseIterable {
    case title = "title_hints"
    case page = "url"
    case external = "canonical_external_id"
    case release = "release_code"
    case fingerprint = "content_hash"

    static func available(for plugin: MediaPluginInfo) -> [Self] {
        guard plugin.capabilities.contains("lookupMetadata") else { return [] }
        return allCases.filter { plugin.lookupKeys.contains($0.rawValue) }
    }

    var label: String {
        switch self {
        case .title: "Title"
        case .page: "Public page"
        case .external: "External ID"
        case .release: "Release code"
        case .fingerprint: "Share a fingerprint"
        }
    }

    var fields: [String] {
        switch self {
        case .title: ["Title"]
        case .page: ["Public URL without credentials or query"]
        case .external: ["Provider", "ID"]
        case .release: ["Release code"]
        case .fingerprint: ["Algorithm", "Hex digest"]
        }
    }

    func query(_ values: [String]) -> MediaMetadataQuery? {
        guard values.count == fields.count, values.allSatisfy({ !$0.isEmpty }) else { return nil }
        switch self {
        case .title: return .title(text: values[0])
        case .page: return .publicPage(address: values[0])
        case .external: return .external(provider: values[0], key: values[1])
        case .release: return .release(code: values[0])
        case .fingerprint: return .fingerprint(algorithm: values[0], digest: values[1])
        }
    }
}

@MainActor
extension UIAlertController {
    func addLookupFields(_ names: [String]) {
        for name in names {
            addTextField {
                $0.placeholder = name
                $0.autocapitalizationType = .none
                $0.autocorrectionType = .no
                $0.smartQuotesType = .no
                $0.smartDashesType = .no
            }
        }
    }

    var lookupValues: [String] {
        (textFields ?? []).map { ($0.text ?? "").trimmingCharacters(in: .whitespacesAndNewlines) }
    }
}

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
        for input in MetadataInput.available(for: plugin) {
            if input == .title, let query = input.query([title]) {
                panel.addAction(UIAlertAction(title: "Search for “\(title)”", style: .default) { [weak self] _ in
                    self?.query(plugin, query)
                })
                continue
            }
            panel.addAction(UIAlertAction(title: input.label, style: .default) { [weak self] _ in
                guard let self else { return }
                let edit = UIAlertController(title: input.label, message: "Send to \(plugin.name)", preferredStyle: .alert)
                edit.addLookupFields(input.fields)
                edit.addAction(UIAlertAction(title: "Search", style: .default) { [weak self, weak edit] _ in
                    guard let values = edit?.lookupValues, let query = input.query(values) else {
                        self?.message("Enter all search fields")
                        return
                    }
                    self?.query(plugin, query)
                })
                edit.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                self.present(edit, animated: true)
            })
        }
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
