import UIKit
import TroveFfiApple
#if !os(tvOS)
import UniformTypeIdentifiers
#endif

@MainActor
extension OnlinePlayerController {
    func showMetadataFields() {
        Task { [weak self] in
            guard let self else { return }
            do {
                let state = try await playback.metadataState()
                guard viewIfLoaded?.window != nil else { return }
                let panel = UIAlertController(title: "Fields and sources", message: nil, preferredStyle: .alert)
                @MainActor func row(_ label: String, _ field: MediaMetadataField, _ item: MediaMetadataValue) {
                    let origin = item.provider ?? "Local"
                    let name = "\(label) · \(origin)\(item.locked ? " · Locked" : "")"
                    panel.addAction(UIAlertAction(title: name, style: .default) { [weak self] _ in
                        self?.editField(label, field, item)
                    })
                }
                row("Title", .title, state.title)
                row("Summary", .summary, state.summary)
                panel.addAction(UIAlertAction(title: "Review added credits", style: .default) { [weak self] _ in
                    self?.showCreditChanges()
                })
                panel.addAction(UIAlertAction(title: "Done", style: .cancel))
                present(panel, animated: true)
            } catch { message("Unable to read metadata") }
        }
    }

    private func showCreditChanges() {
        Task { [weak self] in
            guard let self else { return }
            do {
                let batches = try await playback.authorCommands()
                guard viewIfLoaded?.window != nil else { return }
                guard !batches.isEmpty else { message("No added credits to undo"); return }
                let panel = UIAlertController(title: "Added credits", message: "Select a group to review.", preferredStyle: .alert)
                for batch in batches {
                    guard let first = batch.authors.first else { continue }
                    let more = batch.authors.count > 1 ? " +\(batch.authors.count - 1)" : ""
                    panel.addAction(UIAlertAction(title: "\(first.name) · \(first.role)\(more)", style: .default) { [weak self] _ in
                        self?.confirmUndoCredits(batch)
                    })
                }
                panel.addAction(UIAlertAction(title: "Done", style: .cancel))
                present(panel, animated: true)
            } catch { message("Unable to read credits") }
        }
    }

    private func confirmUndoCredits(_ batch: MediaAuthorBatch) {
        let names = batch.authors.map { "\($0.name) · \($0.role)" }.joined(separator: "\n")
        let panel = UIAlertController(title: "Undo these credits?", message: names, preferredStyle: .alert)
        panel.addAction(UIAlertAction(title: "Undo credits", style: .destructive) { [weak self] _ in
            guard let self else { return }
            Task {
                do {
                    if try await self.playback.undoAuthors(commandId: batch.commandId) {
                        self.showMetadataFields()
                    } else { self.message("Credits changed or locked. Review them again.") }
                } catch { self.message("Unable to confirm changes. Review the current credits.") }
            }
        })
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    private func editField(_ label: String, _ field: MediaMetadataField, _ item: MediaMetadataValue) {
        let panel = UIAlertController(title: label, message: item.value, preferredStyle: .alert)
        panel.addTextField { $0.text = item.value }
        panel.addAction(UIAlertAction(title: "Save and lock", style: .default) { [weak self, weak panel] _ in
            guard let self, let value = panel?.textFields?.first?.text, !value.isEmpty else { return }
            Task {
                do { try await self.playback.editMetadata(field: field, value: value, locked: true) }
                catch { self.message("Unable to save this field") }
            }
        })
        panel.addAction(UIAlertAction(title: item.locked ? "Unlock" : "Lock", style: .default) { [weak self] _ in
            guard let self else { return }
            Task {
                do { try await self.playback.editMetadata(field: field, value: nil, locked: !item.locked) }
                catch { self.message("Unable to update this field") }
            }
        })
        if !item.locked, let command = item.commandId {
            panel.addAction(UIAlertAction(title: "Undo this field", style: .destructive) { [weak self] _ in
                guard let self else { return }
                Task {
                    do {
                        if try await self.playback.undoMetadata(field: field, commandId: command) {
                            self.showMetadataFields()
                        } else { self.message("This field has since changed") }
                    } catch { self.message("Unable to undo this field") }
                }
            })
        }
        panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
        present(panel, animated: true)
    }

    func showMetadataPriorities() {
        Task { [weak self] in
            guard let self else { return }
            do {
                let order = try await browser.metadataPriority()
                let installed = browser.snapshot().plugins.filter { $0.capabilities.contains("lookupMetadata") }
                let available = (["local.nfo"] + installed.map(\.id)).joined(separator: ", ")
                let panel = UIAlertController(title: "Library priorities",
                    message: "Enter source IDs in order, separated by commas. Leave a field empty to exclude all sources.\n\(available)",
                    preferredStyle: .alert)
                panel.addTextField { $0.placeholder = "Title"; $0.text = order.title.joined(separator: ", ") }
                panel.addTextField { $0.placeholder = "Summary"; $0.text = order.summary.joined(separator: ", ") }
                panel.addAction(UIAlertAction(title: "Save", style: .default) { [weak self, weak panel] _ in
                    guard let self, let fields = panel?.textFields else { return }
                    let rows = fields.map { field in
                        (field.text ?? "").split(separator: ",").map { $0.trimmingCharacters(in: .whitespaces) }
                    }
                    Task {
                        do {
                            try await self.browser.setMetadataPriority(priority: .init(title: rows[0], summary: rows[1]))
                        } catch { self.message("Check source IDs and remove duplicates") }
                    }
                })
                panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                present(panel, animated: true)
            } catch { message("Unable to load library settings") }
        }
    }
}

#if !os(tvOS)
extension OnlinePlayerController: UIDocumentPickerDelegate {
    func chooseMetadataFile() {
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: [UTType(filenameExtension: "nfo") ?? .data])
        picker.delegate = self
        present(picker, animated: true)
    }

    func documentPicker(_ controller: UIDocumentPickerViewController, didPickDocumentsAt urls: [URL]) {
        guard let url = urls.first, url.pathExtension.lowercased() == "nfo" else { return }
        Task { [weak self] in
            guard let self else { return }
            do {
                // Hold the platform's file grant only for a bounded read of the selected document.
                let bytes = try await Task.detached {
                    let granted = url.startAccessingSecurityScopedResource()
                    defer { if granted { url.stopAccessingSecurityScopedResource() } }
                    let handle = try FileHandle(forReadingFrom: url)
                    defer { try? handle.close() }
                    return try handle.read(upToCount: 1_048_577) ?? Data()
                }.value
                let preview = try playback.previewNfo(bytes: bytes)
                let text = [preview.title, preview.summary].compactMap { $0 }.joined(separator: "\n")
                let panel = UIAlertController(title: "Apply NFO", message: text, preferredStyle: .alert)
                panel.addAction(UIAlertAction(title: "Apply unlocked fields", style: .default) { [weak self] _ in
                    guard let self else { return }
                    Task {
                        do {
                            if try await self.playback.applyNfo(bytes: bytes) { self.showMetadataFields() }
                            else { self.message("No changes. Check locks and the priority of local.nfo.") }
                        } catch { self.message("Unable to apply NFO") }
                    }
                })
                panel.addAction(UIAlertAction(title: "Cancel", style: .cancel))
                present(panel, animated: true)
            } catch { message("Cannot read this NFO file") }
        }
    }
}
#endif
