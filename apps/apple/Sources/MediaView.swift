import SwiftUI
import TroveFfiApple
import UniformTypeIdentifiers

struct MediaView: View {
    @ObservedObject var model: MediaModel
    @State private var importing = false

    var body: some View {
        NavigationStack {
            Form {
                LibraryBrowser(model: model)
                Section("Source") {
                    value("File", model.sourceName, id: "source-name")
                    Button("Choose File") { importing = true }
                        .accessibilityIdentifier("trove.choose")
                        .disabled(model.transitioning || model.quitting)
                    Text("Open images, comic archives and videos. Source availability and format support are checked when opened.")
                        .font(.footnote).foregroundStyle(.secondary)
                    value("Preview", model.selectionKind.rawValue, id: "source-route")
                    if model.selectionKind == .source {
                        Button("Play as Video") { model.playAsVideo() }
                            .accessibilityIdentifier("trove.play-as-video")
                            .disabled(!model.canPlayAsVideo)
                    }
                    HStack {
                        Button("Open") { model.setOpen(true) }.accessibilityIdentifier("trove.open")
                            .disabled(!model.canOpen)
                        Spacer()
                        Button("Close") { model.setOpen(false) }.accessibilityIdentifier("trove.close")
                            .disabled(!model.canCloseMedia)
                    }
                    .buttonStyle(.bordered)
                }
                if let image = model.libraryImage { LibraryImageReaderControls(presentation: image) }
                else if let image = model.image { ImageReaderControls(presentation: image) }
                if let comic = model.comic { ComicReaderControls(presentation: comic).id(ObjectIdentifier(comic)) }
                VideoControls(model: model)
                SelectedFiles(model: model)
                Section("Session details") {
                    value("Fixture", model.fixture, id: "fixture")
                    if let info = model.libraryInfo {
                        value("Library Item", info.itemId, id: "library-item")
                        value("Media type", info.file.mediaType, id: "library-media-type")
                        value("Representation", info.representation.libraryLabel, id: "library-representation")
                    }
                    if model.libraryImage == nil, let source = model.state?.source {
                        value("Identity", identity(source.identity), id: "source-identity")
                        value("Size", "\(source.size) bytes", id: "source-size")
                    }

                    value("Host", model.lifecycle, id: "lifecycle")
                    if model.libraryImage == nil, let state = model.state {
                        value("Rust phase", String(describing: state.phase), id: "phase")
                        value("Generation", String(state.generation), id: "generation")
                        value("Compressed", "\(state.budget.compressedBytes) bytes", id: "compressed")
                        value("Resources", "\(state.budget.resources)", id: "resources")
                        value("In flight", "\(state.budget.inFlight)", id: "in-flight")
                        if let close = model.sourceCloseResult {
                            let failure = close.firstError.map { String(describing: $0) }
                            let status = failure ?? (close.complete ? "Success" : "Incomplete")
                            value("Close result", "\(status) · cleanup \(close.cleanupErrors.count) · omitted \(close.omittedCleanupErrors)",
                                  id: "close-result")
                        } else if let close = state.closeResult {
                            let failure = close.firstError.map { String(describing: $0) }
                            value("Close result", failure.map {
                                "\($0) · cleanup \(close.cleanupErrors.count) · omitted \(close.omittedCleanupErrors)"
                            } ?? "Success", id: "close-result")
                        }
                        if let close = model.sourceCloseResult, !close.complete {
                            value("Source cleanup", "Incomplete", id: "source-close-complete")
                        }
                    }
                }
                if model.selectionKind == .source {
                    Section("Bounded read") {
                        Button("Read First 256 KiB") { model.read() }
                            .accessibilityIdentifier("trove.read").disabled(!model.canRead)
                        Button("Cancel Read") { model.cancelRead() }
                            .accessibilityIdentifier("trove.cancel").disabled(!model.reading)
                        Button("Release Bytes") { model.releaseBytes() }
                            .accessibilityIdentifier("trove.release").disabled(!model.hasBytes)
                        Text(model.readReceipt).font(.footnote.monospaced()).textSelection(.enabled)
                            .accessibilityIdentifier("trove.read-receipt")
                    }
                }
                if let error = model.hostError ?? model.explicitVideoError.map({ String(describing: $0) }) {
                    Section("Host error") {
                        Text(error).foregroundStyle(.red).accessibilityIdentifier("trove.error")
                    }
                }
            }
            .modifier(LibraryThumbnailViewport(presentation: model.library))
            .navigationTitle("Trove")
            .fileImporter(isPresented: $importing, allowedContentTypes: [.data],
                allowsMultipleSelection: true, onCompletion: model.select)
        }
    }

    private func value(_ label: String, _ text: String, id: String) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(label).font(.caption).foregroundStyle(.secondary)
            Text(text).textSelection(.enabled).accessibilityIdentifier("trove.\(id)")
        }
    }

    private func identity(_ identity: SourceIdentity) -> String {
        switch identity {
        case let .cas(hash): return "CAS \(hash)"
        case let .versioned(sourceId, version): return "\(sourceId) · \(version)"
        }
    }
}
