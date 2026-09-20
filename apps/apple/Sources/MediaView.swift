import SwiftUI
import TroveFfiApple
import UniformTypeIdentifiers

struct MediaView: View {
    @ObservedObject var model: MediaModel
    @State private var importing = false

    var body: some View {
        NavigationStack {
            Form {
                Section("Source") {
                    value("File", model.sourceName, id: "source-name")
                    value("Fixture", model.fixture, id: "fixture")
                    if let source = model.state?.source {
                        value("Identity", identity(source.identity), id: "source-identity")
                        value("Size", "\(source.size) bytes", id: "source-size")
                    }
                    Button("Choose File") { importing = true }
                        .accessibilityIdentifier("trove.choose")
                        .disabled(model.transitioning || model.quitting)
                    Text("Choose a video for native playback, or inspect a source with bounded reads.")
                        .font(.footnote).foregroundStyle(.secondary)
                    value("Route", model.selectionKind.rawValue, id: "source-route")
                }
                VideoControls(model: model)
                Section("Session") {
                    value("Host", model.lifecycle, id: "lifecycle")
                    if let state = model.state {
                        value("Rust phase", String(describing: state.phase), id: "phase")
                        value("Generation", String(state.generation), id: "generation")
                        value("Compressed", "\(state.budget.compressedBytes) bytes", id: "compressed")
                        value("Resources", "\(state.budget.resources)", id: "resources")
                        value("In flight", "\(state.budget.inFlight)", id: "in-flight")
                        if let close = state.closeResult {
                            value("Close result", close.error.map { String(describing: $0) } ?? "Success", id: "close-result")
                        }
                    }
                    HStack {
                        Button("Open") { model.setOpen(true) }.accessibilityIdentifier("trove.open")
                            .disabled(model.isOpen || model.transitioning || model.quitting)
                        Spacer()
                        Button("Close") { model.setOpen(false) }.accessibilityIdentifier("trove.close")
                            .disabled(!model.isOpen || model.transitioning || model.quitting)
                    }
                    .buttonStyle(.bordered)
                }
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
                if let error = model.hostError {
                    Section("Host error") {
                        Text(error).foregroundStyle(.red).accessibilityIdentifier("trove.error")
                    }
                }
            }
            .navigationTitle("Trove")
            .fileImporter(isPresented: $importing, allowedContentTypes: [.data],
                allowsMultipleSelection: false, onCompletion: model.select)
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
