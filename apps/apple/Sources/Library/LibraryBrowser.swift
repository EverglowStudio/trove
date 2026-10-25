import SwiftUI
import TroveFfiApple
import UniformTypeIdentifiers

struct LibraryBrowser: View {
    @ObservedObject var model: MediaModel
    @State private var rootPath = ""
    @State private var pickedRoot: URL?
    @State private var workspaceID = ""
    @State private var paired = false
    @State private var pairingID = ""
    @State private var choosingRoot = false
    @State private var pickerError: String?
    @State private var configuring = false
    @State private var browsing = true

    var body: some View {
        Section("Library") {
            DisclosureGroup("Open an existing Library", isExpanded: $configuring) {
                TextField("Library root path", text: $rootPath)
                    .textInputAutocapitalization(.never).autocorrectionDisabled()
                    .accessibilityIdentifier("trove.library-root")
                Button("Choose Library Folder") { choosingRoot = true }
                    .accessibilityIdentifier("trove.library-choose-root")
                TextField("Workspace ID", text: $workspaceID)
                    .textInputAutocapitalization(.never).autocorrectionDisabled()
                    .accessibilityIdentifier("trove.library-workspace")
                Picker("Location", selection: $paired) {
                    Text("Local").tag(false)
                    Text("Existing pairing").tag(true)
                }.accessibilityIdentifier("trove.library-location")
                if paired {
                    TextField("Pairing ID", text: $pairingID)
                        .textInputAutocapitalization(.never).autocorrectionDisabled()
                        .accessibilityIdentifier("trove.library-pairing")
                }
                Button("Open Library") {
                    let root: URL
                    if let pickedRoot, pickedRoot.path == rootPath { root = pickedRoot }
                    else { root = URL(fileURLWithPath: rootPath, isDirectory: true) }
                    model.openLibrary(LibraryConfiguration(root: root, workspaceID: workspaceID,
                        location: paired ? .pair(pairingId: pairingID) : .local))
                    configuring = false
                    browsing = true
                }
                .disabled(rootPath.isEmpty || workspaceID.isEmpty || (paired && pairingID.isEmpty))
                .accessibilityIdentifier("trove.library-open")
                Text("Choose a provisioned Library and workspace. Existing pairings are resolved by the Library.")
                    .font(.footnote).foregroundStyle(.secondary)
                if let pickerError { Text(pickerError).foregroundStyle(.red) }
            }
            .disabled(model.transitioning || model.quitting)
            if let library = model.library {
                DisclosureGroup("Browse Library", isExpanded: $browsing) {
                    LibraryDirectory(model: model, presentation: library) { browsing = false }
                }
                LibraryCaptureControls(model: model, presentation: library, capture: library.capture) {
                    browsing = true
                }
                .id(ObjectIdentifier(library))
                LibraryImageActions(model: model, presentation: library)
                LibraryRemuxActions(model: model, presentation: library)
            }
            if let report = model.libraryCloseReport {
                LibraryCloseDetails(report: report)
            }
            if model.libraryImageCloseReport != nil || model.libraryImageCloseError != nil
                || !model.libraryImagePlatformErrors.isEmpty {
                LibraryImageCloseDetails(report: model.libraryImageCloseReport,
                    ownedError: model.libraryImageCloseError,
                    platformErrors: model.libraryImagePlatformErrors)
            }
        }
        .fileImporter(isPresented: $choosingRoot, allowedContentTypes: [.folder], allowsMultipleSelection: false) { result in
            do {
                guard let root = try result.get().first else { return }
                pickedRoot = root
                rootPath = root.path
                pickerError = nil
            } catch { pickerError = String(describing: error) }
        }
    }
}

private struct LibraryImageActions: View {
    @ObservedObject var model: MediaModel
    @ObservedObject var presentation: LibraryPresentation

    var body: some View {
        if let info = model.libraryInfo, model.selectionKind == .image {
            Text(model.libraryImage == nil ? info.representation.libraryLabel : "Image preview and detail")
                .accessibilityIdentifier("trove.library-image-representation")
            if case let .preview(original) = info.representation,
               case let .cas(hash) = original {
                Text("Original CAS \(hash)").font(.caption).textSelection(.enabled)
                    .accessibilityIdentifier("trove.library-preview-original")
            }
            HStack {
                Button("Request 1024px preview") { model.requestLibraryPreview() }
                    .disabled(!presentation.canBrowse || !model.canRequestLibraryPreview)
                    .accessibilityIdentifier("trove.library-preview")
                Button("Open original") { model.openLibraryOriginal() }
                    .disabled(!presentation.canBrowse || !model.canOpenLibraryOriginal)
                    .accessibilityIdentifier("trove.library-original")
            }.buttonStyle(.bordered)
            if model.previewPending {
                ProgressView("Requesting image preview")
                    .accessibilityIdentifier("trove.library-preview-pending")
            }
            Text("The whole-image preview is limited to 1024 pixels. Zoom or pan to request detail for the current view. The original stays unchanged.")
                .font(.footnote).foregroundStyle(.secondary)
        }
    }
}

private struct LibraryRemuxActions: View {
    @ObservedObject var model: MediaModel
    @ObservedObject var presentation: LibraryPresentation

    var body: some View {
        if model.remuxPending || !model.remuxStreams.isEmpty || model.isLibraryRemux || model.remuxError != nil {
            VStack(alignment: .leading, spacing: 8) {
                Text("Remote Remux / MP4").font(.headline)
                if model.remuxPending {
                    ProgressView(model.remuxOutputReceived ? "Opening MP4 renderer" : model.lifecycle)
                        .accessibilityIdentifier("trove.library-remux-pending")
                }
                ForEach(model.remuxStreams, id: \.index) { stream in
                    Toggle(isOn: Binding(get: { model.remuxSelection.contains(stream.index) },
                        set: { model.selectRemuxStream(stream.index, selected: $0) })) {
                        Text("\(stream.index) · \(String(describing: stream.kind)) · \(stream.codec)")
                        Text(facts(stream)).font(.caption).foregroundStyle(.secondary)
                    }
                    .disabled(model.transitioning || model.quitting || !presentation.canBrowse
                        || stream.kind == .other || stream.index > 127
                        || (model.remuxSelection.count >= 8 && !model.remuxSelection.contains(stream.index)))
                    .accessibilityIdentifier("trove.library-remux-track.\(stream.index)")
                }
                if !model.remuxStreams.isEmpty {
                    Text("Choose 1–8 tracks. MP4 copies only the selected tracks; no tracks are selected automatically.")
                        .font(.footnote).foregroundStyle(.secondary)
                    Button("Create and play MP4") { model.submitLibraryRemux() }
                        .disabled(!model.canSubmitLibraryRemux)
                        .accessibilityIdentifier("trove.library-remux-create")
                }
                HStack {
                    Button("Cancel / close media") { model.setOpen(false) }
                        .disabled(!model.canCloseMedia)
                        .accessibilityIdentifier("trove.library-remux-cancel")
                    Button("Open original") { model.openRemuxOriginal() }
                        .disabled(!model.canOpenRemuxOriginal)
                        .accessibilityIdentifier("trove.library-remux-original")
                }.buttonStyle(.bordered)
                if let info = model.libraryInfo, case let .remux(original) = info.representation {
                    Text("Remux · \(info.displayName)")
                        .accessibilityIdentifier("trove.library-remux-representation")
                    if case let .cas(hash) = original {
                        Text("Original CAS \(hash)").font(.caption).textSelection(.enabled)
                            .accessibilityIdentifier("trove.library-remux-lineage")
                    }
                }
            }
        }
    }

    private func facts(_ stream: LibraryVideoStream) -> String {
        var values = ["Time base \(stream.timeBase)"]
        if let width = stream.width, let height = stream.height { values.append("\(width) × \(height)") }
        if let sampleRate = stream.sampleRate { values.append("\(sampleRate) Hz") }
        if let channels = stream.channels { values.append("\(channels) channels") }
        return values.joined(separator: " · ")
    }
}

struct LibraryDirectory: View {
    @ObservedObject var model: MediaModel
    @ObservedObject var presentation: LibraryPresentation
    let selectedMedia: () -> Void

    var body: some View {
        let state = presentation.state
        VStack(alignment: .leading, spacing: 4) {
            Text(state.parentItemId.map { "Folder \($0)" } ?? "Library roots")
                .accessibilityIdentifier("trove.library-directory")
            Text("\(state.entries.count) entries · revision \(state.revision)")
                .font(.caption).accessibilityIdentifier("trove.library-page")
        }
        HStack {
            Button("Roots") { presentation.showDirectory(nil) }
                .buttonStyle(.borderless)
                .accessibilityIdentifier("trove.library-roots")
            Button("Refresh") { presentation.refresh() }
                .buttonStyle(.borderless)
                .accessibilityIdentifier("trove.library-refresh")
            Spacer()
            Button("Next page") { presentation.nextPage() }
                .buttonStyle(.borderless)
                .disabled(!state.hasMore).accessibilityIdentifier("trove.library-next")
        }
        .disabled(!presentation.canBrowse || model.transitioning || model.quitting)
        if state.loading { ProgressView("Loading directory").accessibilityIdentifier("trove.library-loading") }
        if state.closing { Text("Closing Library").accessibilityIdentifier("trove.library-closing") }
        if state.closed { Text("Library closed").accessibilityIdentifier("trove.library-closed") }
        if let error = state.error { Text(String(describing: error)).foregroundStyle(.red) }
        if let error = presentation.operationError {
            Text(error).foregroundStyle(.red).accessibilityIdentifier("trove.library-error")
        }
        LibraryThumbnailStatus(presentation: presentation.thumbnails)
        ForEach(state.entries, id: \.rowIdentity) { entry in
            Button {
                model.chooseLibraryEntry(entry)
                if entry.kind == .file { selectedMedia() }
            } label: {
                HStack {
                    LibraryThumbnailRowView(presentation: presentation.thumbnails, entry: entry)
                    VStack(alignment: .leading) {
                        Text(entry.displayName).lineLimit(2)
                        if let file = entry.file {
                            Text("\(file.size) bytes · \(file.mediaType)").font(.caption).foregroundStyle(.secondary)
                        }
                    }
                }
            }
            .disabled(!presentation.canBrowse || model.transitioning || model.quitting
                || (entry.kind != .folder && (entry.kind != .file || entry.file == nil)))
            .accessibilityIdentifier("trove.library-entry.\(entry.rowIdentity)")
            .background {
                GeometryReader { geometry in
                    Color.clear.preference(key: LibraryThumbnailFramesKey.self,
                        value: [entry.rowIdentity: LibraryThumbnailMeasurement(revision: state.revision,
                            frame: geometry.frame(in: .named(LibraryThumbnailCoordinates.viewport)))])
                }
            }
            if model.canProbeLibraryEntry(entry) {
                Button("Probe tracks for MP4") {
                    model.probeLibraryVideo(entry)
                    selectedMedia()
                }
                .disabled(!presentation.canBrowse || model.transitioning || model.quitting)
                .accessibilityIdentifier("trove.library-remux-probe.\(entry.rowIdentity)")
            }
        }
        Button("Close Library") { model.closeLibrary() }
            .disabled((model.transitioning && !model.previewPending && !model.remuxPending) || model.quitting)
            .accessibilityIdentifier("trove.library-close")
    }
}

private struct LibraryThumbnailStatus: View {
    @ObservedObject var presentation: LibraryThumbnailPresentation
    var body: some View {
        if let error = presentation.operationError {
            Text("Thumbnail: \(error)").font(.footnote).foregroundStyle(.red)
                .accessibilityIdentifier("trove.library-thumbnail-error")
        }
    }
}

private struct LibraryCloseDetails: View {
    let report: LibraryCloseReport
    var body: some View {
        DisclosureGroup("Library close result") {
            Text(result)
                .accessibilityIdentifier("trove.library-close-result")
            if let capture = report.capture { LibraryCaptureCloseDetails(report: capture) }
            Text("Media drained: \(report.mediaDrained.description)")
            Text("Cache closed: \(report.cacheClosed.description)")
            Text("Client locally drained: \(report.clientLocalDrained.description)")
            Text("Client cleanup acknowledged: \(report.clientCleanupAcknowledged.description)")
            Text("Owned host closed: \(report.hostClosed.map { $0.description } ?? "External owner")")
            ForEach(Array(report.cleanupErrors.enumerated()), id: \.offset) { _, error in
                Text(String(describing: error)).foregroundStyle(.red)
            }
        }
    }

    private var result: String {
        if let error = report.firstError ?? report.cleanupErrors.first { return String(describing: error) }
        if let capture = report.capture {
            if capture.firstError != nil || !capture.cleanupErrors.isEmpty { return "Capture closed with errors" }
            if !capture.localDrained { return "Capture drain incomplete" }
        }
        return "Success"
    }
}
