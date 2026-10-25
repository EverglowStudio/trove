import SwiftUI
import TroveFfiApple

struct LibraryCaptureControls: View {
    @ObservedObject var model: MediaModel
    @ObservedObject var presentation: LibraryPresentation
    @ObservedObject var capture: LibraryCapturePresentation
    let revealDirectory: () -> Void
    @State private var expanded = false
    @State private var extensionID = ""
    @State private var managementToken = ""
    @State private var route = "direct"
    @State private var routeID = ""
    @State private var limitMiB = "512"

    private var disabled: Bool { model.transitioning || model.quitting || presentation.retiring }
    private var draft: CaptureConfig? {
        let identity = extensionID.trimmingCharacters(in: .whitespacesAndNewlines)
        guard identity.utf8.count == 32, identity.utf8.allSatisfy({ (97...112).contains($0) }),
              let limit = UInt64(limitMiB), limit > 0, limit <= UInt64(Int64.max) / (1024 * 1024) else { return nil }
        let selection: CaptureRoute
        switch route {
        case "node":
            guard !routeID.isEmpty else { return nil }
            selection = .node(nodeId: routeID)
        case "pool":
            guard !routeID.isEmpty else { return nil }
            selection = .pool(poolId: routeID)
        default: selection = .direct
        }
        return CaptureConfig(parentItemId: presentation.state.parentItemId, route: selection,
            maxFileBytes: limit * 1024 * 1024, extensionOrigin: "chrome-extension://\(identity)", listenPort: 19281)
    }

    var body: some View {
        if capture.supportsCapture {
            pairedControls
        } else {
            Text("Browser Capture is unavailable for Local Libraries in this app because local providers are not configured. Use a paired NAS with separate management authorization.")
                .font(.footnote).foregroundStyle(.secondary)
                .accessibilityIdentifier("trove.capture-local-unavailable")
        }
    }

    private var pairedControls: some View {
        DisclosureGroup("Browser Capture", isExpanded: $expanded) {
            if let configuration = capture.configuration {
                destination(configuration.parentItemId)
                Text("Route: \(String(describing: configuration.route)) · per-file limit \(configuration.maxFileBytes) bytes")
                    .font(.caption)
                Text("This session keeps its selected destination. Close and reopen the Library to change it or start a new session.")
                    .font(.footnote).foregroundStyle(.secondary)
            } else {
                destination(presentation.state.parentItemId)
                Text("Browse to the destination folder before enabling Capture.")
                    .font(.footnote).foregroundStyle(.secondary)
                TextField("Browser Helper extension ID", text: $extensionID)
                    .textInputAutocapitalization(.never).autocorrectionDisabled()
                    .accessibilityIdentifier("trove.capture-extension-id")
                Text("Copy the ID from this browser's extension details. Only that extension can send to this session.")
                    .font(.footnote).foregroundStyle(.secondary)
                Picker("Download route", selection: $route) {
                    Text("Direct").tag("direct")
                    Text("Node").tag("node")
                    Text("Pool").tag("pool")
                }.accessibilityIdentifier("trove.capture-route")
                if route != "direct" {
                    TextField(route == "node" ? "Node ID" : "Pool ID", text: $routeID)
                        .textInputAutocapitalization(.never).autocorrectionDisabled()
                        .accessibilityIdentifier("trove.capture-route-id")
                }
                TextField("Per-file limit (MiB)", text: $limitMiB).keyboardType(.numberPad)
                    .accessibilityIdentifier("trove.capture-limit")
                if capture.paired {
                    SecureField("NAS management authorization", text: $managementToken)
                        .textInputAutocapitalization(.never).autocorrectionDisabled()
                        .accessibilityIdentifier("trove.capture-management-token")
                    Text("Your existing Pair supplies the connection. Enter its separate management authorization for this session.")
                        .font(.footnote).foregroundStyle(.secondary)
                }
                Button("Enable Capture to this folder") {
                    guard !disabled, presentation.canBrowse, let draft else { return }
                    let directory = presentation.library.snapshot()
                    guard !directory.loading, !directory.closing, !directory.closed,
                          directory.parentItemId == draft.parentItemId else { return }
                    let token = capture.paired ? managementToken : nil
                    managementToken = ""
                    capture.enable(configuration: draft, managementToken: token)
                }
                .disabled(disabled || !presentation.canBrowse || draft == nil || (capture.paired && managementToken.isEmpty))
                .accessibilityIdentifier("trove.capture-enable")
            }
            if capture.enabling {
                ProgressView("Connecting Capture").accessibilityIdentifier("trove.capture-connecting")
            }
            if let expires = capture.connectionExpiresAt {
                Button("Copy connection code") { capture.copyConnectionCode() }
                    .disabled(disabled || !capture.canCopyConnection)
                    .accessibilityIdentifier("trove.capture-copy-code")
                Text("Expires \(expires.formatted(date: .omitted, time: .standard)). Paste it into Browser Helper, then Scan, select and Send.")
                    .font(.footnote).accessibilityIdentifier("trove.capture-expiry")
                Text("The browser must reach Trove on this device at 127.0.0.1:19281.")
                    .font(.footnote).foregroundStyle(.secondary)
            }
            if let state = capture.state {
                Text(state.closed ? "Capture closed" : state.accepting ? "Receiving browser handoffs" : "Capture is not accepting handoffs")
                    .accessibilityIdentifier("trove.capture-status")
                if capture.connectionExpiresAt == nil && !capture.enabling && !state.closed {
                    Text("No active connection code. Existing task observations remain below.").font(.footnote)
                }
                if let failure = state.failure { LibraryCaptureErrorDetails(error: failure) }
                ForEach(state.transfers, id: \.receipt.captureId) { transfer in
                    transferRow(transfer)
                }
                if state.evicted > 0 { Text("Older task observations removed from this session: \(state.evicted)").font(.caption) }
                if state.cancelledBeforeDispatch > 0 {
                    Text("Cancelled before dispatch: \(state.cancelledBeforeDispatch)").font(.caption)
                }
            }
            if let error = capture.operationError {
                LibraryCaptureErrorDetails(error: error).accessibilityIdentifier("trove.capture-error")
            }
            ForEach(Array(capture.observerErrors.enumerated()), id: \.offset) { _, error in
                LibraryCaptureErrorDetails(error: error)
            }
            if let report = capture.closeReport { LibraryCaptureCloseDetails(report: report) }
            if let error = capture.ownedCloseError { LibraryCaptureErrorDetails(error: error) }
            Text(capture.paired
                ? "Closing this Library ends local reception and observation. It does not cancel work already running on NAS; use Cancel task explicitly."
                : "Closing this Library seals reception and drains its local Capture work.")
                .font(.footnote).foregroundStyle(.secondary)
        }
        .onDisappear { managementToken = "" }
        .onChange(of: capture.retiring) { retiring in if retiring { managementToken = "" } }
    }

    private func destination(_ parent: String?) -> some View {
        Text("Save to \(capture.paired ? "paired" : "local") Library · \(parent.map { "folder \($0)" } ?? "Library roots")")
            .accessibilityIdentifier("trove.capture-destination")
    }

    @ViewBuilder
    private func transferRow(_ transfer: CaptureTransfer) -> some View {
        VStack(alignment: .leading, spacing: 6) {
            Text("Capture \(transfer.receipt.captureId)").font(.caption).textSelection(.enabled)
            Text("Command \(transfer.commandId)").font(.caption).textSelection(.enabled)
            Text("Handoff: \(String(describing: transfer.receipt.state))")
            if let job = transfer.job {
                Text("Task: \(job.state) · published \(job.publishedFiles) files / \(job.publishedBytes) bytes")
                if let attempt = job.attempt { Text("Attempt \(attempt)").font(.caption) }
                if let failure = job.failureKind { Text("Task failure: \(failure)").foregroundStyle(.red) }
                if let errorID = job.errorId { Text("Error ID: \(errorID)").font(.caption) }
            }
            if let outcome = transfer.outcome {
                switch outcome {
                case let .job(job): Text("Execution settled: \(job.state)")
                case let .failed(error): LibraryCaptureErrorDetails(error: error)
                case .cancelledBeforeDispatch: Text("Cancelled before dispatch")
                case let .unconfirmed(error):
                    Text("Outcome unconfirmed. Query this original task.")
                    LibraryCaptureErrorDetails(error: error)
                case .detached: Text("Observation detached; remote completion is unconfirmed")
                }
            }
            if let remote = transfer.remote {
                Text("Observation: \(String(describing: remote.stage))").font(.caption)
                if let failure = remote.failure { LibraryCaptureErrorDetails(error: failure) }
            }
            if let ready = capture.readyFile(captureID: transfer.receipt.captureId) {
                Text("File Ready · \(ready.size) bytes · \(ready.mediaType)")
                    .accessibilityIdentifier("trove.capture-ready.\(transfer.receipt.captureId)")
                Text("Item \(ready.mapping.itemId)").font(.caption).textSelection(.enabled)
                Button("Show containing folder") {
                    guard let current = capture.readyFile(captureID: transfer.receipt.captureId) else { return }
                    presentation.showDirectory(current.mapping.parentItemId)
                    revealDirectory()
                }
                .disabled(disabled || !presentation.canBrowse)
                .accessibilityIdentifier("trove.capture-show-file.\(transfer.receipt.captureId)")
                if let entry = readyEntry(ready) {
                    Button("Open Ready file") {
                        guard let current = capture.readyFile(captureID: transfer.receipt.captureId),
                              let currentEntry = readyEntry(current), currentEntry == entry else { return }
                        model.chooseLibraryEntry(currentEntry)
                    }
                    .disabled(disabled || !presentation.canBrowse)
                    .accessibilityIdentifier("trove.capture-open-file.\(transfer.receipt.captureId)")
                }
            }
            HStack {
                if capture.paired {
                    Button("Query task") { capture.query(captureID: transfer.receipt.captureId) }
                        .disabled(transfer.sourceId == nil)
                        .accessibilityIdentifier("trove.capture-query.\(transfer.receipt.captureId)")
                }
                Button("Cancel task", role: .destructive) { capture.cancel(captureID: transfer.receipt.captureId) }
                    .disabled(capture.paired ? transfer.sourceId == nil : transfer.job == nil)
                    .accessibilityIdentifier("trove.capture-cancel.\(transfer.receipt.captureId)")
            }
            .buttonStyle(.bordered)
            .disabled(disabled || !capture.canOperate)
            if capture.activeCommand == transfer.commandId { ProgressView("Waiting for this task") }
        }
        .accessibilityIdentifier("trove.capture-task.\(transfer.receipt.captureId)")
    }

    private func readyEntry(_ ready: CaptureReadyFile) -> LibraryEntry? {
        guard presentation.state.parentItemId == ready.mapping.parentItemId else { return nil }
        return presentation.state.entries.first {
            $0.itemId == ready.mapping.itemId && $0.kind == .file
                && $0.entryId == ready.mapping.entryId
                && $0.file?.hash == ready.hash && $0.file?.size == ready.size
        }
    }
}

struct LibraryCaptureErrorDetails: View {
    let error: Error
    var body: some View {
        if let error = error as? CaptureError {
            switch error {
            case let .Failed(firstError, cleanupErrors):
                Text("Capture: \(captureFailureLabel(firstError))").foregroundStyle(.red)
                ForEach(Array(cleanupErrors.enumerated()), id: \.offset) { _, failure in
                    Text("Capture cleanup: \(captureFailureLabel(failure))").foregroundStyle(.red)
                }
            }
        } else { Text(String(describing: error)).foregroundStyle(.red) }
    }
}

struct LibraryCaptureCloseDetails: View {
    let report: CaptureCloseReport
    var body: some View {
        Text("Capture locally drained: \(report.localDrained.description)")
            .accessibilityIdentifier("trove.capture-close-drained")
        if let failure = report.firstError {
            Text("Capture: \(captureFailureLabel(failure))").foregroundStyle(.red)
        }
        ForEach(Array(report.cleanupErrors.enumerated()), id: \.offset) { _, failure in
            Text("Capture cleanup: \(captureFailureLabel(failure))").foregroundStyle(.red)
        }
    }
}

private func captureFailureLabel(_ failure: CaptureFailure) -> String {
    String(describing: failure.kind) + (failure.errorId.map { " · \($0)" } ?? "")
}
