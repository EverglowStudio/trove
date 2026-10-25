import Combine
import Foundation
import TroveFfiApple
import UIKit

/// Observes the existing Library's Rust owner. Swift owns only UI calls and credentials' display lifetime.
@MainActor
final class LibraryCapturePresentation: ObservableObject {
    let location: LibraryLocation
    @Published private(set) var configuration: CaptureConfig?
    @Published private(set) var state: CaptureSnapshot?
    @Published private(set) var enabling = false
    @Published private(set) var retiring = false
    @Published private(set) var operationError: Error?
    @Published private(set) var observerErrors: [Error] = []
    @Published private(set) var closeReport: CaptureCloseReport?
    @Published private(set) var ownedCloseError: Error?
    @Published private(set) var connectionExpiresAt: Date?
    @Published private(set) var activeCommand: String?

    private let library: TroveLibrary
    private var session: TroveCaptureSession?
    private var connection: CaptureConnection?
    private var updates: UniFfiStream<CaptureSnapshot>?
    private var reader: Task<Void, Never>?
    private var opening: Task<Void, Never>?
    private var operation: Task<Void, Never>?
    private var expiry: Task<Void, Never>?
    private var closing: Task<CaptureCloseReport?, Error>?
    private var clipboardChange: Int?

    init(library: TroveLibrary, location: LibraryLocation) {
        self.library = library
        self.location = location
    }

    var paired: Bool {
        if case .pair = location { return true }
        return false
    }

    var supportsCapture: Bool { paired }

    var canOperate: Bool { session != nil && !retiring && state?.closed == false && activeCommand == nil }
    var canCopyConnection: Bool { !retiring && connection != nil && (connectionExpiresAt ?? .distantPast) > Date() }

    /// One explicit start per open Library; no retry, replacement ID or alternate Host.
    func enable(configuration: CaptureConfig, managementToken: String?) {
        guard opening == nil, !retiring else { return }
        guard supportsCapture else {
            operationError = CaptureError.Failed(
                firstError: CaptureFailure(kind: .unsupported, errorId: nil), cleanupErrors: [])
            return
        }
        self.configuration = configuration
        enabling = true
        opening = Task { @MainActor in
            defer { self.enabling = false }
            do {
                let session = try await self.library.enableCapture(config: configuration,
                    managementToken: managementToken)
                self.session = session
                self.state = session.snapshot()
                let updates = session.states()
                self.updates = updates
                self.reader = Task { @MainActor [weak self] in
                    do {
                        for try await next in updates {
                            self?.state = next
                            if next.closed { self?.clearConnection() }
                        }
                    } catch is CancellationError where self?.retiring == true {
                        // Explicit stream close cancels a pending next; the owned result is retained separately.
                        self?.clearConnection()
                    } catch {
                        self?.observerErrors.append(error)
                        self?.clearConnection()
                    }
                }
                if self.retiring { session.beginClose(); return }
                let connection = try await session.connection()
                guard !self.retiring, !session.snapshot().closed, self.observerErrors.isEmpty else { return }
                self.connection = connection
                let deadline = Date(timeIntervalSince1970: Double(connection.expiresAtMs) / 1000)
                self.connectionExpiresAt = deadline
                self.expiry = Task { @MainActor [weak self] in
                    // This timer only removes a displayed credential; Rust enforces authorization expiry.
                    do { try await Task.sleep(for: .seconds(max(0, deadline.timeIntervalSinceNow))) }
                    catch { return }
                    self?.clearConnection()
                }
            } catch { self.operationError = error }
        }
    }

    /// The current extension accepts the capture token verbatim, at its fixed loopback endpoint.
    func copyConnectionCode() {
        guard canCopyConnection, let connection, let connectionExpiresAt else { return }
        UIPasteboard.general.setItems([[UIPasteboard.typeAutomatic: connection.captureToken]],
            options: [.localOnly: true, .expirationDate: connectionExpiresAt])
        clipboardChange = UIPasteboard.general.changeCount
    }

    private func clearConnection() {
        expiry?.cancel()
        expiry = nil
        connection = nil
        connectionExpiresAt = nil
        if let clipboardChange, UIPasteboard.general.changeCount == clipboardChange {
            UIPasteboard.general.items = []
        }
        clipboardChange = nil
    }

    func query(captureID: String) {
        guard paired else { return } // The actual Local owner has no query operation.
        perform(captureID: captureID) { session in _ = try await session.query(captureId: captureID) }
    }

    func cancel(captureID: String) {
        perform(captureID: captureID) { session in _ = try await session.cancel(captureId: captureID) }
    }

    private func perform(captureID: String,
                         _ call: @escaping @MainActor (TroveCaptureSession) async throws -> Void) {
        guard canOperate, let session,
              let transfer = session.snapshot().transfers.first(where: { $0.receipt.captureId == captureID }) else { return }
        activeCommand = transfer.commandId
        operationError = nil
        operation = Task { @MainActor in
            defer { self.activeCommand = nil }
            do { try await call(session) }
            catch { self.operationError = error }
            // Query/cancel update the Rust snapshot. Never merge an independent Swift task cache.
            self.state = session.snapshot()
        }
    }

    func readyFile(captureID: String) -> CaptureReadyFile? {
        guard !retiring, let snapshot = session?.snapshot(), !snapshot.closed,
              let remote = snapshot.transfers
            .first(where: { $0.receipt.captureId == captureID })?.remote,
              remote.stage == .settled else { return nil }
        // Rust produces this only after the original command's Wait, Mapping and ItemReady checks.
        return remote.ready
    }

    func beginClose() {
        guard !retiring else { return }
        retiring = true
        clearConnection()
        session?.beginClose()
    }

    /// This retained task owns the observer join even if a caller cancels its await.
    func close() async throws -> CaptureCloseReport? {
        if let closing { return try await closing.value }
        beginClose()
        let task = Task { @MainActor () throws -> CaptureCloseReport? in
            await self.opening?.value
            self.session?.beginClose()
            if let session = self.session {
                do { self.closeReport = try await session.close() }
                catch { self.ownedCloseError = error }
            }
            await self.operation?.value
            do { try await self.updates?.close() }
            catch { self.observerErrors.append(error) }
            await self.reader?.value
            self.state = self.session?.snapshot()
            self.reader = nil
            self.updates = nil
            self.operation = nil
            self.opening = nil
            if let error = self.ownedCloseError { throw error }
            if let report = self.closeReport { try Self.requireDrained(report) }
            if let error = self.observerErrors.first { throw error }
            // A rejected Local enable never started owned work to drain.
            if self.supportsCapture, let error = self.operationError { throw error }
            return self.closeReport
        }
        closing = task
        return try await task.value
    }

    static func requireDrained(_ report: CaptureCloseReport) throws {
        if let first = report.firstError {
            throw CaptureError.Failed(firstError: first, cleanupErrors: report.cleanupErrors)
        }
        if let first = report.cleanupErrors.first {
            throw CaptureError.Failed(firstError: first, cleanupErrors: Array(report.cleanupErrors.dropFirst()))
        }
        guard report.localDrained else { throw LibraryCaptureCloseIssue.incompleteDrain }
    }
}

private enum LibraryCaptureCloseIssue: Error { case incompleteDrain }
