import Foundation
import TroveFfiApple
@testable import Trove

func contractEnvelope(
    revision: UInt64, generation: UInt64, json: String,
    viewRevision: UInt64? = nil, pendingRevision: UInt64 = 0, eventCursor: UInt64 = 0,
    decisionJson: String? = nil
) -> UiSnapshotEnvelope {
    UiSnapshotEnvelope(
        decisionJson: decisionJson, sequence: revision, viewRevision: viewRevision ?? revision,
        pendingRevision: pendingRevision, eventCursor: eventCursor,
        revision: revision, generation: generation, json: json
    )
}

final class ContractEventCursor: @unchecked Sendable {
    private let lock = NSLock()
    private var value: UInt64 = 0

    var current: UInt64 {
        lock.lock()
        defer { lock.unlock() }
        return value
    }

    func next(kind: String, json: String) -> UiFactEvent {
        lock.lock()
        defer { lock.unlock() }
        value += 1
        return UiFactEvent(cursor: value, kind: kind, json: json)
    }
}

func workspaceContractJson(_ snapshot: WorkspaceSnapshot, pending: [PendingHostWork<JSONValue>] = []) throws -> String {
    guard case var .object(fields) = try UiJson.decode(JSONValue.self, from: UiJson.encode(snapshot)) else {
        throw UiError(code: .internal, message: "Workspace must be an object")
    }
    fields["pending_work"] = try UiJson.decode(JSONValue.self, from: UiJson.encode(pending))
    return try UiJson.encode(JSONValue.object(fields))
}

/// The editor fixtures issue no host work. Never acknowledge a fabricated task.
protocol NoHostRequests: UiWorkDriver {
    func snapshot() throws -> UiSnapshotEnvelope
}

extension NoHostRequests {
    func pendingWorkJson() throws -> String { "[]" }
    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition { .wrongSource }
    func acknowledgeWork(task: UiTaskRef) throws -> Bool { false }
    func reconcileWork() async throws -> UiWorkState {
        UiWorkState(snapshot: try snapshot(), unacknowledged: [])
    }
    func completeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult {
        UiWorkResult(disposition: .wrongSource, state: try await reconcileWork())
    }
}

/// Kept in the same critical section as the feature state. Only a successfully
/// committed response changes ownership. A lost return value does not undo it.
struct ContractReceipts {
    let session = UUID().uuidString
    var accepted: [HostTask: JSONValue] = [:]
    var pendingRevision: UInt64 = 0
    var loseNextResponse = false
    var pauseAfterAcceptance: (@Sendable () async -> Void)?
    var lostResponses = 0
    var acknowledgements = 0
    var rejectAcknowledgements = false
    var rejectedAcknowledgements = 0
    var closeOnCompleteAndReconcile = false
    var reconciliations = 0
    var nextId: UInt64 = 1

    mutating func issue<Work: Sendable & Decodable>(_ work: Work, generation: UInt64 = 1) -> PendingHostWork<Work> {
        defer { nextId += 1 }
        return PendingHostWork(sessionId: session, generation: generation, taskId: nextId, work: work)
    }

    func status(_ task: HostTask, outstanding: [HostTask]) -> UiWorkDisposition {
        guard task.sessionId == session else { return .wrongSource }
        if accepted[task] != nil { return .accepted }
        guard let current = outstanding.first(where: { $0.taskId == task.taskId }) else { return .retired }
        return current == task ? .outstanding : .wrongSource
    }
}

protocol ContractOwnerState {
    var revision: UInt64 { get set }
    var receipts: ContractReceipts { get set }
    var outstanding: [HostTask] { get }
}

protocol ReceiptContractDriver: UiWorkDriver {
    associatedtype State: ContractOwnerState
    func withOwner<Result>(_ operation: (inout State) throws -> Result) rethrows -> Result
    func makeSnapshot(s: State) throws -> UiSnapshotEnvelope
    func consume(_ task: HostTask, reply: [String: Any], state: inout State) throws -> Bool
    func publish(_ envelope: UiSnapshotEnvelope)
}

extension ReceiptContractDriver {
    func pendingWorkJson() throws -> String {
        let envelope = try withOwner { try makeSnapshot(s: $0) }
        guard case let .object(fields) = try UiJson.decode(JSONValue.self, from: envelope.json),
              let work = fields["pending_work"] else {
            throw UiError(code: .internal, message: "Missing pending work projection")
        }
        return try UiJson.encode(work)
    }

    private func identity(_ task: UiTaskRef) -> HostTask {
        HostTask(sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
    }

    private func reconciliation(_ state: State) throws -> UiWorkState {
        UiWorkState(
            snapshot: try makeSnapshot(s: state),
            unacknowledged: state.receipts.accepted.keys.sorted { $0.taskId < $1.taskId }.map(\.native)
        )
    }

    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition {
        withOwner { $0.receipts.status(identity(task), outstanding: $0.outstanding) }
    }

    func acknowledgeWork(task: UiTaskRef) throws -> Bool {
        try withOwner {
            if $0.receipts.rejectAcknowledgements {
                $0.receipts.rejectedAcknowledgements += 1
                throw UiError(code: .unavailable, message: "Receipt owner unavailable")
            }
            guard $0.receipts.accepted.removeValue(forKey: identity(task)) != nil else { return false }
            $0.receipts.acknowledgements += 1
            return true
        }
    }

    func reconcileWork() async throws -> UiWorkState {
        try withOwner {
            if $0.receipts.closeOnCompleteAndReconcile {
                throw UiFfiError.Closed
            }
            $0.receipts.reconciliations += 1
            return try reconciliation($0)
        }
    }

    func completeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult {
        let source = identity(task)
        let payload = try UiJson.decode(JSONValue.self, from: replyJson)
        let reply = try JSONSerialization.jsonObject(with: Data(replyJson.utf8)) as? [String: Any] ?? [:]
        var lose = false
        let result: UiWorkResult = try withOwner { state in
            if state.receipts.closeOnCompleteAndReconcile {
                throw UiFfiError.Closed
            }
            var status = state.receipts.status(source, outstanding: state.outstanding)
            switch status {
            case .accepted:
                status = state.receipts.accepted[source] == payload ? .duplicate : .conflict
            case .outstanding:
                var candidate = state
                if try consume(source, reply: reply, state: &candidate) {
                    candidate.receipts.accepted[source] = payload
                    candidate.receipts.pendingRevision += 1
                    candidate.revision += 1
                    if candidate.receipts.loseNextResponse {
                        candidate.receipts.loseNextResponse = false
                        candidate.receipts.lostResponses += 1
                        lose = true
                    }
                    state = candidate
                    status = .accepted
                } else {
                    status = .invalidReply
                }
            default:
                break
            }
            return UiWorkResult(disposition: status, state: try reconciliation(state))
        }
        if result.disposition == .accepted {
            publish(result.state.snapshot)
            if lose {
                let pause = withOwner { $0.receipts.pauseAfterAcceptance }
                await pause?()
                throw UiError(code: .outcomeUnknown, message: "Lost return after acceptance")
            }
        }
        return result
    }
}

actor ContractReturnBarrier {
    private var waiter: CheckedContinuation<Void, Never>?
    private var released = false

    func hold() async {
        guard !released else { return }
        await withCheckedContinuation { waiter = $0 }
    }

    func release() {
        released = true
        waiter?.resume()
        waiter = nil
    }
}
