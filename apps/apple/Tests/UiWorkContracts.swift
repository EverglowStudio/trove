import Foundation
import TroveFfiApple
@testable import Trove

func contractEnvelope(
    instanceId: String = "00000000-0000-7000-8000-000000000001",
    revision: UInt64, generation: UInt64, json: String,
    viewRevision: UInt64? = nil, pendingRevision: UInt64 = 0, eventCursor: UInt64 = 0,
    decisionJson: String? = nil
) -> UiSnapshotEnvelope {
    UiSnapshotEnvelope(
        instanceId: instanceId,
        decisionJson: decisionJson, sequence: revision, revision: revision,
        viewRevision: viewRevision ?? revision,
        pendingRevision: pendingRevision, eventCursor: eventCursor,
        generation: generation, json: json
    )
}

func contractDecisionJson(
    from envelope: UiSnapshotEnvelope,
    admission: String = "applied",
    factsJson: [String] = []
) throws -> String {
    let decision = UiDispatchDecisionWire(
        admission: admission,
        instanceId: envelope.instanceId,
        sequence: envelope.sequence,
        revision: envelope.revision,
        viewRevision: envelope.viewRevision,
        pendingRevision: envelope.pendingRevision,
        eventCursor: envelope.eventCursor,
        factsJson: factsJson
    )
    return try UiJson.encode(decision)
}

final class ContractObservedStream: UiObservedStreamDriver, @unchecked Sendable {
    private let initial: UiSnapshotEnvelope
    private let lock = NSLock()
    private var updateStream: UniFfiStream<UiSnapshotEnvelope>?
    private var factStream: UniFfiStream<UiFactEvent>?

    init(
        initial: UiSnapshotEnvelope,
        updates: UniFfiStream<UiSnapshotEnvelope>,
        facts: UniFfiStream<UiFactEvent>
    ) {
        self.initial = initial
        self.updateStream = updates
        self.factStream = facts
    }

    func initialEnvelope() -> UiSnapshotEnvelope { initial }
    func instanceId() -> String { initial.instanceId }
    func eventCursor() -> UInt64 { initial.eventCursor }

    func updates() throws -> UniFfiStream<UiSnapshotEnvelope> {
        lock.lock()
        defer { lock.unlock() }
        guard let stream = updateStream else {
            throw UiError(code: .failedPrecondition, message: "observed update stream already consumed")
        }
        updateStream = nil
        return stream
    }

    func facts() throws -> UniFfiStream<UiFactEvent> {
        lock.lock()
        defer { lock.unlock() }
        guard let stream = factStream else {
            throw UiError(code: .failedPrecondition, message: "observed fact stream already consumed")
        }
        factStream = nil
        return stream
    }
}

final class ContractObservedRowStream: UiObservedRowStreamDriver, @unchecked Sendable {
    private let initial: UiRowFrame
    private let lock = NSLock()
    private var updateStream: UniFfiStream<UiRowFrame>?

    init(initial: UiRowFrame, updates: UniFfiStream<UiRowFrame>) {
        self.initial = initial
        self.updateStream = updates
    }

    func initialFrame() -> UiRowFrame { initial }
    func instanceId() -> String { initial.snapshot.instanceId }
    func eventCursor() -> UInt64 { initial.snapshot.eventCursor }

    func updates() throws -> UniFfiStream<UiRowFrame> {
        lock.lock()
        defer { lock.unlock() }
        guard let stream = updateStream else {
            throw UiError(code: .failedPrecondition, message: "observed row stream already consumed")
        }
        updateStream = nil
        return stream
    }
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

protocol ContractWorkDriver: AnyObject, Sendable {
    func pendingWorkJson() throws -> String
    func completeWorkJson(task: UiTaskRef, replyJson: String) async throws -> UiWorkResult
    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition
    func reconcileWork() async throws -> UiWorkState
    func acknowledgeWork(task: UiTaskRef) throws -> Bool
}

extension ContractWorkDriver {
    func submit(_ identity: HostTask, json: String) async throws -> UiWorkResult {
        let task = identity.native
        do {
            return try await completeWorkJson(task: task, replyJson: json)
        } catch {
            switch try workDisposition(task: task) {
            case .accepted:
                return UiWorkResult(disposition: .accepted, state: try await reconcileWork())
            case .retired:
                return UiWorkResult(disposition: .retired, state: try await reconcileWork())
            case .outstanding:
                return try await completeWorkJson(task: task, replyJson: json)
            case .busy:
                throw UiError(code: .resourceExhausted, message: "Too many unacknowledged receipts")
            default:
                throw error
            }
        }
    }
}

/// The editor fixtures issue no host work. Never acknowledge a fabricated task.
protocol NoHostRequests: ContractWorkDriver {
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
    let instanceId = UUID().uuidString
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
        return PendingHostWork(instanceId: instanceId, sessionId: session, generation: generation, taskId: nextId, work: work)
    }

    func status(_ task: HostTask, outstanding: [HostTask]) -> UiWorkDisposition {
        guard task.sessionId == session,
              task.instanceId.isEmpty || task.instanceId == instanceId else { return .wrongSource }
        let normalized = HostTask(instanceId: instanceId, sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
        let unattributed = HostTask(instanceId: "", sessionId: task.sessionId, generation: task.generation, taskId: task.taskId)
        if accepted[normalized] != nil || accepted[unattributed] != nil { return .accepted }
        guard let current = outstanding.first(where: { $0.taskId == task.taskId }) else { return .retired }
        return current == normalized ? .outstanding : .wrongSource
    }
}

protocol ContractOwnerState {
    var revision: UInt64 { get set }
    var receipts: ContractReceipts { get set }
    var outstanding: [HostTask] { get }
}

protocol ReceiptContractDriver: ContractWorkDriver {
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

    private func identity(_ task: UiTaskRef, defaultInstanceId: String) -> HostTask {
        HostTask(
            instanceId: task.instanceId.isEmpty ? defaultInstanceId : task.instanceId,
            sessionId: task.sessionId,
            generation: task.generation,
            taskId: task.taskId
        )
    }

    private func reconciliation(_ state: State) throws -> UiWorkState {
        UiWorkState(
            snapshot: try makeSnapshot(s: state),
            unacknowledged: state.receipts.accepted.keys.sorted { $0.taskId < $1.taskId }.map(\.native)
        )
    }

    func workDisposition(task: UiTaskRef) throws -> UiWorkDisposition {
        withOwner { $0.receipts.status(identity(task, defaultInstanceId: $0.receipts.instanceId), outstanding: $0.outstanding) }
    }

    func acknowledgeWork(task: UiTaskRef) throws -> Bool {
        try withOwner {
            if $0.receipts.rejectAcknowledgements {
                $0.receipts.rejectedAcknowledgements += 1
                throw UiError(code: .unavailable, message: "Receipt owner unavailable")
            }
            let key = identity(task, defaultInstanceId: $0.receipts.instanceId)
            let unattributed = HostTask(instanceId: "", sessionId: key.sessionId, generation: key.generation, taskId: key.taskId)
            let removed = $0.receipts.accepted.removeValue(forKey: key) ?? $0.receipts.accepted.removeValue(forKey: unattributed)
            guard removed != nil else { return false }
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
        let payload = try UiJson.decode(JSONValue.self, from: replyJson)
        let reply = try JSONSerialization.jsonObject(with: Data(replyJson.utf8)) as? [String: Any] ?? [:]
        var lose = false
        let result: UiWorkResult = try withOwner { state in
            if state.receipts.closeOnCompleteAndReconcile {
                throw UiFfiError.Closed
            }
            let source = identity(task, defaultInstanceId: state.receipts.instanceId)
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

private struct ContractViewportAnchorWire: Encodable {
    let kind = "set_viewport_anchor"
    let first_visible_row_id: String?
    let visible_row_ids: [String]
    let pixel_offset: Double?
}

func contractReconcileSummaryJson(
    spawnedViewPanes: [String] = [],
    spawnedMediaPanes: [String] = [],
    spawnedInspectorPanes: [String] = [],
    retiredViewPanes: [String] = [],
    retiredMediaPanes: [String] = [],
    retiredInspectorPanes: [String] = [],
    retirementErrors: [String] = []
) throws -> String {
    let summary = PaneReconcileSummary(
        spawnedViewPanes: spawnedViewPanes,
        spawnedMediaPanes: spawnedMediaPanes,
        spawnedInspectorPanes: spawnedInspectorPanes,
        retiredViewPanes: retiredViewPanes,
        retiredMediaPanes: retiredMediaPanes,
        retiredInspectorPanes: retiredInspectorPanes,
        retirementErrors: retirementErrors
    )
    return try UiJson.encode(summary)
}

/// Shared default implementations for in-memory contract test coordinators so test suites
/// only override the domains they actively exercise.
protocol ContractCoordinatorStub: UiCoordinatorDriver {}

extension ContractCoordinatorStub {
    func coordinatorInstanceId() -> String { "00000000-0000-7000-8000-000000000000" }
    func workspaceInstanceId() -> String { "00000000-0000-7000-8000-000000000001" }
    func connectionInstanceId() -> String { "00000000-0000-7000-8000-000000000002" }
    func actionCenterInstanceId() -> String { "00000000-0000-7000-8000-000000000003" }
    func thumbnailsInstanceId() -> String { "00000000-0000-7000-8000-000000000004" }
    func viewPaneInstanceId(paneId: String) throws -> String { "00000000-0000-7000-8000-100000000001" }
    func mediaStageInstanceId(paneId: String) throws -> String { "00000000-0000-7000-8000-200000000001" }
    func inspectorPaneInstanceId(paneId: String) throws -> String { "00000000-0000-7000-8000-300000000001" }

    func snapshotEnvelope() throws -> UiSnapshotEnvelope {
        let ws = (try? UiJson.decode(WorkspaceSnapshot.self, from: try workspaceSnapshotEnvelope().json))
        let conn = (try? UiJson.decode(ConnectionSnapshot.self, from: try connectionSnapshotEnvelope().json))
        var views: [String] = []
        var media: [String] = []
        var inspectors: [String] = []
        if let ws, !ws.closed {
            for tab in ws.tabs.values {
                for pane in tab.root.collectPanes() {
                    if pane.viewState != nil {
                        views.append(pane.paneId)
                        inspectors.append(pane.paneId)
                    } else if pane.mediaState != nil {
                        media.append(pane.paneId)
                    }
                }
            }
        }
        let snap = CoordinatorSnapshot(
            activeTabId: ws?.activeTabId ?? "",
            focusedPaneId: ws?.focusedPaneId,
            activeAudioPaneId: ws?.activeAudioPaneId,
            capabilities: conn?.capabilities ?? Capabilities(localLibrary: true, localManagement: true, remoteMedia: false, remoteManagement: false, searchReady: true),
            activeViewPaneIds: views.sorted(),
            activeMediaPaneIds: media.sorted(),
            activeInspectorPaneIds: inspectors.sorted(),
            closed: ws?.closed ?? false
        )
        return contractEnvelope(instanceId: coordinatorInstanceId(), revision: 1, generation: 1, json: try UiJson.encode(snap))
    }

    func observeCoordinatorStream() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshotEnvelope(),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func recoverWorkspaceStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeWorkspaceStream()
    }
    func recoverConnectionStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeConnectionStream()
    }
    func recoverActionCenterStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeActionCenterStream()
    }
    func recoverThumbnailsStreamFromGap(expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeThumbnailsStream()
    }
    func recoverViewPaneStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeViewPaneStream(paneId: paneId)
    }
    func recoverViewRowsStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedRowStreamDriver {
        try observeViewRowsStream(paneId: paneId)
    }
    func recoverMediaStageStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeMediaStageStream(paneId: paneId)
    }
    func recoverInspectorStreamFromGap(paneId: String, expectedInstanceId: String) throws -> any UiObservedStreamDriver {
        try observeInspectorStream(paneId: paneId)
    }

    func viewSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope {
        throw UiError(code: .notFound, message: "view pane \(paneId) not active")
    }
    func mediaStageSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope {
        throw UiError(code: .notFound, message: "media pane \(paneId) not active")
    }
    func inspectorSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope {
        contractEnvelope(instanceId: try inspectorPaneInstanceId(paneId: paneId), revision: 1, generation: 1, json: try UiJson.encode(InspectorSnapshot()))
    }

    func observeViewPaneStream(paneId: String) throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try viewSnapshotEnvelope(paneId: paneId),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }
    func observeViewRowsStream(paneId: String) throws -> any UiObservedRowStreamDriver {
        let env = try viewSnapshotEnvelope(paneId: paneId)
        return ContractObservedRowStream(
            initial: UiRowFrame(sessionId: env.instanceId, base: nil, snapshot: env, lists: []),
            updates: UniFfiStream(AsyncStream { $0.finish() })
        )
    }
    func observeMediaStageStream(paneId: String) throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try mediaStageSnapshotEnvelope(paneId: paneId),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }
    func observeInspectorStream(paneId: String) throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try inspectorSnapshotEnvelope(paneId: paneId),
            updates: UniFfiStream(AsyncStream { $0.finish() }),
            facts: UniFfiStream(AsyncStream { $0.finish() })
        )
    }

    func dispatchViewJson(paneId: String, intentJson: String) async throws -> String {
        try contractDecisionJson(from: try viewSnapshotEnvelope(paneId: paneId))
    }
    func dispatchViewRowActionInPane(
        paneId: String,
        target: UiRowActionTarget,
        actionKey: String,
        commandId: String,
        payloadJson: String?
    ) async throws -> String {
        try contractDecisionJson(from: try actionCenterSnapshotEnvelope())
    }
    func dispatchMediaStageJson(paneId: String, intentJson: String) async throws -> String {
        try contractDecisionJson(from: try mediaStageSnapshotEnvelope(paneId: paneId))
    }
    func dispatchInspectorJson(paneId: String, intentJson: String) async throws -> String {
        try contractDecisionJson(from: try inspectorSnapshotEnvelope(paneId: paneId))
    }
    func dispatchThumbnailsJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try thumbnailsSnapshotEnvelope())
    }

    func reconcilePanesJson() async throws -> String {
        try contractReconcileSummaryJson()
    }
    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        let ws = try UiJson.decode(WorkspaceSnapshot.self, from: try workspaceSnapshotEnvelope().json)
        let bounds = LayoutRect(x: 0, y: 0, width: width, height: height)
        guard let tab = ws.activeTab else {
            return try UiJson.encode(ComputedLayout(contentBounds: bounds, panes: [:], dividers: [], degradation: .init()))
        }
        let panes = tab.root.collectPanes()
        let eachW = panes.isEmpty ? width : width / Double(panes.count)
        var computed: [String: ComputedPaneLayout] = [:]
        for (idx, pane) in panes.enumerated() {
            let rect = LayoutRect(x: Double(idx) * eachW, y: 0, width: eachW, height: height)
            computed[pane.paneId] = ComputedPaneLayout(paneId: pane.paneId, frame: rect, contentFrame: rect, degradation: .none)
        }
        return try UiJson.encode(ComputedLayout(contentBounds: bounds, panes: computed, dividers: [], degradation: .init()))
    }
    func openBatchViewInPane(paneId: String, runCommandId: String, workIds: [String], batchMemberIds: [String], pendingSyncFileIds: [String]) async throws -> String {
        try contractDecisionJson(from: try viewSnapshotEnvelope(paneId: paneId))
    }
    func openBatchViewJsonInPane(paneId: String, batchContextJson: String) async throws -> String {
        let ctx = try UiJson.decode(BatchViewOpenContext.self, from: batchContextJson)
        return try await openBatchViewInPane(
            paneId: paneId, runCommandId: ctx.runCommandId, workIds: ctx.workIds,
            batchMemberIds: ctx.batchMemberIds, pendingSyncFileIds: ctx.pendingSyncFileIds
        )
    }
    func viewSetViewportAnchor(paneId: String, firstVisibleRowId: String?, visibleRowIds: [String], pixelOffset: Double?) async throws -> String {
        try await dispatchViewJson(
            paneId: paneId,
            intentJson: try UiJson.encode(ContractViewportAnchorWire(
                first_visible_row_id: firstVisibleRowId,
                visible_row_ids: visibleRowIds,
                pixel_offset: pixelOffset
            ))
        )
    }
    func openMediaFromViewJson(tabId: String, viewPaneId: String, targetJson: String) async throws -> String? { nil }
    func activeMediaForPane(paneId: String) -> TroveLibraryMedia? { nil }
    func reportPaneThumbnailRange(paneId: String, visibleStart: UInt32, visibleEnd: UInt32, prefetchPad: UInt32, derivationKindJson: String, pixelTierJson: String) async throws {}

    func workspacePendingWorkJson() throws -> String { "[]" }
    func completeWorkspaceWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        try contractDecisionJson(from: try workspaceSnapshotEnvelope())
    }
    func completeWorkspaceWorkTwoPhaseJson(task: UiTaskRef, replyJson: String) async throws -> String {
        try await completeWorkspaceWorkJson(task: task, replyJson: replyJson)
    }
    func acknowledgeWorkspaceWork(task: UiTaskRef) throws -> Bool { false }
    func workspaceWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition { .wrongSource }
    func reconcileWorkspaceWork() async throws -> UiWorkState {
        UiWorkState(snapshot: try workspaceSnapshotEnvelope(), unacknowledged: [])
    }

    func mediaStagePendingWorkJson(paneId: String) throws -> String { "[]" }
    func completeMediaStageWorkJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String {
        try contractDecisionJson(from: try mediaStageSnapshotEnvelope(paneId: paneId))
    }
    func completeMediaStageWorkTwoPhaseJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String {
        try await completeMediaStageWorkJson(paneId: paneId, task: task, replyJson: replyJson)
    }
    func acknowledgeMediaStageWork(paneId: String, task: UiTaskRef) throws -> Bool { false }
    func mediaStageWorkDisposition(paneId: String, task: UiTaskRef) throws -> UiWorkDisposition { .wrongSource }
    func reconcileMediaStageWork(paneId: String) async throws -> UiWorkState {
        UiWorkState(snapshot: try mediaStageSnapshotEnvelope(paneId: paneId), unacknowledged: [])
    }

    func thumbnailsPendingWorkJson() throws -> String { "[]" }
    func thumbnailsPendingMetaJson() throws -> String { #"{"revision":"0","cursor":"0","entries":[]}"# }
    func thumbnailsPendingUpdatesJson() -> UniFfiStream<String> { UniFfiStream(AsyncStream { $0.finish() }) }
    func completeThumbnailWorkJson(task: UiTaskRef, replyJson: String) async throws -> String {
        try contractDecisionJson(from: try thumbnailsSnapshotEnvelope())
    }
    func acknowledgeThumbnailWork(task: UiTaskRef) throws -> Bool { false }
    func acknowledgeThumbnailBatch(tasks: [UiTaskRef]) throws -> UInt32 {
        var count: UInt32 = 0
        for t in tasks where try acknowledgeThumbnailWork(task: t) { count &+= 1 }
        return count
    }
    func thumbnailsWorkDisposition(task: UiTaskRef) throws -> UiWorkDisposition { .wrongSource }
    func reconcileThumbnailsWork() async throws -> UiWorkState {
        UiWorkState(snapshot: try thumbnailsSnapshotEnvelope(), unacknowledged: [])
    }

    func presentationFitListColumnsJson(requestJson: String) throws -> String {
        let req = try UiJson.decode(PresentationFitColumnsRequest.self, from: requestJson)
        let viewport = max(0, req.budget.viewportWidthPt)
        let available = max(0, viewport - req.budget.leadingReservedPt - req.budget.trailingReservedPt)
        let preferred = req.columns.map { max($0.minWidthPt, req.savedWidths[$0.fieldKey] ?? $0.preferredWidthPt) }
        let totalPref = preferred.reduce(0, +)
        let totalMin = req.columns.map(\.minWidthPt).reduce(0, +)
        let widths: [Double]
        if totalPref <= available || available <= 0 {
            widths = preferred
        } else if available >= totalMin {
            let fraction = totalPref > totalMin ? (available - totalMin) / (totalPref - totalMin) : 0
            widths = zip(req.columns, preferred).map { $0.minWidthPt + ($1 - $0.minWidthPt) * fraction }
        } else {
            let fitted = min(totalPref, max(totalMin, viewport))
            let scale = fitted > 0 ? available / fitted : 0
            let fraction = totalPref > totalMin ? (fitted - totalMin) / (totalPref - totalMin) : 0
            widths = zip(req.columns, preferred).map { ($0.minWidthPt + ($1 - $0.minWidthPt) * fraction) * scale }
        }
        let titleKeys: Set<String> = ["work.title", "file.title", "dir.name", "item.title", "search.title", "title"]
        let visible = zip(req.columns, widths).map { col, w in
            FittedListColumn(
                fieldKey: col.fieldKey,
                label: col.label,
                widthPt: w,
                minWidthPt: col.minWidthPt,
                maxWidthPt: col.maxWidthPt,
                sortable: col.sortable,
                isTitle: titleKeys.contains(col.fieldKey),
                compactPriority: col.compactPriority
            )
        }
        let result = ColumnWidthResult(
            isCompact: viewport < req.budget.compactBreakpointPt,
            showStickyHeader: viewport >= req.budget.compactBreakpointPt,
            viewportWidthPt: viewport,
            availableWidthPt: available,
            minWideWidthPt: totalMin,
            totalFittedWidthPt: widths.reduce(0, +),
            visibleColumns: visible,
            overflowToInspector: []
        )
        return try UiJson.encode(result)
    }

    func presentationFreezeRatingTargetJson(requestJson: String) throws -> String {
        let req = try UiJson.decode(RatingTargetFreezeRequest.self, from: requestJson)
        if req.readOnlyCeiling || !req.canWriteRating || req.ratingLocked {
            throw UiError(code: .permissionDenied, message: "rating writes are disabled")
        }
        guard let ver = req.expectedVersion, !ver.isEmpty else {
            throw UiError(code: .failedPrecondition, message: "missing expected_version for rating write")
        }
        var effectiveInput = req.input
        if case let .stars(stars) = effectiveInput {
            if stars == 0 {
                effectiveInput = .clear
            } else if req.toggleClearOnSameStar, req.previousRating100 == Int64(stars) * 20 {
                effectiveInput = .clear
            }
        }
        let targetRating: Int64?
        let actionKey: String
        switch effectiveInput {
        case .clear:
            targetRating = nil
            actionKey = "work.clearRating"
        case let .stars(stars):
            targetRating = Int64(stars) * 20
            actionKey = "work.rate"
        case let .exact(rating100):
            targetRating = rating100
            actionKey = "work.rate"
        }
        let frozen = FrozenRatingTarget(
            workId: req.workId,
            bindingId: req.bindingId,
            expectedVersion: ver,
            previousRating100: req.previousRating100,
            targetRating100: targetRating,
            workTitle: req.workTitle ?? "this item",
            actionKey: actionKey,
            effectiveInput: effectiveInput,
            activeFilterMayExclude: req.activeFilterMayExclude,
            isNoop: targetRating == req.previousRating100
        )
        return try UiJson.encode(frozen)
    }
}
