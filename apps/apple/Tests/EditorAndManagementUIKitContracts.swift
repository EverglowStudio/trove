import Foundation
import TroveFfiApple
import UIKit
import XCTest
@testable import Trove

// MARK: - Thread-Safe Helpers & Deterministic Rust-Contract Drivers

private final class P3P4LockedBox<Value>: @unchecked Sendable {
    private let lock = NSLock()
    private var value: Value
    init(_ value: Value) { self.value = value }
    func withLock<R>(_ body: (inout Value) throws -> R) rethrows -> R {
        lock.lock()
        defer { lock.unlock() }
        return try body(&value)
    }
}

private final class P3P4StreamChannel<Element: Sendable>: @unchecked Sendable {
    private let lock = NSLock()
    private var continuations: [UUID: AsyncStream<Element>.Continuation] = [:]

    func stream() -> UniFfiStream<Element> {
        let id = UUID()
        let asyncStream = AsyncStream<Element> { continuation in
            self.lock.lock()
            self.continuations[id] = continuation
            self.lock.unlock()
            continuation.onTermination = { [weak self] _ in
                self?.lock.lock()
                self?.continuations.removeValue(forKey: id)
                self?.lock.unlock()
            }
        }
        return UniFfiStream(asyncStream)
    }

    func yield(_ element: Element) {
        lock.lock()
        let active = Array(continuations.values)
        lock.unlock()
        for c in active { c.yield(element) }
    }

    func finish() {
        lock.lock()
        let active = Array(continuations.values)
        continuations.removeAll()
        lock.unlock()
        for c in active { c.finish() }
    }
}

/// Deterministic `UiViewEditorDriver` enforcing Rust `trove_ui::view_editor` serde schema,
/// live-field sort rejection, source-change impact, explicit `re_randomize`, mount publish permission &
/// diff confirmation gate, OCC conflict resolution, and mount-stripped `save_as`.
private final class ContractViewEditorDriver: UiViewEditorDriver, @unchecked Sendable {
    private let events = ContractEventCursor()
    struct State {
        var revision: UInt64 = 1
        var snapshot: ViewEditorSnapshot
        var dispatchedKinds: [String] = []
        var dispatchedPayloads: [[String: Any]] = []
        var simulatedMountDiff: MountDiffPreview?
        var simulatedPreviewRows: [ViewRow] = []
        var triggerConflictOnSave: ConflictResolution?
        var savedAsCounter: Int = 0
        var closed: Bool = false
    }

    private let box: P3P4LockedBox<State>
    private let stateChannel = P3P4StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = P3P4StreamChannel<UiFactEvent>()

    init(
        initial: ViewEditorSnapshot,
        previewRows: [ViewRow] = [],
        mountDiff: MountDiffPreview? = nil,
        conflictOnSave: ConflictResolution? = nil
    ) {
        self.box = P3P4LockedBox(State(
            snapshot: initial,
            simulatedMountDiff: mountDiff,
            simulatedPreviewRows: previewRows,
            triggerConflictOnSave: conflictOnSave
        ))
    }

    var dispatchedKinds: [String] { box.withLock { $0.dispatchedKinds } }
    var isClosed: Bool { box.withLock { $0.closed } }

    func setConflictOnSave(_ conflict: ConflictResolution?) {
        box.withLock { $0.triggerConflictOnSave = conflict }
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot), eventCursor: events.current)
        }
    }

    func states() -> UniFfiStream<UiSnapshotEnvelope> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""

        var emittedFacts: [UiFactEvent] = []
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            s.dispatchedKinds.append(kind)
            s.dispatchedPayloads.append(obj)

            var snap = s.snapshot
            var draft = snap.draft
            var phase = snap.phase
            var errors = snap.validationErrors
            var impact = snap.sourceChangeImpact
            var mountChanged = snap.mountPlanChanged
            var mountConfirmRequired = snap.mountConfirmationRequired
            var mountConfirmed = snap.mountChangesConfirmed
            var preview = snap.preview
            var lastRerand = snap.lastRerandomizedScope
            var savedAsReceipt: SavedAsReceipt?

            func recomputeOrderTargets(groups: [String], orders: [ScopedOrder]) -> [OrderTargetDescription] {
                orders.enumerated().map { idx, order in
                    let valid = Array(groups.prefix(order.scope.count)) == order.scope
                    let targetGroup = (valid && order.scope.count < groups.count) ? groups[order.scope.count] : nil
                    return OrderTargetDescription(orderIndex: idx, scope: order.scope, sortsGroupField: targetGroup, scopeValid: valid)
                }
            }

            func revalidate() {
                errors.removeAll()
                let fieldsForSource = ViewEditorCatalog.fields(for: draft.source.kind)
                for (idx, order) in draft.query.orders.enumerated() {
                    if Array(draft.query.groups.prefix(order.scope.count)) != order.scope {
                        errors.append("order #\(idx + 1): scope is not a prefix of groups")
                    }
                    if case let .field(fieldKey, _) = order.kind {
                        if let desc = fieldsForSource.first(where: { $0.key == fieldKey }) {
                            if !desc.sortable {
                                errors.append("order #\(idx + 1): field `\(fieldKey)` is live and not sortable")
                            }
                        } else {
                            errors.append("order #\(idx + 1): unregistered field `\(fieldKey)`")
                        }
                    }
                }
                if let pred = draft.query.predicate {
                    for clause in pred.flattenedClauses {
                        if case let .field(fp) = clause {
                            if !fieldsForSource.contains(where: { $0.key == fp.field && $0.filterable }) {
                                errors.append("filter field `\(fp.field)` is unregistered or not filterable")
                            }
                        }
                    }
                }
                if draft.mount?.publish == true && !snap.permissions.canPublishMounts {
                    errors.append("permission denied: cannot publish or modify published directory mounts")
                }
            }

            switch kind {
            case "set_name":
                if let name = obj["name"] as? String {
                    draft = ViewSpec(
                        version: draft.version, name: name, source: draft.source, query: draft.query,
                        presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                    )
                    revalidate()
                }

            case "change_source":
                let srcData = try JSONSerialization.data(withJSONObject: obj["source"] as Any)
                let newSource = try UiJson.decode(ViewSource.self, from: String(decoding: srcData, as: UTF8.self))
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: newSource, query: draft.query,
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                let allowedKeys = Set(ViewEditorCatalog.fields(for: newSource.kind).map(\.key))
                let invalidGroups = draft.query.groups.filter { !allowedKeys.contains($0) }
                let invalidFields = draft.presentation.fields.map(\.key).filter { !allowedKeys.contains($0) }
                impact = SourceChangeImpact(
                    invalidPredicateFields: [],
                    invalidGroups: invalidGroups,
                    invalidOrderIndices: [],
                    invalidPresentationFields: invalidFields,
                    invalidInspectorFields: [],
                    invalidActions: []
                )
                revalidate()

            case "strip_invalid_for_source":
                let allowedKeys = Set(ViewEditorCatalog.fields(for: draft.source.kind).map(\.key))
                let keptGroups = draft.query.groups.filter { allowedKeys.contains($0) }
                let keptFields = draft.presentation.fields.filter { allowedKeys.contains($0.key) }
                let keptOrders = draft.query.orders.filter { order in
                    Array(keptGroups.prefix(order.scope.count)) == order.scope
                }
                draft = ViewSpec(
                    version: draft.version,
                    name: draft.name,
                    source: draft.source,
                    query: AppViewQuery(predicate: draft.query.predicate, groups: keptGroups, orders: keptOrders, groupTz: draft.query.groupTz),
                    presentation: ViewPresentation(layout: draft.presentation.layout, fields: keptFields, inspector: draft.presentation.inspector.filter { allowedKeys.contains($0) }),
                    actions: draft.actions,
                    mount: draft.mount
                )
                impact = SourceChangeImpact()
                revalidate()

            case "add_min_stars_filter":
                let stars = (obj["min_stars"] as? Int) ?? 4
                var clauses = draft.query.predicate?.flattenedClauses ?? []
                clauses.append(.field(FieldPredicate(field: "work.rating100", op: .gte, value: .int(Int64(stars * 20)))))
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: AppPredicate.combining(clauses), groups: draft.query.groups, orders: draft.query.orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "add_unrated_filter":
                var clauses = draft.query.predicate?.flattenedClauses ?? []
                clauses.append(.field(FieldPredicate(field: "work.rating100", op: .missing, value: nil)))
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: AppPredicate.combining(clauses), groups: draft.query.groups, orders: draft.query.orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "add_media_presence_filter":
                let field = obj["field"] as? String ?? "work.hasVideo"
                let req = obj["required"] as? Bool ?? true
                var clauses = draft.query.predicate?.flattenedClauses ?? []
                clauses.append(.field(FieldPredicate(field: field, op: .eq, value: .bool(req))))
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: AppPredicate.combining(clauses), groups: draft.query.groups, orders: draft.query.orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "set_predicate":
                let pred: AppPredicate?
                if let rawPred = obj["predicate"], !(rawPred is NSNull) {
                    let data = try JSONSerialization.data(withJSONObject: rawPred)
                    pred = try UiJson.decode(AppPredicate.self, from: String(decoding: data, as: UTF8.self))
                } else {
                    pred = nil
                }
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: pred, groups: draft.query.groups, orders: draft.query.orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "set_groups":
                let groups = obj["groups"] as? [String] ?? []
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: draft.query.predicate, groups: groups, orders: draft.query.orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "add_order":
                let data = try JSONSerialization.data(withJSONObject: obj["order"] as Any)
                let order = try UiJson.decode(ScopedOrder.self, from: String(decoding: data, as: UTF8.self))
                var orders = draft.query.orders
                orders.append(order)
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: draft.query.predicate, groups: draft.query.groups, orders: orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "reorder_order":
                let fromIdx = obj["from_index"] as? Int ?? 0
                let toIdx = obj["to_index"] as? Int ?? 0
                var orders = draft.query.orders
                if orders.indices.contains(fromIdx), orders.indices.contains(toIdx), fromIdx != toIdx {
                    let moved = orders.remove(at: fromIdx)
                    orders.insert(moved, at: toIdx)
                }
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source,
                    query: AppViewQuery(predicate: draft.query.predicate, groups: draft.query.groups, orders: orders, groupTz: draft.query.groupTz),
                    presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                )
                revalidate()

            case "re_randomize":
                let idx = obj["order_index"] as? Int ?? 0
                var orders = draft.query.orders
                if orders.indices.contains(idx), case .random = orders[idx].kind {
                    let seed = (obj["new_seed"] as? String) ?? "seed-\(s.revision + 100)"
                    lastRerand = orders[idx].scope
                    orders[idx] = ScopedOrder(scope: orders[idx].scope, kind: .random(seed: seed))
                    draft = ViewSpec(
                        version: draft.version, name: draft.name, source: draft.source,
                        query: AppViewQuery(predicate: draft.query.predicate, groups: draft.query.groups, orders: orders, groupTz: draft.query.groupTz),
                        presentation: draft.presentation, actions: draft.actions, mount: draft.mount
                    )
                    preview = ViewPreviewResult(sections: [], rows: s.simulatedPreviewRows, totalRows: UInt64(s.simulatedPreviewRows.count), mountDiff: nil)
                }

            case "set_mount":
                let newMount: ViewMountSpec?
                if let rawMount = obj["mount"], !(rawMount is NSNull) {
                    let data = try JSONSerialization.data(withJSONObject: rawMount)
                    newMount = try UiJson.decode(ViewMountSpec.self, from: String(decoding: data, as: UTF8.self))
                } else {
                    newMount = nil
                }
                draft = ViewSpec(
                    version: draft.version, name: draft.name, source: draft.source, query: draft.query,
                    presentation: draft.presentation, actions: draft.actions, mount: newMount
                )
                mountChanged = true
                mountConfirmRequired = true
                mountConfirmed = false
                preview = nil
                revalidate()

            case "request_preview":
                let diff = mountChanged ? (s.simulatedMountDiff ?? MountDiffPreview(
                    currentDigest: "digest-old",
                    proposedDigest: "digest-new",
                    mountChanged: true,
                    publishChanged: true,
                    addedPaths: ["Published/WorkA.mp4"],
                    removedPaths: ["Old/WorkZ.mp4"],
                    renamedPaths: [RenamedPathPair(fromPath: "A/b.jpg", toPath: "B/b.jpg")],
                    conflicts: [],
                    truncated: false,
                    requiresConfirmation: true
                )) : nil
                preview = ViewPreviewResult(
                    sections: [SectionSnapshot(sectionId: "sec-1", label: "Preview Group", totalItems: UInt64(s.simulatedPreviewRows.count))],
                    rows: s.simulatedPreviewRows,
                    totalRows: UInt64(s.simulatedPreviewRows.count),
                    mountDiff: diff
                )

            case "confirm_mount_changes":
                if let diff = preview?.mountDiff {
                    let expectedProposed = obj["proposed_digest"] as? String
                    if expectedProposed == nil || expectedProposed == diff.proposedDigest {
                        mountConfirmed = true
                        mountConfirmRequired = false
                    }
                }

            case "save":
                if !errors.isEmpty {
                    emittedFacts.append(events.next(
                        kind: "validation_blocked",
                        json: try UiJson.encode(["kind": JSONValue.string("validation_blocked"), "errors": .array(errors.map { .string($0) })])
                    ))
                } else if mountConfirmRequired {
                    emittedFacts.append(events.next(
                        kind: "mount_confirmation_required",
                        json: #"{"kind":"mount_confirmation_required","current_digest":"digest-old","proposed_digest":"digest-new"}"#
                    ))
                } else if let conflict = s.triggerConflictOnSave {
                    phase = .conflict(resolution: conflict)
                } else {
                    phase = .saved
                    mountChanged = false
                    mountConfirmRequired = false
                    let factObj: [String: JSONValue] = [
                        "kind": .string("saved_in_place"),
                        "item_id": .string(snap.originalItemId ?? "view-created-1"),
                        "spec": try UiJson.decode(JSONValue.self, from: try UiJson.encode(draft)),
                        "new_version": .array([.object(["peer_id": .string("1"), "counter": .int(2)])]),
                    ]
                    emittedFacts.append(events.next(kind: "saved_in_place", json: try UiJson.encode(factObj)))
                }

            case "resolve_conflict_rebase_retry":
                s.triggerConflictOnSave = nil
                phase = .saved
                let factObj: [String: JSONValue] = [
                    "kind": .string("saved_in_place"),
                    "item_id": .string(snap.originalItemId ?? "view-rebased-1"),
                    "spec": try UiJson.decode(JSONValue.self, from: try UiJson.encode(draft)),
                    "new_version": .array([.object(["peer_id": .string("1"), "counter": .int(3)])]),
                ]
                emittedFacts.append(events.next(kind: "saved_in_place", json: try UiJson.encode(factObj)))

            case "save_as":
                s.savedAsCounter += 1
                let newName = obj["new_name"] as? String ?? "\(draft.name) Copy"
                // Always strip mount/publish on Save As!
                let stripped = ViewSpec(
                    version: draft.version, name: newName, source: draft.source,
                    query: draft.query, presentation: draft.presentation, actions: draft.actions, mount: nil
                )
                let newRecord = ViewRecord(itemId: "view-saveas-\(s.savedAsCounter)", spec: stripped, enabled: true)
                phase = .saved
                let id = UUID().uuidString
                savedAsReceipt = SavedAsReceipt(commandId: id, record: newRecord)
                let recordJson = try UiJson.encode(newRecord)
                let factJson = #"{"kind":"saved_as_new_view","command_id":"\#(id)","item_id":"\#(newRecord.itemId)","record":\#(recordJson),"open_unpinned_tab":true}"#
                emittedFacts.append(events.next(kind: "saved_as_new_view", json: factJson))

            case "cancel":
                phase = .cancelled
                emittedFacts.append(events.next(kind: "cancelled", json: #"{"kind":"cancelled"}"#))

            default:
                break
            }

            let targets = recomputeOrderTargets(groups: draft.query.groups, orders: draft.query.orders)
            snap = ViewEditorSnapshot(
                originalItemId: snap.originalItemId,
                phase: phase,
                draft: draft,
                dirty: true,
                permissions: snap.permissions,
                validationErrors: errors,
                sourceChangeImpact: impact,
                invalidatedOrderIndices: targets.filter { !$0.scopeValid }.map(\.orderIndex),
                orderTargets: targets,
                mountPlanChanged: mountChanged,
                mountConfirmationRequired: mountConfirmRequired,
                mountChangesConfirmed: mountConfirmed,
                baseVersionDigest: snap.baseVersionDigest ?? "base-ver-1",
                previewProposedMountDigest: preview?.mountDiff?.proposedDigest,
                preview: preview,
                lastRerandomizedScope: lastRerand,
                savedAsReceipt: savedAsReceipt ?? snap.savedAsReceipt
            )
            s.snapshot = snap
            s.revision += 1
            return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(snap), eventCursor: events.current)
        }

        stateChannel.yield(envelope)
        for fact in emittedFacts {
            factChannel.yield(fact)
        }
        return envelope
    }

    func close() async throws -> UiCloseReport {
        box.withLock { $0.closed = true }
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

/// Deterministic `UiManagementDriver` faithfully modeling Rust `SubscriptionOps`, `RouteOps`, and `ActivitySession`.
private final class ContractManagementDriver: UiManagementDriver, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: ManagementSnapshot
        var subscriptionIntents: [(String, [String: Any])] = []
        var routeIntents: [(String, [String: Any])] = []
        var activityIntents: [(String, [String: Any])] = []
        var simulatedBatchByRunId: [String: ViewThisBatchState] = [:]
        var simulatedRecheckedBatch: ViewThisBatchState?
        var simulatedPaidSyncPreview: PaidSyncPreviewState?
        var offPageJobs: [String: JobRowState] = [:]
        var closed: Bool = false
        var pausedJobIds: [String] = []
        var resumedJobIds: [String] = []
        var runNowEnqueueFlags: [(subscriptionId: String, enqueueIfBusy: Bool)] = []
    }

    private let box: P3P4LockedBox<State>
    private let streamId = UUID().uuidString
    private let stateChannel = P3P4StreamChannel<UiRowFrame>()
    private let factChannel = P3P4StreamChannel<UiFactEvent>()

    init(initial: ManagementSnapshot) {
        self.box = P3P4LockedBox(State(snapshot: initial))
    }

    var subscriptionIntentKinds: [String] { box.withLock { $0.subscriptionIntents.map(\.0) } }
    var routeIntentKinds: [String] { box.withLock { $0.routeIntents.map(\.0) } }
    var activityIntentKinds: [String] { box.withLock { $0.activityIntents.map(\.0) } }
    var pausedJobIds: [String] { box.withLock { $0.pausedJobIds } }
    var resumedJobIds: [String] { box.withLock { $0.resumedJobIds } }
    var runNowEnqueueFlags: [(subscriptionId: String, enqueueIfBusy: Bool)] { box.withLock { $0.runNowEnqueueFlags } }
    var isClosed: Bool { box.withLock { $0.closed } }

    func lastSubscriptionIntentPayload(kind: String) -> [String: Any]? {
        box.withLock { $0.subscriptionIntents.last(where: { $0.0 == kind })?.1 }
    }

    func lastRouteIntentPayload(kind: String) -> [String: Any]? {
        box.withLock { $0.routeIntents.last(where: { $0.0 == kind })?.1 }
    }

    func lastActivityIntentPayload(kind: String) -> [String: Any]? {
        box.withLock { $0.activityIntents.last(where: { $0.0 == kind })?.1 }
    }

    func registerOffPageJob(_ job: JobRowState) {
        box.withLock { $0.offPageJobs[job.runCommandId] = job }
    }

    func updateSnapshot(_ transform: (ManagementSnapshot) -> ManagementSnapshot) {
        let env: UiSnapshotEnvelope? = box.withLock { s in
            s.snapshot = transform(s.snapshot)
            s.revision += 1
            return try? contractEnvelope(revision: s.revision, generation: 1, json: UiJson.encode(s.snapshot))
        }
        if let env { emitRows(env) }
    }

    func setBatchState(_ state: ViewThisBatchState, for runCommandId: String) {
        box.withLock { $0.simulatedBatchByRunId[runCommandId] = state }
    }

    func setRecheckedBatch(_ state: ViewThisBatchState) {
        box.withLock { $0.simulatedRecheckedBatch = state }
    }

    func setPaidSyncPreview(_ preview: PaidSyncPreviewState?) {
        box.withLock { $0.simulatedPaidSyncPreview = preview }
    }

    let refreshes = P3P4LockedBox(0)
    let onRefresh = P3P4LockedBox<(@Sendable () async throws -> UiSnapshotEnvelope)?>(nil)

    func refreshSubscriptionClock() async throws -> UiSnapshotEnvelope {
        refreshes.withLock { $0 += 1 }
        if let callback = onRefresh.withLock({ $0 }) { return try await callback() }
        return try snapshot()
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
    }

    func emitRows(_ snapshot: UiSnapshotEnvelope, base: UInt64? = nil, lists: [UiRowBatch] = []) {
        stateChannel.yield(UiRowFrame(sessionId: streamId, base: base, snapshot: snapshot, lists: lists))
    }

    func rowUpdates() -> UniFfiStream<UiRowFrame> { stateChannel.stream() }
    func facts() -> UniFfiStream<UiFactEvent> { factChannel.stream() }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let domain = obj["domain"] as? String ?? ""
        let innerData = try JSONSerialization.data(withJSONObject: obj["intent"] as Any)
        let innerJson = String(decoding: innerData, as: UTF8.self)
        switch domain {
        case "subscriptions": return try await dispatchSubscriptionJson(intentJson: innerJson)
        case "routes": return try await dispatchRouteJson(intentJson: innerJson)
        default: return try await dispatchActivityJson(intentJson: innerJson)
        }
    }

    func dispatchSubscriptionJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            s.subscriptionIntents.append((kind, obj))
            var subs = s.snapshot.subscriptions

            switch kind {
            case "toggle_enabled":
                if let subId = obj["subscription_id"] as? String, let enabled = obj["enabled"] as? Bool {
                    let updatedGroups = subs.groups.map { g -> ProviderGroupState in
                        let updatedEntries = g.entries.map { r -> SubscriptionRowState in
                            guard r.subscriptionId == subId else { return r }
                            let cfg = r.draft.config
                            let newCfg = SubscriptionConfig(
                                enabled: enabled, intervalSecs: cfg.intervalSecs, filters: cfg.filters,
                                routePolicy: cfg.routePolicy, executionNodeId: cfg.executionNodeId,
                                parentItemId: cfg.parentItemId, accountRef: cfg.accountRef, initialWindow: cfg.initialWindow
                            )
                            let newDraft = SubscriptionDraft(
                                kind: r.draft.kind, title: r.draft.title, externalId: r.draft.externalId,
                                sourceProvider: r.draft.sourceProvider, config: newCfg
                            )
                            return SubscriptionRowState(
                                subscriptionId: r.subscriptionId, revision: r.revision + 1, draft: newDraft,
                                nextCheckAtMs: r.nextCheckAtMs, blockedReason: r.blockedReason, effectiveRoute: r.effectiveRoute,
                                activeRunCommandId: r.activeRunCommandId, activeRouteChoice: r.activeRouteChoice,
                                liveProgress: r.liveProgress, runNow: r.runNow, lastSettledRun: r.lastSettledRun,
                                settledQuarantineCount: r.settledQuarantineCount, runHistory: r.runHistory
                            )
                        }
                        return ProviderGroupState(
                            providerId: g.providerId, label: g.label, pluginAvailable: g.pluginAvailable,
                            authorized: g.authorized, unavailableReason: g.unavailableReason,
                            totalSubscriptionCount: g.totalSubscriptionCount, supportsPaidSync: g.supportsPaidSync,
                            providerRouteOverride: g.providerRouteOverride, routeReady: g.routeReady,
                            routeUnavailableReason: g.routeUnavailableReason, accounts: g.accounts,
                            manifestMetadata: g.manifestMetadata, entries: updatedEntries,
                            nextCursor: g.nextCursor, hasMore: g.hasMore, loadingPage: g.loadingPage
                        )
                    }
                    subs = SubscriptionOpsSnapshot(
                        nodeId: subs.nodeId, workspaceId: subs.workspaceId, groups: updatedGroups,
                        paidSyncPreview: subs.paidSyncPreview, lastPaidSyncReceipt: subs.lastPaidSyncReceipt,
                        inFlightPaidSyncApplies: subs.inFlightPaidSyncApplies, loadingGroups: false, lastError: nil, closed: false
                    )
                }

            case "request_paid_sync_preview":
                subs = SubscriptionOpsSnapshot(
                    nodeId: subs.nodeId, workspaceId: subs.workspaceId, groups: subs.groups,
                    paidSyncPreview: s.simulatedPaidSyncPreview, lastPaidSyncReceipt: subs.lastPaidSyncReceipt,
                    inFlightPaidSyncApplies: subs.inFlightPaidSyncApplies, loadingGroups: false, lastError: nil, closed: false
                )

            case "confirm_apply_paid_sync":
                let previewId = obj["preview_id"] as? String ?? ""
                let commandId = obj["command_id"] as? String ?? "cmd-apply"
                let pauseMissing = obj["pause_missing"] as? Bool ?? false
                let receipt = PaidSyncApplyReceiptState(
                    commandId: commandId,
                    previewId: previewId,
                    complete: subs.paidSyncPreview?.complete ?? true,
                    pauseMissing: pauseMissing,
                    duplicate: false,
                    createdCount: subs.paidSyncPreview?.addedCount ?? 1,
                    reusedCount: subs.paidSyncPreview?.existingCount ?? 1,
                    pausedCount: pauseMissing ? (subs.paidSyncPreview?.mayPauseCount ?? 0) : 0,
                    conflictCount: subs.paidSyncPreview?.conflictCount ?? 0,
                    items: [PaidSyncReconcileItemState(targetKey: "creator-1", outcome: .created, subscriptionId: "sub-new-1", reason: nil)]
                )
                subs = SubscriptionOpsSnapshot(
                    nodeId: subs.nodeId, workspaceId: subs.workspaceId, groups: subs.groups,
                    paidSyncPreview: subs.paidSyncPreview, lastPaidSyncReceipt: receipt,
                    inFlightPaidSyncApplies: [], loadingGroups: false, lastError: nil, closed: false
                )

            case "cancel_paid_sync_preview":
                subs = SubscriptionOpsSnapshot(
                    nodeId: subs.nodeId, workspaceId: subs.workspaceId, groups: subs.groups,
                    paidSyncPreview: nil, lastPaidSyncReceipt: subs.lastPaidSyncReceipt,
                    inFlightPaidSyncApplies: [], loadingGroups: false, lastError: nil, closed: false
                )

            default:
                break
            }

            s.snapshot = ManagementSnapshot(
                nodeId: s.snapshot.nodeId, workspaceId: s.snapshot.workspaceId,
                subscriptions: subs, routes: s.snapshot.routes, activity: s.snapshot.activity, closed: s.snapshot.closed
            )
            s.revision += 1
            return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        emitRows(envelope)
        return envelope
    }

    func dispatchRouteJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            s.routeIntents.append((kind, obj))
            var routes = s.snapshot.routes

            switch kind {
            case "subscribe_route_feed":
                let subId = obj["subscription_id"] as? String ?? "feed-1"
                // STRICT C04: NEVER store or echo `url` in catalog state — emit ONLY masked label!
                var feeds = routes.catalog.subscriptions
                feeds.append(RouteSubscriptionDisplay(
                    subscriptionId: subId,
                    maskedLabel: "subscription:\(subId) (url hidden)",
                    nodeCount: 2,
                    refreshPending: false,
                    lastRefreshedAtMs: 1_700_000_000_000,
                    lastError: nil
                ))
                let cat = RouteCatalogSnapshot(
                    generation: routes.catalog.generation + 1,
                    directEnabled: routes.catalog.directEnabled,
                    activeLeases: routes.catalog.activeLeases,
                    queuedLeases: routes.catalog.queuedLeases,
                    closed: routes.catalog.closed,
                    candidatePending: false,
                    failure: nil,
                    subscriptions: feeds,
                    nodes: routes.catalog.nodes,
                    pools: routes.catalog.pools
                )
                routes = RouteOpsSnapshot(
                    nodeId: routes.nodeId, catalog: cat, providerOverrides: routes.providerOverrides,
                    frozenActiveRoutes: routes.frozenActiveRoutes, refreshingSubscriptions: routes.refreshingSubscriptions,
                    loading: false, lastError: nil, closed: false
                )

            case "refresh_route_feed":
                if let subId = obj["subscription_id"] as? String {
                    var refreshing = Set(routes.refreshingSubscriptions)
                    refreshing.insert(subId)
                    let updatedSubs = routes.catalog.subscriptions.map { sub in
                        sub.subscriptionId == subId
                            ? RouteSubscriptionDisplay(
                                subscriptionId: sub.subscriptionId, maskedLabel: sub.maskedLabel,
                                nodeCount: sub.nodeCount, refreshPending: true,
                                lastRefreshedAtMs: sub.lastRefreshedAtMs, lastError: sub.lastError
                            )
                            : sub
                    }
                    let cat = RouteCatalogSnapshot(
                        generation: routes.catalog.generation, directEnabled: routes.catalog.directEnabled,
                        activeLeases: routes.catalog.activeLeases, queuedLeases: routes.catalog.queuedLeases,
                        closed: routes.catalog.closed, candidatePending: true, failure: routes.catalog.failure,
                        subscriptions: updatedSubs, nodes: routes.catalog.nodes, pools: routes.catalog.pools
                    )
                    routes = RouteOpsSnapshot(
                        nodeId: routes.nodeId, catalog: cat, providerOverrides: routes.providerOverrides,
                        frozenActiveRoutes: routes.frozenActiveRoutes, refreshingSubscriptions: Array(refreshing),
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "enable_route_node":
                if let nodeId = obj["node_id"] as? String, let enabled = obj["enabled"] as? Bool {
                    let updatedNodes = routes.catalog.nodes.map { n in
                        n.id == nodeId ? RouteNodeDisplay(id: n.id, name: n.name, enabled: enabled, subscriptionId: n.subscriptionId) : n
                    }
                    let cat = RouteCatalogSnapshot(
                        generation: routes.catalog.generation + 1, directEnabled: routes.catalog.directEnabled,
                        activeLeases: routes.catalog.activeLeases, queuedLeases: routes.catalog.queuedLeases,
                        closed: routes.catalog.closed, candidatePending: routes.catalog.candidatePending,
                        failure: routes.catalog.failure, subscriptions: routes.catalog.subscriptions,
                        nodes: updatedNodes, pools: routes.catalog.pools
                    )
                    routes = RouteOpsSnapshot(
                        nodeId: routes.nodeId, catalog: cat, providerOverrides: routes.providerOverrides,
                        frozenActiveRoutes: routes.frozenActiveRoutes, refreshingSubscriptions: routes.refreshingSubscriptions,
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "set_provider_override":
                if let providerId = obj["provider_id"] as? String,
                   let routeRaw = obj["route"],
                   let routeData = try? JSONSerialization.data(withJSONObject: routeRaw),
                   let choice = try? UiJson.decode(RouteChoiceValue.self, from: String(decoding: routeData, as: UTF8.self))
                {
                    var overrides = routes.providerOverrides
                    if choice == .inherit {
                        overrides.removeValue(forKey: providerId)
                    } else {
                        overrides[providerId] = choice
                    }
                    // Frozen run routes remain STRICTLY UNTOUCHED!
                    routes = RouteOpsSnapshot(
                        nodeId: routes.nodeId, catalog: routes.catalog, providerOverrides: overrides,
                        frozenActiveRoutes: routes.frozenActiveRoutes,
                        refreshingSubscriptions: routes.refreshingSubscriptions,
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "clear_provider_override":
                if let providerId = obj["provider_id"] as? String {
                    var overrides = routes.providerOverrides
                    overrides.removeValue(forKey: providerId)
                    routes = RouteOpsSnapshot(
                        nodeId: routes.nodeId, catalog: routes.catalog, providerOverrides: overrides,
                        frozenActiveRoutes: routes.frozenActiveRoutes,
                        refreshingSubscriptions: routes.refreshingSubscriptions,
                        loading: false, lastError: nil, closed: false
                    )
                }

            default:
                break
            }

            s.snapshot = ManagementSnapshot(
                nodeId: s.snapshot.nodeId, workspaceId: s.snapshot.workspaceId,
                subscriptions: s.snapshot.subscriptions, routes: routes, activity: s.snapshot.activity, closed: s.snapshot.closed
            )
            s.revision += 1
            return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        emitRows(envelope)
        return envelope
    }

    func dispatchActivityJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            s.activityIntents.append((kind, obj))
            var act = s.snapshot.activity

            switch kind {
            case "focus_or_load_job":
                if let runId = obj["run_command_id"] as? String {
                    var jobs = act.jobs
                    if let idx = jobs.firstIndex(where: { $0.runCommandId == runId }) {
                        let j = jobs[idx]
                        jobs[idx] = JobRowState(
                            runCommandId: j.runCommandId, namespace: j.namespace, workspaceId: j.workspaceId,
                            nodeId: j.nodeId, name: j.name, providerId: j.providerId, durableRevision: j.durableRevision,
                            progress: j.progress, expanded: true, targets: j.targets,
                            nextTargetCursor: j.nextTargetCursor, hasMoreTargets: j.hasMoreTargets,
                            supportsPause: j.supportsPause, supportsResume: j.supportsResume,
                            supportsCancel: j.supportsCancel, supportsRetry: j.supportsRetry, errorId: j.errorId
                        )
                    } else if let offPage = s.offPageJobs[runId] {
                        let expandedJob = JobRowState(
                            runCommandId: offPage.runCommandId, namespace: offPage.namespace, workspaceId: offPage.workspaceId,
                            nodeId: offPage.nodeId, name: offPage.name, providerId: offPage.providerId,
                            durableRevision: offPage.durableRevision, progress: offPage.progress, expanded: true,
                            targets: offPage.targets, nextTargetCursor: offPage.nextTargetCursor,
                            hasMoreTargets: offPage.hasMoreTargets, supportsPause: offPage.supportsPause,
                            supportsResume: offPage.supportsResume, supportsCancel: offPage.supportsCancel,
                            supportsRetry: offPage.supportsRetry, errorId: offPage.errorId
                        )
                        jobs.insert(expandedJob, at: 0)
                    }
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        focusedRunCommandId: runId, viewThisBatch: act.viewThisBatch,
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "set_job_expanded":
                if let runId = obj["run_command_id"] as? String, let expanded = obj["expanded"] as? Bool {
                    let jobs = act.jobs.map { j in
                        j.runCommandId == runId
                            ? JobRowState(
                                runCommandId: j.runCommandId, namespace: j.namespace, workspaceId: j.workspaceId,
                                nodeId: j.nodeId, name: j.name, providerId: j.providerId, durableRevision: j.durableRevision,
                                progress: j.progress, expanded: expanded, targets: j.targets,
                                nextTargetCursor: j.nextTargetCursor, hasMoreTargets: j.hasMoreTargets,
                                supportsPause: j.supportsPause, supportsResume: j.supportsResume,
                                supportsCancel: j.supportsCancel, supportsRetry: j.supportsRetry, errorId: j.errorId
                            )
                            : j
                    }
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        viewThisBatch: act.viewThisBatch, loading: false, lastError: nil, closed: false
                    )
                }

            case "open_view_this_batch":
                if let runId = obj["run_command_id"] as? String, let batch = s.simulatedBatchByRunId[runId] {
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: act.jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        viewThisBatch: batch, loading: false, lastError: nil, closed: false
                    )
                }

            case "recheck_batch_local_visibility":
                if let rechecked = s.simulatedRecheckedBatch {
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: act.jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        viewThisBatch: rechecked, loading: false, lastError: nil, closed: false
                    )
                }

            case "pause_job":
                if let runId = obj["run_command_id"] as? String {
                    s.pausedJobIds.append(runId)
                    let jobs = act.jobs.map { j -> JobRowState in
                        guard j.runCommandId == runId else { return j }
                        let p = j.progress
                        let nextProg = JobProgressView(
                            state: .paused, phase: p.phase, completed: p.completed, total: p.total,
                            totalKind: p.totalKind, displayPercent: p.displayPercent,
                            bytesRetried: p.bytesRetried, ratePerSec: nil, etaSeconds: nil,
                            etaBasis: p.etaBasis, waitingReason: .paused, observationStale: p.observationStale,
                            targetsKnown: p.targetsKnown, targetsDone: p.targetsDone, targetsFinal: p.targetsFinal,
                            stageMeters: p.stageMeters
                        )
                        return JobRowState(
                            runCommandId: j.runCommandId, namespace: j.namespace, workspaceId: j.workspaceId,
                            nodeId: j.nodeId, name: j.name, providerId: j.providerId, durableRevision: (j.durableRevision ?? 0) + 1,
                            progress: nextProg, expanded: j.expanded, targets: j.targets,
                            nextTargetCursor: j.nextTargetCursor, hasMoreTargets: j.hasMoreTargets,
                            supportsPause: j.supportsPause, supportsResume: j.supportsResume,
                            supportsCancel: j.supportsCancel, supportsRetry: j.supportsRetry, errorId: j.errorId
                        )
                    }
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        focusedRunCommandId: act.focusedRunCommandId, viewThisBatch: act.viewThisBatch,
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "resume_job":
                if let runId = obj["run_command_id"] as? String {
                    s.resumedJobIds.append(runId)
                    let jobs = act.jobs.map { j -> JobRowState in
                        guard j.runCommandId == runId else { return j }
                        let p = j.progress
                        let nextProg = JobProgressView(
                            state: .running, phase: p.phase, completed: p.completed, total: p.total,
                            totalKind: p.totalKind, displayPercent: p.displayPercent,
                            bytesRetried: p.bytesRetried, ratePerSec: p.ratePerSec, etaSeconds: p.etaSeconds,
                            etaBasis: p.etaBasis, waitingReason: .none, observationStale: false,
                            targetsKnown: p.targetsKnown, targetsDone: p.targetsDone, targetsFinal: p.targetsFinal,
                            stageMeters: p.stageMeters
                        )
                        return JobRowState(
                            runCommandId: j.runCommandId, namespace: j.namespace, workspaceId: j.workspaceId,
                            nodeId: j.nodeId, name: j.name, providerId: j.providerId, durableRevision: (j.durableRevision ?? 0) + 1,
                            progress: nextProg, expanded: j.expanded, targets: j.targets,
                            nextTargetCursor: j.nextTargetCursor, hasMoreTargets: j.hasMoreTargets,
                            supportsPause: j.supportsPause, supportsResume: j.supportsResume,
                            supportsCancel: j.supportsCancel, supportsRetry: j.supportsRetry, errorId: j.errorId
                        )
                    }
                    act = ActivitySnapshot(
                        nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: jobs, nextCursor: act.nextCursor,
                        hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                        focusedRunCommandId: act.focusedRunCommandId, viewThisBatch: act.viewThisBatch,
                        loading: false, lastError: nil, closed: false
                    )
                }

            case "close_view_this_batch":
                act = ActivitySnapshot(
                    nodeId: act.nodeId, workspaceId: act.workspaceId, jobs: act.jobs, nextCursor: act.nextCursor,
                    hasMore: act.hasMore, badge: act.badge, activeObservationCounts: act.activeObservationCounts,
                    viewThisBatch: nil, loading: false, lastError: nil, closed: false
                )

            default:
                break
            }

            s.snapshot = ManagementSnapshot(
                nodeId: s.snapshot.nodeId, workspaceId: s.snapshot.workspaceId,
                subscriptions: s.snapshot.subscriptions, routes: s.snapshot.routes, activity: act, closed: s.snapshot.closed
            )
            s.revision += 1
            return contractEnvelope(revision: s.revision, generation: 1, json: try UiJson.encode(s.snapshot))
        }
        emitRows(envelope)
        return envelope
    }

    func runSubscriptionNow(
        requestId: String,
        subscriptionId: String,
        expectedRevision: UInt64,
        enqueueIfBusy: Bool
    ) async throws -> UiSnapshotEnvelope {
        box.withLock { $0.runNowEnqueueFlags.append((subscriptionId, enqueueIfBusy)) }
        let json = try UiJson.encode(SubscriptionOpsIntent.runNow(
            requestId: requestId,
            subscriptionId: subscriptionId,
            expectedRevision: expectedRevision,
            deferExecution: enqueueIfBusy
        ))
        return try await dispatchSubscriptionJson(intentJson: json)
    }

    func close() async throws -> UiCloseReport {
        box.withLock { $0.closed = true }
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

/// Minimal deterministic workspace/app shell drivers for P3 & P4 host integration contracts.
private final class P3P4WorkspaceDriver: NoHostRequests, @unchecked Sendable {
    struct State {
        var revision: UInt64 = 1
        var snapshot: WorkspaceSnapshot
    }

    let instanceId = UUID().uuidString
    private let box: P3P4LockedBox<State>
    private let stateChannel = P3P4StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = P3P4StreamChannel<UiFactEvent>()

    init(initial: WorkspaceSnapshot) {
        self.box = P3P4LockedBox(State(snapshot: initial))
    }

    var currentSnapshot: WorkspaceSnapshot { box.withLock { $0.snapshot } }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try workspaceContractJson(s.snapshot))
        }
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: stateChannel.stream(),
            facts: factChannel.stream()
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope {
        let obj = try JSONSerialization.jsonObject(with: Data(intentJson.utf8)) as? [String: Any] ?? [:]
        let kind = obj["kind"] as? String ?? ""
        let envelope: UiSnapshotEnvelope = try box.withLock { s in
            var ws = s.snapshot
            var tabs = ws.tabs
            var activeTabId = ws.activeTabId
            var activeFixed = ws.activeFixedEntry
            var unpinned = ws.unpinnedTabs
            var fixedBottom = ws.fixedBottom

            switch kind {
            case "select_tab":
                if let tabId = obj["tab_id"] as? String, tabs[tabId] != nil {
                    activeTabId = tabId
                    activeFixed = nil
                }
            case "select_fixed_bottom":
                if let raw = obj["entry"] as? String {
                    activeFixed = FixedBottomEntryKind(rawValue: raw)
                }
            case "add_view_tab":
                if let tabId = obj["tab_id"] as? String,
                   let viewId = obj["view_id"] as? String,
                   let title = obj["title"] as? String
                {
                    let pane = Pane(
                        paneId: "pane-\(tabId)",
                        kind: .view(ViewPaneState(
                            sessionId: "session-\(tabId)",
                            context: ViewPaneContext(viewId: viewId)
                        ))
                    )
                    tabs[tabId] = WorkspaceTab(
                        tabId: tabId, title: title, pinState: .unpinned,
                        kind: .independent(viewId: viewId), root: .leaf(pane)
                    )
                    unpinned.append(tabId)
                    if (obj["select"] as? Bool) ?? true {
                        activeTabId = tabId
                        activeFixed = nil
                    }
                }
            case "update_jobs_badge":
                if let badgeRaw = obj["badge"],
                   let data = try? JSONSerialization.data(withJSONObject: badgeRaw),
                   let badge = try? UiJson.decode(JobsBadge.self, from: String(decoding: data, as: UTF8.self))
                {
                    fixedBottom = [
                        FixedBottomEntry(kind: .routes, title: "Routes", jobsBadge: nil),
                        FixedBottomEntry(kind: .jobs, title: "Jobs", jobsBadge: badge),
                    ]
                }
            default:
                break
            }

            ws = WorkspaceSnapshot(
                workspaceId: ws.workspaceId, activeTabId: activeTabId, activeFixedEntry: activeFixed,
                focusedPaneId: ws.focusedPaneId, activeAudioPaneId: ws.activeAudioPaneId,
                iconOnlyTabs: ws.iconOnlyTabs, normalTabs: ws.normalTabs, unpinnedTabs: unpinned,
                fixedBottom: fixedBottom, tabs: tabs, closed: ws.closed
            )
            s.snapshot = ws
            s.revision += 1
            return contractEnvelope(instanceId: instanceId, revision: s.revision, generation: 1, json: try workspaceContractJson(ws))
        }
        stateChannel.yield(envelope)
        return envelope
    }

    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        let ws = box.withLock { $0.snapshot }
        let bounds = LayoutRect(x: 0, y: 0, width: width, height: height)
        guard let tab = ws.activeTab else {
            return try UiJson.encode(ComputedLayout(contentBounds: bounds, panes: [:], dividers: [], degradation: .init()))
        }
        let panes = tab.root.collectPanes()
        let eachW = panes.isEmpty ? width : width / Double(panes.count)
        var computed: [String: ComputedPaneLayout] = [:]
        for (idx, pane) in panes.enumerated() {
            let rect = LayoutRect(x: Double(idx) * eachW, y: 0, width: eachW, height: height)
            computed[pane.paneId] = ComputedPaneLayout(
                paneId: pane.paneId,
                frame: rect,
                contentFrame: rect,
                degradation: .none
            )
        }
        return try UiJson.encode(ComputedLayout(contentBounds: bounds, panes: computed, dividers: [], degradation: .init()))
    }

    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class P3P4ConnectionDriver: @unchecked Sendable {
    let instanceId = UUID().uuidString
    private let box: P3P4LockedBox<(UInt64, ConnectionSnapshot)>
    private let stateChannel = P3P4StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = P3P4StreamChannel<UiFactEvent>()

    init(initial: ConnectionSnapshot = .init()) {
        self.box = P3P4LockedBox((1, initial))
    }

    func push(_ snapshot: ConnectionSnapshot) {
        let env: UiSnapshotEnvelope? = box.withLock { state in
            state.0 += 1
            state.1 = snapshot
            return try? contractEnvelope(instanceId: instanceId, revision: state.0, generation: 1, json: UiJson.encode(snapshot))
        }
        if let env { stateChannel.yield(env) }
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { contractEnvelope(instanceId: instanceId, revision: $0.0, generation: 1, json: try UiJson.encode($0.1)) }
    }

    func observe() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try snapshot(),
            updates: stateChannel.stream(),
            facts: factChannel.stream()
        )
    }

    func dispatchJson(intentJson: String) async throws -> UiSnapshotEnvelope { try snapshot() }
    func close() async throws -> UiCloseReport {
        stateChannel.finish()
        factChannel.finish()
        return UiCloseReport(clean: true, errors: [])
    }
}

private final class P3P4PaneView: @unchecked Sendable {
    let instanceId = UUID().uuidString
    let sessionId: String
    private let box: P3P4LockedBox<(UInt64, ViewSnapshot)>
    private let rowChannel = P3P4StreamChannel<UiRowFrame>()
    private let stateChannel = P3P4StreamChannel<UiSnapshotEnvelope>()
    private let factChannel = P3P4StreamChannel<UiFactEvent>()

    init(sessionId: String, viewId: String, customSnapshot: ViewSnapshot? = nil) {
        self.sessionId = sessionId
        let initial = customSnapshot ?? ViewSnapshot(
            sessionId: sessionId,
            viewId: viewId,
            title: viewId,
            sourceKind: .works,
            generation: 1,
            revision: 1,
            phase: .ready,
            capabilities: ViewCapabilities(canSearch: true, canRate: true, canEditView: true, canRerandomize: false, supportedLayouts: [.list, .gallery]),
            layout: .list
        )
        self.box = P3P4LockedBox((1, initial))
    }

    func snapshot() throws -> UiSnapshotEnvelope {
        try box.withLock { s in
            contractEnvelope(instanceId: instanceId, revision: s.0, generation: s.1.generation, json: try UiJson.encode(s.1))
        }
    }

    func update(to next: ViewSnapshot) throws -> UiSnapshotEnvelope {
        let env: UiSnapshotEnvelope = try box.withLock { s in
            s.0 += 1
            s.1 = next
            return contractEnvelope(instanceId: instanceId, revision: s.0, generation: next.generation, json: try UiJson.encode(next))
        }
        stateChannel.yield(env)
        rowChannel.yield(UiRowFrame(sessionId: sessionId, base: nil, snapshot: env, lists: []))
        return env
    }

    func observePane() throws -> any UiObservedStreamDriver {
        ContractObservedStream(initial: try snapshot(), updates: stateChannel.stream(), facts: factChannel.stream())
    }

    func observeRows() throws -> any UiObservedRowStreamDriver {
        let env = try snapshot()
        return ContractObservedRowStream(
            initial: UiRowFrame(sessionId: sessionId, base: nil, snapshot: env, lists: []),
            updates: rowChannel.stream()
        )
    }

    func close() {
        rowChannel.finish()
        stateChannel.finish()
        factChannel.finish()
    }
}

private final class P3P4CoordinatorDriver: ContractCoordinatorStub, @unchecked Sendable {
    let workspace: P3P4WorkspaceDriver
    let connection: P3P4ConnectionDriver
    let customViews: P3P4LockedBox<[String: ViewSnapshot]>
    let openedBatchViews: P3P4LockedBox<[(sessionId: String, runCommandId: String, workIds: [String])]>
    let openedBatchContexts: P3P4LockedBox<[(sessionId: String, context: BatchViewOpenContext)]>
    private let actionInstanceId = UUID().uuidString
    private let thumbInstanceId = UUID().uuidString
    private let viewsByPane = P3P4LockedBox<[String: P3P4PaneView]>([:])
    private let inspectorInstanceByPane = P3P4LockedBox<[String: String]>([:])
    private let mediaByPane = P3P4LockedBox<[String: ContractMediaStageDriver]>([:])

    init(
        workspace: P3P4WorkspaceDriver,
        connection: P3P4ConnectionDriver,
        customViews: P3P4LockedBox<[String: ViewSnapshot]>,
        openedBatchViews: P3P4LockedBox<[(sessionId: String, runCommandId: String, workIds: [String])]>,
        openedBatchContexts: P3P4LockedBox<[(sessionId: String, context: BatchViewOpenContext)]>
    ) {
        self.workspace = workspace
        self.connection = connection
        self.customViews = customViews
        self.openedBatchViews = openedBatchViews
        self.openedBatchContexts = openedBatchContexts
    }

    private func ensureViewPane(_ paneId: String) -> P3P4PaneView {
        if let existing = viewsByPane.withLock({ $0[paneId] }) { return existing }
        let ws = workspace.currentSnapshot
        let pane = ws.tabs.values.flatMap { $0.root.collectPanes() }.first { $0.paneId == paneId }
        let sessionId = pane?.viewState?.sessionId ?? "session-\(paneId)"
        let viewId = pane?.viewState?.context.viewId ?? "recent_imports"
        let custom = viewId.hasPrefix("batch:") ? nil : customViews.withLock { $0[sessionId] ?? $0[viewId] }
        let created = P3P4PaneView(sessionId: sessionId, viewId: viewId, customSnapshot: custom)
        viewsByPane.withLock { $0[paneId] = created }
        return created
    }

    private func ensureMediaPane(_ paneId: String) -> ContractMediaStageDriver {
        mediaByPane.withLock { map in
            if let existing = map[paneId] { return existing }
            let created = makeContractMediaStageDriver(paneId: paneId)
            map[paneId] = created
            return created
        }
    }

    func workspaceInstanceId() -> String { workspace.instanceId }
    func connectionInstanceId() -> String { connection.instanceId }
    func actionCenterInstanceId() -> String { actionInstanceId }
    func thumbnailsInstanceId() -> String { thumbInstanceId }
    func viewPaneInstanceId(paneId: String) throws -> String { ensureViewPane(paneId).instanceId }
    func mediaStageInstanceId(paneId: String) throws -> String { ensureMediaPane(paneId).instanceId }
    func inspectorPaneInstanceId(paneId: String) throws -> String {
        inspectorInstanceByPane.withLock { map in
            if let id = map[paneId] { return id }
            let id = UUID().uuidString
            map[paneId] = id
            return id
        }
    }

    func workspaceSnapshotEnvelope() throws -> UiSnapshotEnvelope { try workspace.snapshot() }
    func connectionSnapshotEnvelope() throws -> UiSnapshotEnvelope { try connection.snapshot() }
    func actionCenterSnapshotEnvelope() throws -> UiSnapshotEnvelope {
        contractEnvelope(instanceId: actionInstanceId, revision: 1, generation: 1, json: try UiJson.encode(ActionCenterSnapshot()))
    }
    func thumbnailsSnapshotEnvelope() throws -> UiSnapshotEnvelope {
        let json = #"{"viewport_id":"v-0","generation":"1","budget":{"max_concurrent_decodes":4,"max_visible_output_leases":16,"max_cache_bytes":67108864,"cache_low_watermark_bytes":50331648,"max_decoded_pixel_bytes":67108864,"max_active_players":2},"active_players":0,"in_flight_decodes":0,"cache_bytes":0,"decoded_pixel_bytes":0,"ready_leases":[],"pending_work":[],"closed":false}"#
        return contractEnvelope(instanceId: thumbInstanceId, revision: 1, generation: 1, json: json)
    }
    func viewSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try ensureViewPane(paneId).snapshot() }
    func mediaStageSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope { try ensureMediaPane(paneId).snapshot() }
    func inspectorSnapshotEnvelope(paneId: String) throws -> UiSnapshotEnvelope {
        contractEnvelope(instanceId: try inspectorPaneInstanceId(paneId: paneId), revision: 1, generation: 1, json: try UiJson.encode(InspectorSnapshot()))
    }

    func observeWorkspaceStream() throws -> any UiObservedStreamDriver { try workspace.observe() }
    func observeConnectionStream() throws -> any UiObservedStreamDriver { try connection.observe() }
    func observeActionCenterStream() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try actionCenterSnapshotEnvelope(),
            updates: P3P4StreamChannel<UiSnapshotEnvelope>().stream(),
            facts: P3P4StreamChannel<UiFactEvent>().stream()
        )
    }
    func observeThumbnailsStream() throws -> any UiObservedStreamDriver {
        ContractObservedStream(
            initial: try thumbnailsSnapshotEnvelope(),
            updates: P3P4StreamChannel<UiSnapshotEnvelope>().stream(),
            facts: P3P4StreamChannel<UiFactEvent>().stream()
        )
    }
    func observeViewPaneStream(paneId: String) throws -> any UiObservedStreamDriver { try ensureViewPane(paneId).observePane() }
    func observeViewRowsStream(paneId: String) throws -> any UiObservedRowStreamDriver { try ensureViewPane(paneId).observeRows() }
    func observeMediaStageStream(paneId: String) throws -> any UiObservedStreamDriver { try ensureMediaPane(paneId).observe() }

    func reconcilePanesJson() async throws -> String {
        let ws = workspace.currentSnapshot
        var spawnedViews: [String] = []
        var spawnedMedia: [String] = []
        for tab in ws.tabs.values {
            for pane in tab.root.collectPanes() {
                if pane.viewState != nil {
                    let already = viewsByPane.withLock { $0[pane.paneId] != nil }
                    _ = ensureViewPane(pane.paneId)
                    if !already { spawnedViews.append(pane.paneId) }
                } else if pane.mediaState != nil {
                    let already = mediaByPane.withLock { $0[pane.paneId] != nil }
                    _ = ensureMediaPane(pane.paneId)
                    if !already { spawnedMedia.append(pane.paneId) }
                }
            }
        }
        return try contractReconcileSummaryJson(
            spawnedViewPanes: spawnedViews,
            spawnedMediaPanes: spawnedMedia
        )
    }

    func computeLayoutJson(width: Double, height: Double, chromeJson: String?) throws -> String {
        try workspace.computeLayoutJson(width: width, height: height, chromeJson: chromeJson)
    }

    func dispatchWorkspaceJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await workspace.dispatchJson(intentJson: intentJson))
    }
    func dispatchConnectionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await connection.dispatchJson(intentJson: intentJson))
    }
    func dispatchActionJson(intentJson: String) async throws -> String {
        try contractDecisionJson(from: try actionCenterSnapshotEnvelope())
    }
    func dispatchMediaStageJson(paneId: String, intentJson: String) async throws -> String {
        try contractDecisionJson(from: try await ensureMediaPane(paneId).dispatchJson(intentJson: intentJson))
    }

    func openBatchViewInPane(
        paneId: String,
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String],
        pendingSyncFileIds: [String]
    ) async throws -> String {
        let paneView = ensureViewPane(paneId)
        let sessionId = paneView.sessionId
        let ctx = BatchViewOpenContext(
            runCommandId: runCommandId,
            workIds: workIds,
            batchMemberIds: batchMemberIds,
            pendingSyncFileIds: pendingSyncFileIds
        )
        openedBatchContexts.withLock { $0.append((sessionId, ctx)) }
        openedBatchViews.withLock { $0.append((sessionId, runCommandId, workIds)) }
        let custom = customViews.withLock { $0[sessionId] ?? $0["batch:\(runCommandId)"] }
        let snap = custom ?? ViewSnapshot(
            sessionId: sessionId,
            viewId: "batch:\(runCommandId)",
            title: "Imported Batch",
            sourceKind: .works,
            generation: 2,
            revision: 2,
            phase: .ready,
            capabilities: ViewCapabilities(canSearch: true, canRate: true, canEditView: false, canRerandomize: false, supportedLayouts: [.list, .gallery]),
            layout: .list
        )
        let env = try paneView.update(to: snap)
        return try contractDecisionJson(from: env)
    }

    func mediaStagePendingWorkJson(paneId: String) throws -> String {
        try ensureMediaPane(paneId).pendingWorkJson()
    }
    func completeMediaStageWorkTwoPhaseJson(paneId: String, task: UiTaskRef, replyJson: String) async throws -> String {
        let res = try await ensureMediaPane(paneId).completeWorkJson(task: task, replyJson: replyJson)
        let admission: String
        switch res.disposition {
        case .accepted, .duplicate: admission = "applied"
        case .busy: admission = "busy"
        case .invalidReply: admission = "invalid_reply"
        default: admission = "stale"
        }
        return try contractDecisionJson(from: res.state.snapshot, admission: admission)
    }
    func acknowledgeMediaStageWork(paneId: String, task: UiTaskRef) throws -> Bool {
        try ensureMediaPane(paneId).acknowledgeWork(task: task)
    }
    func mediaStageWorkDisposition(paneId: String, task: UiTaskRef) throws -> UiWorkDisposition {
        try ensureMediaPane(paneId).workDisposition(task: task)
    }
    func reconcileMediaStageWork(paneId: String) async throws -> UiWorkState {
        try await ensureMediaPane(paneId).reconcileWork()
    }

    func resolveWorkRatingContextJson(workId: String) throws -> String? { nil }
    func revokeScopedSource(sourceLabel: String) throws -> UInt32 { 0 }

    func close() async throws -> UiCloseReport {
        var errors: [String] = []
        let stages = mediaByPane.withLock { Array($0.values) }
        for stage in stages {
            let report = try await stage.close()
            if !report.clean { errors.append(contentsOf: report.errors) }
        }
        for view in viewsByPane.withLock({ Array($0.values) }) { view.close() }
        let wsReport = try await workspace.close()
        if !wsReport.clean { errors.append(contentsOf: wsReport.errors) }
        let connReport = try await connection.close()
        if !connReport.clean { errors.append(contentsOf: connReport.errors) }
        return UiCloseReport(clean: errors.isEmpty, errors: errors)
    }
}

private final class P3P4AppDriver: UiAppDriver, @unchecked Sendable {
    let workspace: P3P4WorkspaceDriver
    let connection: P3P4ConnectionDriver
    let catalogBox: P3P4LockedBox<ViewListEnvelope>
    let customViews: P3P4LockedBox<[String: ViewSnapshot]>
    let listViewsCallCount = P3P4LockedBox(0)
    let openedBatchViews = P3P4LockedBox<[(sessionId: String, runCommandId: String, workIds: [String])]>([])
    let openedBatchContexts = P3P4LockedBox<[(sessionId: String, context: BatchViewOpenContext)]>([])
    let coordinator: P3P4CoordinatorDriver

    init(
        workspace: P3P4WorkspaceDriver,
        connection: P3P4ConnectionDriver = P3P4ConnectionDriver(),
        catalog: ViewListEnvelope = .init(),
        customViews: [String: ViewSnapshot] = [:]
    ) {
        self.workspace = workspace
        self.connection = connection
        self.catalogBox = P3P4LockedBox(catalog)
        self.customViews = P3P4LockedBox(customViews)
        self.coordinator = P3P4CoordinatorDriver(
            workspace: workspace,
            connection: connection,
            customViews: self.customViews,
            openedBatchViews: self.openedBatchViews,
            openedBatchContexts: self.openedBatchContexts
        )
    }

    func openCoordinatorDriver(
        persistedWorkspaceJson: String?,
        workspaceStorePath: String?
    ) async throws -> any UiCoordinatorDriver {
        coordinator
    }

    func targetStatusJson() throws -> String {
        try UiJson.encode(TargetStatusSnapshot(
            libraryNodeId: "apple-local",
            workspaceId: "default",
            libraryIsRemote: false,
            remoteSyncConfigured: false,
            remoteSyncNodeId: nil,
            managementNodeId: "node-1",
            capabilities: Capabilities(
                localLibrary: true,
                localManagement: true,
                remoteMedia: false,
                remoteManagement: true,
                searchReady: true
            ),
            readOnlyCeiling: false,
            canWriteViews: true
        ))
    }
    func listViewsJson() async throws -> String {
        listViewsCallCount.withLock { $0 += 1 }
        return try catalogBox.withLock { try UiJson.encode($0) }
    }
    func searchReadinessJson() async throws -> String { #"{"phase":"ready"}"# }
    func close() async throws -> UiCloseReport { UiCloseReport(clean: true, errors: []) }
}

// MARK: - View Hierarchy Inspection Helpers

@MainActor
private func collectAllTextStrings(in root: UIView) -> [String] {
    var result: [String] = []
    if let label = root as? UILabel, let t = label.text, !t.isEmpty { result.append(t) }
    if let tf = root as? UITextField, let t = tf.text, !t.isEmpty { result.append(t) }
    if let tv = root as? UITextView, let t = tv.text, !t.isEmpty { result.append(t) }
    if let btn = root as? UIButton {
        if let t = btn.currentTitle, !t.isEmpty { result.append(t) }
        if let t = btn.configuration?.title, !t.isEmpty { result.append(t) }
    }
    for sub in root.subviews {
        result.append(contentsOf: collectAllTextStrings(in: sub))
    }
    return result
}

@MainActor
private func findView(withAccessibilityId id: String, in root: UIView) -> UIView? {
    if root.accessibilityIdentifier == id { return root }
    for sub in root.subviews {
        if let found = findView(withAccessibilityId: id, in: sub) { return found }
    }
    return nil
}

// MARK: - P3 & P4 Pure-UIKit Mac Catalyst Contract Suite

@MainActor
final class EditorAndManagementUIKitContracts: XCTestCase {
    private var mountedWindow: UIWindow?
    private var host: UiHostController?
    private var tempURLs: [URL] = []

    override func tearDown() async throws {
        if let host {
            _ = await host.closeAll()
            self.host = nil
        }
        mountedWindow?.isHidden = true
        mountedWindow?.rootViewController = nil
        mountedWindow = nil
        for url in tempURLs {
            try? FileManager.default.removeItem(at: url)
        }
        tempURLs.removeAll()
        try await super.tearDown()
    }

    private func mountInWindow(_ vc: UIViewController, size: CGSize = CGSize(width: 1100, height: 720)) throws -> UIWindow {
        let window: UIWindow
        if let scene = UIApplication.shared.connectedScenes.compactMap({ $0 as? UIWindowScene }).first {
            window = UIWindow(windowScene: scene)
        } else {
            window = UIWindow(frame: CGRect(origin: .zero, size: size))
        }
        window.frame = CGRect(origin: .zero, size: size)
        window.rootViewController = vc
        window.makeKeyAndVisible()
        vc.loadViewIfNeeded()
        vc.view.frame = window.bounds
        vc.view.layoutIfNeeded()
        mountedWindow = window
        return window
    }

    private func makeDefaultWorkspace() -> WorkspaceSnapshot {
        let subsTab = WorkspaceTab(
            tabId: "subscriptions", title: "Subscriptions", pinState: .iconOnly,
            kind: .independent(viewId: "subscriptions"),
            root: .leaf(Pane(paneId: "pane-subs", kind: .view(ViewPaneState(sessionId: "sess-subs", context: ViewPaneContext(viewId: "subscriptions")))))
        )
        let recentTab = WorkspaceTab(
            tabId: "recent_imports", title: "Recent Imports", pinState: .iconOnly,
            kind: .independent(viewId: "recent_imports"),
            root: .leaf(Pane(paneId: "pane-recent", kind: .view(ViewPaneState(sessionId: "sess-recent", context: ViewPaneContext(viewId: "recent_imports")))))
        )
        return WorkspaceSnapshot(
            workspaceId: "default",
            activeTabId: "recent_imports",
            activeFixedEntry: nil,
            focusedPaneId: "pane-recent",
            activeAudioPaneId: nil,
            iconOnlyTabs: ["subscriptions", "recent_imports"],
            normalTabs: [],
            unpinnedTabs: [],
            fixedBottom: [
                FixedBottomEntry(kind: .routes, title: "Routes", jobsBadge: nil),
                FixedBottomEntry(kind: .jobs, title: "Jobs", jobsBadge: nil),
            ],
            tabs: ["subscriptions": subsTab, "recent_imports": recentTab],
            closed: false
        )
    }

    private func eventually(_ predicate: @MainActor () -> Bool) async throws {
        let deadline = ContinuousClock.now + .seconds(5)
        while !predicate() {
            guard ContinuousClock.now < deadline else {
                XCTFail("Timed out waiting for P3/P4 UIKit contract condition")
                throw NSError(domain: "EditorAndManagementUIKitContracts", code: 1)
            }
            try await Task.sleep(for: .milliseconds(10))
        }
    }

    // MARK: - P3 View Editor Contracts (A05, G01-G04, F01-F03)

    func testViewEditorDecodesOmittedRustVecFieldsForRecentImportsAndSimilar() throws {
        // Real Rust JSON omits empty `actions`, `scope`, `params`, `where`, `mount`, `inspector`!
        let recentImportsJson = """
        {
          "phase": {"phase": "editing"},
          "draft": {
            "version": 1,
            "name": "Recent Imports",
            "source": {"kind": "Works"},
            "query": {
              "groups": ["work.importDay"],
              "orders": [
                {"kind": {"kind": "field", "field": "work.importDay", "direction": "desc"}},
                {"scope": ["work.importDay"], "kind": {"kind": "field", "field": "work.latestImport", "direction": "desc"}}
              ]
            },
            "presentation": {"layout": "list", "fields": [{"key": "work.title", "format": "text"}]}
          },
          "dirty": false,
          "permissions": {"can_write_views": true, "can_publish_mounts": false, "granted_action_permissions": ["library.read"], "denied_field_keys": []},
          "validation_errors": [],
          "source_change_impact": {"invalid_predicate_fields": [], "invalid_groups": [], "invalid_order_indices": [], "invalid_presentation_fields": [], "invalid_inspector_fields": [], "invalid_actions": []},
          "invalidated_order_indices": [],
          "order_targets": [],
          "mount_plan_changed": false,
          "mount_confirmation_required": false,
          "mount_changes_confirmed": false
        }
        """

        let similarJson = """
        {
          "phase": {"phase": "editing"},
          "draft": {
            "version": 1,
            "name": "Similar",
            "source": {"kind": "Similar"},
            "query": {
              "groups": ["similarity", "savingsBand", "cluster"],
              "orders": [
                {"kind": {"kind": "field", "field": "tierOrder", "direction": "asc"}},
                {"scope": ["similarity"], "kind": {"kind": "field", "field": "savingsBandOrder", "direction": "asc"}},
                {"scope": ["similarity", "savingsBand"], "kind": {"kind": "random", "seed": "6b8e34c1"}},
                {"scope": ["similarity", "savingsBand", "cluster"], "kind": {"kind": "field", "field": "clarityRank", "direction": "asc"}}
              ]
            },
            "presentation": {"layout": "list"}
          },
          "dirty": false,
          "permissions": {"can_write_views": true, "can_publish_mounts": false, "granted_action_permissions": ["library.read"], "denied_field_keys": []},
          "validation_errors": [],
          "source_change_impact": {"invalid_predicate_fields": [], "invalid_groups": [], "invalid_order_indices": [], "invalid_presentation_fields": [], "invalid_inspector_fields": [], "invalid_actions": []},
          "invalidated_order_indices": [],
          "order_targets": [],
          "mount_plan_changed": false,
          "mount_confirmation_required": false,
          "mount_changes_confirmed": false
        }
        """

        let recentSnap = try UiJson.decode(ViewEditorSnapshot.self, from: recentImportsJson)
        XCTAssertEqual(recentSnap.draft.name, "Recent Imports")
        XCTAssertEqual(recentSnap.draft.actions, [])
        XCTAssertEqual(recentSnap.draft.query.orders[0].scope, [])
        XCTAssertEqual(recentSnap.draft.presentation.inspector, [])

        let similarSnap = try UiJson.decode(ViewEditorSnapshot.self, from: similarJson)
        XCTAssertEqual(similarSnap.draft.source, .similar)
        XCTAssertEqual(similarSnap.draft.presentation.fields, [])
        XCTAssertEqual(similarSnap.draft.query.orders[2].kind, .random(seed: "6b8e34c1"))
    }

    func testViewEditorSourceInvalidationLiveFieldRejectionRerandomizeAndSyncBadge() async throws {
        let initialSpec = ViewSpec(
            name: "Similar Clusters",
            source: .similar,
            query: AppViewQuery(
                groups: ["similarity", "savingsBand", "cluster"],
                orders: [
                    ScopedOrder(scope: [], kind: .field(field: "tierOrder", direction: .asc)),
                    ScopedOrder(scope: ["similarity", "savingsBand"], kind: .random(seed: "initial-seed-42")),
                ]
            ),
            presentation: ViewPresentation(
                layout: .list,
                fields: [ViewFieldDisplay(key: "clarityScore", format: .number)]
            )
        )
        let editorSnap = ViewEditorSnapshot(
            originalItemId: "view-similar-1",
            draft: initialSpec,
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: false),
            orderTargets: [
                OrderTargetDescription(orderIndex: 0, scope: [], sortsGroupField: "similarity", scopeValid: true),
                OrderTargetDescription(orderIndex: 1, scope: ["similarity", "savingsBand"], sortsGroupField: "cluster", scopeValid: true),
            ]
        )
        let editorDriver = ContractViewEditorDriver(
            initial: editorSnap,
            previewRows: [ViewRow(rowId: "r-1", title: "Cluster A — 4K Clip")]
        )
        let connDriver = P3P4ConnectionDriver(initial: ConnectionSnapshot(phase: .connected))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()), connection: connDriver)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let editorVC = ViewEditorViewController(host: host, driver: editorDriver)
        _ = try mountInWindow(UINavigationController(rootViewController: editorVC), size: CGSize(width: 1020, height: 740))

        // Opening editor MUST NEVER auto-rerandomize (G02)!
        XCTAssertFalse(editorDriver.dispatchedKinds.contains("re_randomize"))
        XCTAssertEqual(editorVC.currentSnapshot?.draft.query.orders[1].kind, .random(seed: "initial-seed-42"))

        // Mount publish toggle MUST be disabled when `can_publish_mounts == false`!
        XCTAssertFalse(editorVC.mountPublishSwitch.isEnabled)
        XCTAssertFalse(editorVC.mountPermissionReasonLabel.isHidden)

        // Explicit Re-randomize dispatches `re_randomize` and updates seed & preview!
        await editorVC.triggerRerandomize(orderIndex: 1, newSeed: "explicit-seed-99")
        XCTAssertTrue(editorDriver.dispatchedKinds.contains("re_randomize"))
        XCTAssertEqual(editorVC.currentSnapshot?.draft.query.orders[1].kind, .random(seed: "explicit-seed-99"))
        XCTAssertFalse(editorVC.rerandomizeNoticeLabel.isHidden)

        // Drag-to-reorder order rules dispatches `reorder_order`!
        await editorVC.reorderOrder(from: 0, to: 1)
        XCTAssertTrue(editorDriver.dispatchedKinds.contains("reorder_order"))

        // Changing source to Subscriptions invalidates Similar groups/fields -> banner appears, then Strip Invalid clears it!
        _ = await editorVC.dispatch(.changeSource(source: .subscriptions))
        XCTAssertFalse(editorVC.sourceImpactBannerView.isHidden)
        _ = await editorVC.dispatch(.stripInvalidForSource)
        XCTAssertTrue(editorVC.sourceImpactBannerView.isHidden)

        // Attempting to sort by live field `run.rate` MUST surface Rust validation rejection and block Save!
        _ = await editorVC.dispatch(.addOrder(order: ScopedOrder(scope: [], kind: .field(field: "run.rate", direction: .desc))))
        XCTAssertFalse(editorVC.validationBannerView.isHidden)
        XCTAssertTrue(editorVC.validationBannerLabel.text?.contains("run.rate") == true)
        XCTAssertFalse(editorVC.saveButton.isEnabled)

        // Sync / Connection badge updates reactively across LocalSaved / PendingSync / RemoteConfirmed / Offline!
        let localVer = [ItemPeerVersion(peerId: "1", counter: 1)]
        connDriver.push(ConnectionSnapshot(phase: .connected, syncCommits: ["c1": SyncCommitRecord(commitId: "c1", state: .localSaved(localVersion: localVer), updatedAtMs: 1)]))
        try await eventually { editorVC.syncStatusBadgeLabel.text?.contains("Local Saved") == true }

        connDriver.push(ConnectionSnapshot(phase: .connected, syncCommits: ["c1": SyncCommitRecord(commitId: "c1", state: .pendingSync(localVersion: localVer), updatedAtMs: 2)]))
        try await eventually { editorVC.syncStatusBadgeLabel.text?.contains("Pending Sync") == true }

        connDriver.push(ConnectionSnapshot(phase: .connected, syncCommits: ["c1": SyncCommitRecord(commitId: "c1", state: .remoteConfirmed(localVersion: localVer, confirmedWatermark: "wm-9"), updatedAtMs: 3)]))
        try await eventually { editorVC.syncStatusBadgeLabel.text?.contains("Remote Confirmed") == true }

        connDriver.push(ConnectionSnapshot(phase: .offline))
        try await eventually { editorVC.syncStatusBadgeLabel.text?.contains("Offline") == true }

        await editorVC.closeEditorAndDismiss()
        XCTAssertTrue(editorDriver.isClosed)
    }

    func testViewEditorMountDiffConfirmationGateBlocksSaveUntilConfirmed() async throws {
        let initialMount = ViewMountSpec(subroot: ["imported-files"], publish: false)
        let spec = ViewSpec(
            name: "Mounted Works",
            source: .works,
            presentation: ViewPresentation(layout: .list, fields: [ViewFieldDisplay(key: "work.title", format: .text)]),
            mount: initialMount
        )
        let editorSnap = ViewEditorSnapshot(
            originalItemId: "view-mount-1",
            draft: spec,
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: true)
        )
        let expectedDiff = MountDiffPreview(
            currentDigest: "old-digest",
            proposedDigest: "new-digest",
            mountChanged: true,
            publishChanged: true,
            addedPaths: ["Published/2026-12-18/Work1.mp4"],
            removedPaths: ["Legacy/Old.jpg"],
            renamedPaths: [RenamedPathPair(fromPath: "A/x.jpg", toPath: "B/x.jpg")],
            conflicts: [],
            truncated: false,
            requiresConfirmation: true
        )
        let editorDriver = ContractViewEditorDriver(initial: editorSnap, mountDiff: expectedDiff)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let editorVC = ViewEditorViewController(host: host, driver: editorDriver)
        _ = try mountInWindow(UINavigationController(rootViewController: editorVC), size: CGSize(width: 1020, height: 740))

        // With `can_publish_mounts == true`, publish switch is enabled!
        XCTAssertTrue(editorVC.mountPublishSwitch.isEnabled)

        // Enabling mount publish marks mount confirmation required.
        _ = await editorVC.dispatch(.setMount(mount: initialMount.with(subroot: ["published-works"], publish: true)))
        XCTAssertTrue(editorVC.currentSnapshot?.mountConfirmationRequired == true)

        // Clicking Save MUST NOT dispatch `save` yet — it MUST request preview and present MountDiffConfirmationViewController!
        await editorVC.triggerSave()
        XCTAssertFalse(editorDriver.dispatchedKinds.contains("save"), "Save MUST be blocked until mount diff is confirmed")
        XCTAssertTrue(editorDriver.dispatchedKinds.contains("request_preview"))

        let diffSheet = try XCTUnwrap(editorVC.presentedMountDiffController)
        diffSheet.loadViewIfNeeded()
        let diffTexts = collectAllTextStrings(in: diffSheet.view).joined(separator: "\n")
        XCTAssertTrue(diffTexts.contains("Published/2026-12-18/Work1.mp4"))
        XCTAssertTrue(diffTexts.contains("Legacy/Old.jpg"))
        XCTAssertTrue(diffTexts.contains("A/x.jpg → B/x.jpg"))

        // Explicit confirmation dispatches `confirm_mount_changes` followed by `save`!
        diffSheet.handleConfirm()
        try await eventually {
            editorDriver.dispatchedKinds.contains("confirm_mount_changes") && editorDriver.dispatchedKinds.contains("save")
        }
        let confirmIdx = try XCTUnwrap(editorDriver.dispatchedKinds.firstIndex(of: "confirm_mount_changes"))
        let saveIdx = try XCTUnwrap(editorDriver.dispatchedKinds.firstIndex(of: "save"))
        XCTAssertLessThan(confirmIdx, saveIdx)
    }

    func testViewEditorOccConflictResolutionAndSaveAsOpensUnpinnedTab() async throws {
        let localSpec = ViewSpec(
            name: "High Rated Videos",
            source: .works,
            presentation: ViewPresentation(layout: .gallery, fields: [ViewFieldDisplay(key: "work.title", format: .text)]),
            mount: ViewMountSpec(subroot: ["mounted"], publish: true)
        )
        let remoteSpec = ViewSpec(
            name: "High Rated Videos (Remote Edit)",
            source: .works,
            presentation: ViewPresentation(layout: .list, fields: [ViewFieldDisplay(key: "work.title", format: .text)])
        )
        let conflict = ConflictResolution(
            currentRemote: ViewRecord(itemId: "view-occ-1", spec: remoteSpec, enabled: true),
            remoteVersion: [ItemPeerVersion(peerId: "9", counter: 7)],
            localDraft: localSpec
        )
        let editorSnap = ViewEditorSnapshot(
            originalItemId: "view-occ-1",
            draft: localSpec,
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: true)
        )
        let editorDriver = ContractViewEditorDriver(initial: editorSnap, conflictOnSave: conflict)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.viewEditorDriverFactory = { _, _ in editorDriver }

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 740))

        let openedEditor = await root.openViewEditor(existingViewId: "view-occ-1", canPublishMounts: true)
        let editorVC = try XCTUnwrap(openedEditor)
        editorVC.loadViewIfNeeded()

        // Save hits OCC conflict -> conflict banner surfaces comparison & 3 explicit actions!
        await editorVC.triggerSave()
        try await eventually { !editorVC.conflictBannerView.isHidden }
        XCTAssertTrue(editorVC.conflictComparisonLabel.text?.contains("High Rated Videos (Remote Edit)") == true)
        XCTAssertFalse(editorVC.conflictRebaseRetryButton.isHidden)
        XCTAssertFalse(editorVC.conflictSaveAsButton.isHidden)
        XCTAssertFalse(editorVC.conflictDiscardButton.isHidden)

        // Verify Save-As strips mount, opens a new UNPINNED tab in WorkspaceRootViewController, and reloads viewsCatalog!
        var savedAsRecord: ViewRecord?
        var deliveries = 0
        editorVC.onSavedAsNewView = { rec, _ in
            deliveries += 1
            savedAsRecord = rec
        }
        await editorVC.triggerSaveAs(newName: "My Independent Copy")

        try await eventually {
            host.workspaceSnapshot?.unpinnedTabs.isEmpty == false && savedAsRecord != nil
        }
        XCTAssertEqual(deliveries, 1)
        XCTAssertNil(savedAsRecord?.spec.mount, "Save As MUST strip mount/publish authority")
        XCTAssertEqual(savedAsRecord?.spec.name, "My Independent Copy")
        XCTAssertGreaterThanOrEqual(appDriver.listViewsCallCount.withLock { $0 }, 1)

        // Also verify Rebase & Retry on a fresh conflict editor instance dispatches `resolve_conflict_rebase_retry`!
        let driver2 = ContractViewEditorDriver(initial: editorSnap, conflictOnSave: conflict)
        let editor2 = ViewEditorViewController(host: host, driver: driver2)
        editor2.loadViewIfNeeded()
        await editor2.triggerSave()
        try await eventually { !editor2.conflictBannerView.isHidden }
        await editor2.triggerConflictRebaseRetry()
        XCTAssertTrue(driver2.dispatchedKinds.contains("resolve_conflict_rebase_retry"))

        // And Discard Local Changes dispatches `cancel`!
        let driver3 = ContractViewEditorDriver(initial: editorSnap, conflictOnSave: conflict)
        let editor3 = ViewEditorViewController(host: host, driver: driver3)
        editor3.loadViewIfNeeded()
        await editor3.triggerSave()
        try await eventually { !editor3.conflictBannerView.isHidden }
        await editor3.triggerConflictDiscard()
        XCTAssertTrue(driver3.dispatchedKinds.contains("cancel"))
    }

    // MARK: - P4 Subscriptions & Paid Sync Contracts (C01-C03, F04)

    func testReadOnlyManagementExplainsUnavailableSectionsAndReturnsToFiles() async throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        tempURLs.append(directory)
        let app = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(
            appDriver: app,
            launchConfiguration: TroveLaunchConfiguration(
                workspaceId: "default", storeDir: directory.path, readOnlyCeiling: true
            )
        )
        self.host = host
        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root)
        let slot = try XCTUnwrap(findView(withAccessibilityId: "trove.workspace.management-slot", in: root.view))
        let choices: [(WorkspaceIntent, String)] = [
            (.selectTab(tabId: "subscriptions"), "Subscriptions"),
            (.selectFixedBottom(entry: .routes), "Routes"),
            (.selectFixedBottom(entry: .jobs), "Jobs"),
        ]
        for (intent, title) in choices {
            _ = await host.dispatchWorkspace(intent)
            root.view.layoutIfNeeded()
            XCTAssertFalse(slot.isHidden)
            let message = try XCTUnwrap(findView(withAccessibilityId: "trove.management.read-only", in: slot) as? UILabel)
            XCTAssertFalse(message.isHidden)
            XCTAssertFalse(message.bounds.isEmpty)
            XCTAssertEqual(message.text, "\(title) are unavailable in read-only mode.")
            XCTAssertFalse(root.children.contains {
                $0 is SubscriptionsViewController || $0 is RoutesViewController || $0 is JobsViewController
            })
        }
        _ = await host.dispatchWorkspace(.selectTab(tabId: "recent_imports"))
        XCTAssertTrue(slot.isHidden)
    }

    func testSubscriptionsGroupingScopedAccountsInlineToggleRunNowAndPaidSyncGuards() async throws {
        let providerACaps = ProviderManifestMetadata(
            subscriptions: ProviderSubscriptionCapabilities(targets: [
                SubscriptionTargetCapabilities(
                    kind: .publicIdentity,
                    initialWindows: [.currentMonth, .headOnly],
                    defaultInitialWindow: .currentMonth,
                    videoQualities: [.best, .all]
                ),
            ])
        )
        let subDraft = SubscriptionDraft(
            kind: .publicIdentity,
            title: "Creator Feed Alpha",
            externalId: ExternalId(namespace: "provider.alpha", value: "creator-42"),
            sourceProvider: "provider.alpha",
            config: SubscriptionConfig(enabled: true, intervalSecs: 3600, routePolicy: .direct, executionNodeId: "node-1", accountRef: "acct-alpha-1")
        )
        // First run in progress (lastSettledRun == nil MUST display "No runs yet"!) + Pending RunNow!
        let rowPending = SubscriptionRowState(
            subscriptionId: "sub-1",
            revision: 3,
            draft: subDraft,
            effectiveRoute: EffectiveRouteDisplay(source: .subscriptionConfig, choice: .direct, ready: true),
            activeRunCommandId: nil,
            liveProgress: SubscriptionLiveProgress(runCommandId: "run-first", phase: "download", percent: 45, ratePerSec: 120.0, etaSeconds: 18, stale: false),
            runNow: .pending(requestId: "req-101"),
            lastSettledRun: nil
        )
        let rowAccepted = SubscriptionRowState(
            subscriptionId: "sub-2",
            revision: 5,
            draft: SubscriptionDraft(
                kind: .collection, title: "Creator Feed Beta",
                externalId: ExternalId(namespace: "provider.alpha", value: "col-9"),
                sourceProvider: "provider.alpha",
                config: SubscriptionConfig(enabled: true, intervalSecs: 1800, routePolicy: .node("edge-1"), executionNodeId: "node-1")
            ),
            effectiveRoute: EffectiveRouteDisplay(source: .providerOverride, choice: .node(nodeId: "edge-1"), ready: true),
            activeRunCommandId: "run-cmd-77",
            activeRouteChoice: .node(nodeId: "edge-1"),
            runNow: .accepted(requestId: "req-202", runCommandId: "run-cmd-77"),
            lastSettledRun: SettledRunSummary(commandId: "run-prev", startedAtMs: 1000, finishedAtMs: 2000, state: "succeeded", published: 12, failed: 0, skipped: 3)
        )
        let groupAlpha = ProviderGroupState(
            providerId: "provider.alpha",
            label: "Provider Alpha",
            pluginAvailable: true,
            authorized: true,
            totalSubscriptionCount: 5,
            supportsPaidSync: true,
            accounts: [
                ProviderAccountOption(accountId: "acct-alpha-1", provider: "provider.alpha", label: "Alpha Main", enabled: true, credentialReady: true),
                ProviderAccountOption(accountId: "acct-alpha-2", provider: "provider.alpha", label: "Alpha Alt", enabled: true, credentialReady: true),
                // Cross-provider account injected intentionally to prove strict filtering!
                ProviderAccountOption(accountId: "acct-beta-leak", provider: "provider.beta", label: "Beta Foreign Account", enabled: true, credentialReady: true),
            ],
            manifestMetadata: providerACaps,
            entries: [rowPending, rowAccepted],
            nextCursor: "cur-2",
            hasMore: true
        )
        let groupEmpty = ProviderGroupState(
            providerId: "provider.empty",
            label: "Provider Empty",
            pluginAvailable: true,
            authorized: true,
            totalSubscriptionCount: 0,
            supportsPaidSync: false,
            entries: []
        )
        let groupMissing = ProviderGroupState(
            providerId: "provider.missing",
            label: "Provider Missing",
            pluginAvailable: false,
            authorized: true,
            unavailableReason: "plugin_not_installed",
            totalSubscriptionCount: 1,
            supportsPaidSync: false,
            entries: []
        )

        let mgmtSnap = ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [groupAlpha, groupEmpty, groupMissing]),
            routes: RouteOpsSnapshot(),
            activity: ActivitySnapshot()
        )
        let mgmtDriver = ContractManagementDriver(initial: mgmtSnap)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let subsVC = SubscriptionsViewController(host: host)
        _ = try mountInWindow(subsVC, size: CGSize(width: 1040, height: 760))
        subsVC.collectionView.layoutIfNeeded()

        // 1. Provider grouping union: all 3 groups present (with rows, empty, missing plugin)!
        XCTAssertEqual(subsVC.collectionView.numberOfSections, 3)

        // Authoritative observation key uses canonical `"trove"` namespace (3B-P1-14)!
        XCTAssertEqual(rowAccepted.observationKey?.namespace, "trove")

        let allTexts = collectAllTextStrings(in: subsVC.view).joined(separator: "\n")
        // First run MUST show "No runs yet" even while live progress is streaming (F04)!
        XCTAssertTrue(allTexts.contains("Last settled: No runs yet"))
        // Settled history preserved on row 2 while active run is running!
        XCTAssertTrue(allTexts.contains("Last settled [run-prev]"))
        // RunNow distinguishes request_id vs run_command_id!
        XCTAssertTrue(allTexts.contains("req-101"))
        XCTAssertTrue(allTexts.contains("run-cmd-77"))

        // Verify Withdraw Pending is visible for `sub-1` (Pending) and HIDDEN for `sub-2` (Accepted/Running)!
        let withdrawPendingBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.subscriptions.withdraw.sub-1", in: subsVC.view))
        XCTAssertFalse(withdrawPendingBtn.isHidden)
        let withdrawRunningBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.subscriptions.withdraw.sub-2", in: subsVC.view))
        XCTAssertTrue(withdrawRunningBtn.isHidden)
        let cancelRunningBtn = try XCTUnwrap(findView(withAccessibilityId: "trove.subscriptions.cancel-job.sub-2", in: subsVC.view))
        XCTAssertFalse(cancelRunningBtn.isHidden)

        // 2. Inline schedule toggle dispatches `toggle_enabled` with canonical RFC 9562 UUIDv7 and NEVER cancels running job!
        let toggleSwitch = try XCTUnwrap(findView(withAccessibilityId: "trove.subscriptions.toggle.sub-2", in: subsVC.view) as? UISwitch)
        toggleSwitch.setOn(false, animated: false)
        toggleSwitch.sendActions(for: .valueChanged)
        try await eventually { mgmtDriver.subscriptionIntentKinds.contains("toggle_enabled") }
        XCTAssertFalse(mgmtDriver.activityIntentKinds.contains("cancel_job"))
        let toggleCmdId = try XCTUnwrap(mgmtDriver.lastSubscriptionIntentPayload(kind: "toggle_enabled")?["command_id"] as? String)
        assertCanonicalUUIDv7(toggleCmdId)

        // 3. Capability-driven Add Sheet strictly scopes accounts to `provider.alpha` (ZERO cross-provider leak!)
        let addSheet = try XCTUnwrap(subsVC.openAddSubscriptionSheet(for: "provider.alpha"))
        addSheet.loadViewIfNeeded()
        XCTAssertEqual(addSheet.availableAccounts.map(\.accountId), ["acct-alpha-1", "acct-alpha-2"])
        XCTAssertFalse(addSheet.availableAccounts.contains(where: { $0.accountId == "acct-beta-leak" }))
        XCTAssertEqual(addSheet.availableInitialWindows, [.currentMonth, .headOnly])
        XCTAssertEqual(addSheet.availableVideoQualities, [.best, .all])
        // Empty group can add; missing plugin group CANNOT add!
        XCTAssertNotNil(subsVC.openAddSubscriptionSheet(for: "provider.empty"))
        XCTAssertNil(subsVC.openAddSubscriptionSheet(for: "provider.missing"))

        // 4. Paid Sync Modal: ONLY available for `supportsPaidSync == true`!
        XCTAssertNil(subsVC.openPaidSyncModal(for: "provider.empty"))
        let paidModal = try XCTUnwrap(subsVC.openPaidSyncModal(for: "provider.alpha"))
        paidModal.loadViewIfNeeded()

        // 4a. Incomplete preview (`complete == false`) MUST strictly disable `pauseMissingSwitch` and pass `.inherit` route (3B-P0-2)!
        let incompletePreview = PaidSyncPreviewState(
            previewId: "prev-incomplete",
            provider: "provider.alpha",
            accountId: "acct-alpha-1",
            expiresAtMs: 60_000,
            complete: false,
            isExpired: false,
            canApplyPauseMissing: false,
            incompleteReason: "upstream page 3 timed out",
            items: [
                PaidSyncPreviewItemState(targetKey: "creator-1", displayName: "Creator 1", status: .added),
                PaidSyncPreviewItemState(targetKey: "creator-2", displayName: "Creator 2", status: .mayPause),
            ],
            addedCount: 1, existingCount: 0, conflictCount: 0, mayPauseCount: 1
        )
        mgmtDriver.setPaidSyncPreview(incompletePreview)
        await paidModal.requestPreview()
        try await eventually { paidModal.currentPreview?.previewId == "prev-incomplete" }
        let previewReqRoute = mgmtDriver.lastSubscriptionIntentPayload(kind: "request_paid_sync_preview")?["route"] as? [String: Any]
        XCTAssertEqual(previewReqRoute?["kind"] as? String, "inherit", "Paid Sync preview without override must send `.inherit`, never implicit `.direct`")
        XCTAssertFalse(paidModal.pauseMissingSwitch.isEnabled, "pause_missing MUST be disabled when preview.canApplyPauseMissing == false")
        XCTAssertFalse(paidModal.pauseMissingSwitch.isOn)
        XCTAssertFalse(paidModal.warningBannerView.isHidden)
        XCTAssertTrue(paidModal.warningBannerLabel.text?.contains("upstream page 3 timed out") == true)
        XCTAssertTrue(paidModal.confirmApplyButton.isEnabled)

        // 4b. Rust-computed expired preview (`isExpired: true`) MUST strictly disable Confirm Apply AND pauseMissingSwitch (3B-P0-5)!
        mgmtDriver.updateSnapshot { snap in
            let expiredPreview = PaidSyncPreviewState(
                previewId: "prev-incomplete",
                provider: "provider.alpha",
                accountId: "acct-alpha-1",
                expiresAtMs: 60_000,
                complete: false,
                isExpired: true,
                canApplyPauseMissing: false,
                incompleteReason: "upstream page 3 timed out",
                items: incompletePreview.items,
                addedCount: 1, existingCount: 0, conflictCount: 0, mayPauseCount: 1
            )
            let subs = SubscriptionOpsSnapshot(
                nodeId: snap.subscriptions.nodeId, workspaceId: snap.subscriptions.workspaceId,
                groups: snap.subscriptions.groups, paidSyncPreview: expiredPreview,
                lastPaidSyncReceipt: snap.subscriptions.lastPaidSyncReceipt
            )
            return ManagementSnapshot(nodeId: snap.nodeId, workspaceId: snap.workspaceId, subscriptions: subs, routes: snap.routes, activity: snap.activity)
        }
        try await eventually { !paidModal.confirmApplyButton.isEnabled }
        XCTAssertFalse(paidModal.confirmApplyButton.isEnabled, "Expired paid-sync preview MUST disable Confirm Apply")
        XCTAssertFalse(paidModal.pauseMissingSwitch.isEnabled)
        XCTAssertTrue(paidModal.expiryCountdownLabel.text?.contains("Expired") == true)

        // 4c. Complete & unexpired preview allows Confirm Apply, and switching account IMMEDIATELY invalidates preview & resets pauseMissingSwitch (3B-P0-1)!
        let completePreview = PaidSyncPreviewState(
            previewId: "prev-complete",
            provider: "provider.alpha",
            accountId: "acct-alpha-1",
            expiresAtMs: 90_000,
            complete: true,
            isExpired: false,
            canApplyPauseMissing: true,
            items: [
                PaidSyncPreviewItemState(targetKey: "creator-1", displayName: "Creator 1", status: .added),
                PaidSyncPreviewItemState(targetKey: "creator-2", displayName: "Creator 2", status: .existing),
            ],
            addedCount: 1, existingCount: 1, conflictCount: 0, mayPauseCount: 0
        )
        mgmtDriver.setPaidSyncPreview(completePreview)
        await paidModal.requestPreview()
        try await eventually { paidModal.currentPreview?.previewId == "prev-complete" }
        XCTAssertTrue(paidModal.pauseMissingSwitch.isEnabled)
        XCTAssertTrue(paidModal.confirmApplyButton.isEnabled)
        paidModal.pauseMissingSwitch.isOn = true

        // Switching selected account to acct-alpha-2 MUST immediately invalidate preview, reset switch, and block Confirm Apply!
        paidModal.selectAccount(at: 1)
        XCTAssertNil(paidModal.currentPreview)
        XCTAssertFalse(paidModal.pauseMissingSwitch.isOn)
        XCTAssertFalse(paidModal.confirmApplyButton.isEnabled)
        try await eventually { mgmtDriver.subscriptionIntentKinds.contains("cancel_paid_sync_preview") }

        // Switch back to acct-alpha-1, re-fetch preview, and confirm apply with canonical UUIDv7!
        paidModal.selectAccount(at: 0)
        mgmtDriver.setPaidSyncPreview(completePreview)
        await paidModal.requestPreview()
        try await eventually { paidModal.currentPreview?.previewId == "prev-complete" }

        await paidModal.confirmApply()
        try await eventually { paidModal.currentReceipt != nil }
        XCTAssertTrue(mgmtDriver.subscriptionIntentKinds.contains("confirm_apply_paid_sync"))
        let applyCmdId = try XCTUnwrap(mgmtDriver.lastSubscriptionIntentPayload(kind: "confirm_apply_paid_sync")?["command_id"] as? String)
        assertCanonicalUUIDv7(applyCmdId)
        XCTAssertFalse(paidModal.receiptBoxView.isHidden)
        XCTAssertTrue(paidModal.receiptLabel.text?.contains("created 1") == true)
    }

    // MARK: - P4 Routes Contracts (C04)

    func testRoutesSnapshotRequiresExplicitFrozenActiveRoutesAfterRelease() throws {
        let snapshot = RouteOpsSnapshot(frozenActiveRoutes: ["run-9": .node(nodeId: "edge-jp-1")])
        let data = try JSONEncoder().encode(snapshot)
        var payload = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
        XCTAssertEqual(payload.keys.filter { $0.hasPrefix("frozen_") }, ["frozen_active_routes"])
        XCTAssertEqual(try JSONDecoder().decode(RouteOpsSnapshot.self, from: data).frozenActiveRoutes,
                       snapshot.frozenActiveRoutes)

        payload["frozen_active_routes"] = [String: Any]()
        let released = try JSONSerialization.data(withJSONObject: payload)
        XCTAssertTrue(try JSONDecoder().decode(RouteOpsSnapshot.self, from: released).frozenActiveRoutes.isEmpty)

        payload.removeValue(forKey: "frozen_active_routes")
        let incomplete = try JSONSerialization.data(withJSONObject: payload)
        XCTAssertThrowsError(try JSONDecoder().decode(RouteOpsSnapshot.self, from: incomplete))
    }

    func testRoutesWriteOnlyUrlClearedNeverRenderedPrecedenceAndFrozenActiveRoute() async throws {
        let initialRoutes = RouteOpsSnapshot(
            nodeId: "nas-node-1",
            catalog: RouteCatalogSnapshot(
                generation: 4,
                directEnabled: false,
                activeLeases: 1,
                queuedLeases: 0,
                subscriptions: [],
                nodes: [RouteNodeDisplay(id: "edge-jp-1", name: "Edge JP 1", enabled: true, subscriptionId: "feed-1")],
                pools: [RoutePoolDisplay(id: "pool-fast", nodeIds: ["edge-jp-1"], selectedNode: "edge-jp-1")]
            ),
            providerOverrides: [:],
            frozenActiveRoutes: ["run-inflight-9": .node(nodeId: "edge-jp-1")]
        )
        let mgmtSnap = ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [
                ProviderGroupState(providerId: "provider.alpha", label: "Provider Alpha", entries: []),
            ]),
            routes: initialRoutes,
            activity: ActivitySnapshot()
        )
        let mgmtDriver = ContractManagementDriver(initial: mgmtSnap)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let routesVC = RoutesViewController(host: host)
        _ = try mountInWindow(routesVC, size: CGSize(width: 980, height: 740))

        // 3B-P0-2: Feed fetch route choices NEVER include `.local`, and direct is omitted while `directEnabled == false`!
        XCTAssertFalse(routesVC.feedFetchRouteChoices.contains(where: { $0.value == .local }))
        XCTAssertFalse(routesVC.feedFetchRouteChoices.contains(where: { $0.value == .direct }))
        XCTAssertEqual(routesVC.feedFetchRouteChoices.map(\.value), [.node(nodeId: "edge-jp-1")])

        // Attempting to subscribe without explicit route selection clears URL immediately and refuses implicit Direct!
        let secretToken = "TOP_SECRET_ROUTE_TOKEN_987654321"
        routesVC.feedIdField.text = "feed-1"
        routesVC.feedUrlField.text = "https://routes.example.invalid/sub?token=\(secretToken)"
        await routesVC.submitSubscribeRouteFeed()
        XCTAssertEqual(routesVC.feedUrlField.text, "")
        XCTAssertFalse(mgmtDriver.routeIntentKinds.contains("subscribe_route_feed"))

        // Explicitly select enabled node `edge-jp-1` and submit!
        routesVC.selectFeedFetchRoute(.node(nodeId: "edge-jp-1"))
        routesVC.feedUrlField.text = "https://routes.example.invalid/sub?token=\(secretToken)"
        await routesVC.submitSubscribeRouteFeed()

        // 1. Input field MUST be cleared immediately & explicit node route used!
        XCTAssertEqual(routesVC.feedUrlField.text, "")
        XCTAssertTrue(mgmtDriver.routeIntentKinds.contains("subscribe_route_feed"))
        let subFetchRoute = mgmtDriver.lastRouteIntentPayload(kind: "subscribe_route_feed")?["fetch_route"] as? [String: Any]
        XCTAssertEqual(subFetchRoute?["kind"] as? String, "node")
        XCTAssertEqual(subFetchRoute?["node_id"] as? String, "edge-jp-1")

        // 2. Rendered view hierarchy MUST show masked label and ZERO occurrences of the secret token!
        routesVC.view.layoutIfNeeded()
        let allRenderedTexts = collectAllTextStrings(in: routesVC.view)
        let joined = allRenderedTexts.joined(separator: "\n")
        XCTAssertTrue(joined.contains("subscription:feed-1 (url hidden)"))
        XCTAssertFalse(joined.contains(secretToken), "Secret route subscription URL MUST NEVER be rendered anywhere in UI")
        XCTAssertFalse(joined.contains("routes.example.invalid"))

        // 3. Refresh preserves the user's selected fetch route (NEVER hardcoding Direct!) and shows pending notice!
        await routesVC.refreshRouteFeed(subscriptionId: "feed-1")
        let refreshFetchRoute = mgmtDriver.lastRouteIntentPayload(kind: "refresh_route_feed")?["fetch_route"] as? [String: Any]
        XCTAssertEqual(refreshFetchRoute?["kind"] as? String, "node")
        XCTAssertEqual(refreshFetchRoute?["node_id"] as? String, "edge-jp-1")
        try await eventually {
            collectAllTextStrings(in: routesVC.view).joined(separator: "\n").contains("Refresh pending")
        }
        XCTAssertTrue(collectAllTextStrings(in: routesVC.view).joined(separator: "\n").contains("Edge JP 1"))

        // 4. Changing provider override updates effective precedence while leaving frozen active run route UNTOUCHED!
        await routesVC.setProviderOverride(providerId: "provider.alpha", route: .pool(poolId: "pool-fast"))
        try await eventually { routesVC.currentSnapshot?.providerOverrides["provider.alpha"] == .pool(poolId: "pool-fast") }
        XCTAssertEqual(routesVC.currentSnapshot?.frozenActiveRoutes["run-inflight-9"], .node(nodeId: "edge-jp-1"))
        let updatedTexts = collectAllTextStrings(in: routesVC.view).joined(separator: "\n")
        XCTAssertTrue(updatedTexts.contains("Provider Override → Pool: pool-fast"))
        XCTAssertTrue(updatedTexts.contains("Run run-inflight-9: frozen active route = Node: edge-jp-1"))

        // Clearing override dispatches `clear_provider_override` (3B-P1-13)!
        await routesVC.setProviderOverride(providerId: "provider.alpha", route: .inherit)
        XCTAssertTrue(mgmtDriver.routeIntentKinds.contains("clear_provider_override"))
    }

    // MARK: - P4 Jobs, Targets, Observation Ref-Counting & View This Batch Contracts (D01-D06, F04)

    func testJobsTwoLevelProgressStaleEtaSuppressionAndReleaseWithoutCancelling() async throws {
        // D01 exact numbers: A 40% 4 MiB/s 15s, B ~27% 8 MiB/s 20s, C Queued, Whole job 100/400 25% 12 MiB/s 25s!
        let targetA = JobTargetRowState(
            targetKey: "t-a", name: "Clip A.mp4", mediaKind: "video", phase: "download", unit: "MiB",
            completed: 40, total: 100, totalKind: .exact, percent: 40.0, ratePerSec: 4.0,
            etaSeconds: 15, etaBasis: "download", bytesRetried: 10
        )
        let targetB = JobTargetRowState(
            targetKey: "t-b", name: "Clip B.mp4", mediaKind: "video", phase: "download", unit: "MiB",
            completed: 60, total: 220, totalKind: .estimated, percent: 27.27, ratePerSec: 8.0,
            etaSeconds: 20, etaBasis: "download"
        )
        let targetC = JobTargetRowState(
            targetKey: "t-c", name: "Image C.png", mediaKind: "image", phase: "queued", unit: "MiB",
            completed: 0, total: 80, totalKind: .exact, percent: 0, ratePerSec: nil,
            etaSeconds: nil, waitingReason: .queued
        )
        let jobProgress = JobProgressView(
            state: .running,
            phase: "download",
            completed: 100,
            total: 400,
            totalKind: .exact,
            exactPercent: 25.0,
            displayPercent: 25,
            bytesRetried: 10,
            ratePerSec: 12.0,
            etaSeconds: 25,
            etaBasis: "download",
            waitingReason: .none,
            observationStale: false,
            targetsKnown: 3,
            targetsDone: 0,
            targetsFinal: true,
            stageMeters: [
                StageMeterView(phase: "download", unit: "MiB", completed: 100, total: 400, totalKind: .exact, percent: 25.0, ratePerSec: 12.0, etaSeconds: 25, etaBasis: "download"),
                StageMeterView(phase: "write", unit: "MiB", completed: 80, total: 400, totalKind: .exact, percent: 20.0, ratePerSec: 10.0, etaSeconds: 32, etaBasis: "write"),
            ]
        )
        let job = JobRowState(
            runCommandId: "run-d01",
            name: "Sync Alpha Batch",
            providerId: "provider.alpha",
            progress: jobProgress,
            expanded: true,
            targets: ["t-a": targetA, "t-b": targetB, "t-c": targetC],
            supportsPause: true,
            supportsResume: false,
            supportsCancel: true
        )
        let mgmtSnap = ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(),
            routes: RouteOpsSnapshot(),
            activity: ActivitySnapshot(jobs: [job], badge: JobsBadge(activeCount: 1, hasError: false))
        )
        let mgmtDriver = ContractManagementDriver(initial: mgmtSnap)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 760))

        // Navigate to fixed bottom Jobs entry -> mounts JobsViewController & acquires shared observation!
        _ = await host.dispatchWorkspace(.selectFixedBottom(entry: .jobs))
        root.jobsController.beginObservation()
        root.jobsController.collectionView.layoutIfNeeded()
        try await eventually { mgmtDriver.activityIntentKinds.contains("acquire_observation") }

        let renderedLive = collectAllTextStrings(in: root.jobsController.view).joined(separator: "\n")
        XCTAssertTrue(renderedLive.contains("25%"))
        XCTAssertTrue(renderedLive.contains("100 MiB / 400 MiB"))
        XCTAssertTrue(renderedLive.contains("12.0 MiB/s"))
        XCTAssertTrue(renderedLive.contains("ETA 25s (download)"))
        XCTAssertTrue(renderedLive.contains("Retried: 10 MiB"))
        // Parallel stages displayed separately!
        XCTAssertTrue(renderedLive.contains("Stage [download]"))
        XCTAssertTrue(renderedLive.contains("Stage [write]"))
        // Child targets A (40%), B (~27% estimated), C (Queued)!
        XCTAssertTrue(renderedLive.contains("Clip A.mp4"))
        XCTAssertTrue(renderedLive.contains("40%"))
        XCTAssertTrue(renderedLive.contains("~27%"))
        XCTAssertTrue(renderedLive.contains("Queued"))

        // Mark observation stale (`observation_stale == true`) -> MUST display Stale badge and STOP ETA countdown!
        mgmtDriver.updateSnapshot { snap in
            let staleProg = JobProgressView(
                state: .running, phase: "download", completed: 100, total: 400, totalKind: .exact,
                displayPercent: 25, bytesRetried: 10, ratePerSec: nil, etaSeconds: 25, etaBasis: "download",
                waitingReason: .disconnected, observationStale: true, targetsKnown: 3, targetsDone: 0, targetsFinal: true
            )
            let staleJob = JobRowState(
                runCommandId: "run-d01", name: "Sync Alpha Batch", providerId: "provider.alpha",
                progress: staleProg, expanded: true, targets: ["t-a": targetA],
                supportsPause: true, supportsCancel: true
            )
            return ManagementSnapshot(
                subscriptions: snap.subscriptions, routes: snap.routes,
                activity: ActivitySnapshot(jobs: [staleJob], badge: JobsBadge(activeCount: 1, hasError: true))
            )
        }
        try await eventually {
            let text = collectAllTextStrings(in: root.jobsController.view).joined(separator: "\n")
            return text.contains("Stale — Disconnected") && !text.contains("ETA 25s")
        }

        // Switching back to a library tab unmounts JobsViewController -> MUST release observation WITHOUT cancelling job!
        _ = await host.dispatchWorkspace(.selectTab(tabId: "recent_imports"))
        try await eventually { mgmtDriver.activityIntentKinds.contains("release_observation") }
        XCTAssertFalse(mgmtDriver.activityIntentKinds.contains("cancel_job"), "Leaving Jobs view MUST NEVER cancel running backend jobs!")
    }

    func testBatchResultsDisplaysSeparateFileAndWorkCountsSkipsSyncLagAndExpired() async throws {
        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            activity: ActivitySnapshot(jobs: [JobRowState(runCommandId: "run-empty", name: "Zero Import Run")])
        ))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 740))

        // Case 1 (D06): 124 processed, 119 confirmed skips, 5 failed -> 0 distinct files, 0 distinct works!
        mgmtDriver.setBatchState(ViewThisBatchState(
            runCommandId: "run-empty",
            coverage: .complete,
            status: .empty,
            processedCount: 124,
            confirmedSkipCount: 119,
            skippedCount: 119,
            failedCount: 5,
            totalTargets: 124,
            importedFileTotal: 0,
            importedWorkTotal: 0,
            hasAuthoritativeSummary: true
        ), for: "run-empty")

        let batchVC = await root.jobsController.openViewThisBatch(runCommandId: "run-empty")
        batchVC.loadViewIfNeeded()
        XCTAssertEqual(batchVC.importedFilesCountLabel.text, "0")
        XCTAssertEqual(batchVC.importedWorksCountLabel.text, "0")
        XCTAssertTrue(batchVC.breakdownLabel.text?.contains("Confirmed skips: 119") == true)
        XCTAssertTrue(batchVC.breakdownLabel.text?.contains("Failed: 5") == true)
        XCTAssertFalse(batchVC.openImportedWorksButton.isEnabled)

        // Case 2 (D06): Ready batch with 5 distinct files across 2 distinct works!
        mgmtDriver.setBatchState(ViewThisBatchState(
            runCommandId: "run-ready",
            coverage: .complete,
            status: .ready,
            processedCount: 5,
            addedProjectedFiles: 5,
            totalTargets: 5,
            importedFileTotal: 5,
            importedWorkTotal: 2,
            hasAuthoritativeSummary: true,
            importedFileIds: ["f1", "f2", "f3", "f4", "f5"],
            importedWorkIds: ["work-A", "work-B"]
        ), for: "run-ready")
        _ = await host.dispatchActivity(.openViewThisBatch(runCommandId: "run-ready"))
        try await eventually { batchVC.importedFilesCountLabel.text == "5" && batchVC.importedWorksCountLabel.text == "2" }
        XCTAssertTrue(batchVC.openImportedWorksButton.isEnabled)
        batchVC.triggerOpenImportedWorks()
        XCTAssertEqual(root.lastOpenedBatchWorkIds, ["work-A", "work-B"])
        // 3B-P1-18: Verify "Open Imported Works" calls Rust `openBatchView` with exact authorized workIds!
        try await eventually {
            appDriver.openedBatchViews.withLock { $0.contains(where: { $0.runCommandId == "run-ready" && $0.workIds == ["work-A", "work-B"] }) }
        }

        // Case 3 (D06): SyncLag keeps Open Imported Works disabled even when partial IDs exist, shows Recheck Visibility -> transitions to Ready!
        mgmtDriver.setBatchState(ViewThisBatchState(
            runCommandId: "run-lag",
            coverage: .complete,
            status: .syncLag,
            processedCount: 2,
            addedProjectedFiles: 2,
            totalTargets: 2,
            importedFileTotal: 2,
            importedWorkTotal: 1,
            hasAuthoritativeSummary: true,
            importedFileIds: ["f10", "f11"],
            importedWorkIds: ["work-partial"],
            syncLagFileIds: ["f10", "f11"]
        ), for: "run-lag")
        mgmtDriver.setRecheckedBatch(ViewThisBatchState(
            runCommandId: "run-lag",
            coverage: .complete,
            status: .ready,
            processedCount: 2,
            addedProjectedFiles: 2,
            totalTargets: 2,
            importedFileTotal: 2,
            importedWorkTotal: 1,
            hasAuthoritativeSummary: true,
            importedFileIds: ["f10", "f11"],
            importedWorkIds: ["work-caught-up"]
        ))
        _ = await host.dispatchActivity(.openViewThisBatch(runCommandId: "run-lag"))
        try await eventually { !batchVC.recheckVisibilityButton.isHidden }
        XCTAssertFalse(batchVC.openImportedWorksButton.isEnabled, "SyncLag must NOT enable Open Imported Works before status == .ready")
        await batchVC.triggerRecheckVisibility()
        try await eventually { batchVC.currentBatch?.status == .ready && batchVC.importedWorksCountLabel.text == "1" }
        XCTAssertTrue(mgmtDriver.activityIntentKinds.contains("recheck_batch_local_visibility"))

        // Case 4 (D06): ResultsExpired explicitly refuses date-guessing and disables Open Imported Works!
        mgmtDriver.setBatchState(ViewThisBatchState(
            runCommandId: "run-expired",
            coverage: .expired,
            status: .resultsExpired,
            processedCount: 10,
            totalTargets: 10
        ), for: "run-expired")
        _ = await host.dispatchActivity(.openViewThisBatch(runCommandId: "run-expired"))
        try await eventually { batchVC.currentBatch?.status == .resultsExpired }
        XCTAssertTrue(batchVC.statusBannerLabel.text?.contains("never guesses") == true)
        XCTAssertFalse(batchVC.openImportedWorksButton.isEnabled)
    }

    // MARK: - Dual Simultaneous NativeVideoBackend Clean Close Contract

    func testDualSimultaneousNativeVideoBackendCleanClose() async throws {
        let mp4A = FileManager.default.temporaryDirectory.appendingPathComponent("trove-p3p4-dual-a-\(UUID().uuidString).mp4")
        let mp4B = FileManager.default.temporaryDirectory.appendingPathComponent("trove-p3p4-dual-b-\(UUID().uuidString).mp4")
        try await VideoFixture.write(to: mp4A)
        try await VideoFixture.write(to: mp4B)
        tempURLs.append(contentsOf: [mp4A, mp4B])

        let splitTab = WorkspaceTab(
            tabId: "tab-dual",
            title: "Dual Video",
            pinState: .unpinned,
            kind: .split(sourceTabId: "recent_imports", sourceViewId: "recent_imports"),
            root: .split(
                id: "split-dual",
                axis: .horizontal,
                ratio: 0.5,
                first: .leaf(Pane(paneId: "pane-media-1", kind: .media(MediaPaneState(
                    binding: nil, positionMs: 0, isPlaying: true, wasPlayingBeforeLeave: false,
                    playerPinned: false, volume: 1.0, userMuted: false
                )))),
                second: .leaf(Pane(paneId: "pane-media-2", kind: .media(MediaPaneState(
                    binding: nil, positionMs: 0, isPlaying: true, wasPlayingBeforeLeave: false,
                    playerPinned: false, volume: 1.0, userMuted: false
                ))))
            )
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "default",
            activeTabId: "tab-dual",
            activeFixedEntry: nil,
            focusedPaneId: "pane-media-1",
            activeAudioPaneId: "pane-media-1",
            iconOnlyTabs: [],
            normalTabs: [],
            unpinnedTabs: ["tab-dual"],
            fixedBottom: [],
            tabs: ["tab-dual": splitTab],
            closed: false
        )
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: ws))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let treeVC = PaneTreeContainerViewController(host: host, layoutChrome: .zeroDividerNet)
        _ = try mountInWindow(treeVC, size: CGSize(width: 1000, height: 600))

        let stage1 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-1"))
        let stage2 = try XCTUnwrap(treeVC.mediaStageController(for: "pane-media-2"))

        try await stage1.attachLocalFileSession(url: mp4A, autoPlay: true)
        try await stage2.attachLocalFileSession(url: mp4B, autoPlay: true)
        XCTAssertNotNil(stage1.videoBackend)
        XCTAssertNotNil(stage2.videoBackend)
        XCTAssertFalse(stage1.videoBackend === stage2.videoBackend)

        // Cooperative close of BOTH simultaneous NativeVideoBackend instances MUST succeed cleanly with ZERO cleanup errors!
        let report = await host.closeAll()
        self.host = nil
        XCTAssertTrue(report.clean, "Dual simultaneous NativeVideoBackend close must have zero cleanup errors: \(report.errors)")
        XCTAssertTrue(report.errors.isEmpty)
        XCTAssertNil(stage1.videoBackend)
        XCTAssertNil(stage2.videoBackend)
    }

    // MARK: 3B-P1-15 & 3B-P1-16: Jobs Succeeded -> "completed" Filter & FocusOrLoadJob Off-Page Loading

    func testJobsSucceededFilterMapsToCompletedAndFocusOrLoadOffPageJob() async throws {
        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            activity: ActivitySnapshot(jobs: [JobRowState(runCommandId: "run-page-1", name: "Page 1 Job")])
        ))
        mgmtDriver.registerOffPageJob(JobRowState(
            runCommandId: "run-offpage-99",
            name: "Off-Page Run Now Job",
            providerId: "provider.alpha",
            progress: JobProgressView(state: .running, phase: "download", displayPercent: 50),
            expanded: false
        ))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let jobsVC = JobsViewController(host: host)
        _ = try mountInWindow(jobsVC, size: CGSize(width: 980, height: 700))

        // Selecting "Succeeded" segment (index 4) MUST dispatch `status_filter == "completed"` (3B-P1-16)!
        jobsVC.statusFilterControl.selectedSegmentIndex = 4
        jobsVC.statusFilterControl.sendActions(for: .valueChanged)
        try await eventually {
            mgmtDriver.lastActivityIntentPayload(kind: "load_jobs")?["status_filter"] as? String == "completed"
        }

        // Jumping to an off-page job dispatches `focus_or_load_job`, loads & expands it, and clears pendingFocusRunCommandId!
        jobsVC.focusJob(runCommandId: "run-offpage-99")
        try await eventually {
            mgmtDriver.activityIntentKinds.contains("focus_or_load_job")
                && jobsVC.currentSnapshot?.jobs.contains(where: { $0.runCommandId == "run-offpage-99" && $0.expanded }) == true
                && jobsVC.pendingFocusRunCommandId == nil
        }
    }

    // MARK: 3B-P1-19: Interactive Swipe-Down Dismissal Closes Editor Driver With Zero Retain Cycle

    func testViewEditorInteractiveSwipeDismissClosesDriverWithoutRetainCycle() async throws {
        let editorSnap = ViewEditorSnapshot(
            originalItemId: "view-swipe-1",
            draft: ViewSpec(name: "Swipe Test", source: .works, presentation: ViewPresentation(layout: .list)),
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: false)
        )
        let editorDriver = ContractViewEditorDriver(initial: editorSnap)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.viewEditorDriverFactory = { _, _ in editorDriver }

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1000, height: 700))

        weak var weakEditor: ViewEditorViewController?
        do {
            let opened = await root.openViewEditor(existingViewId: "view-swipe-1")
            let editor = try XCTUnwrap(opened)
            weakEditor = editor
            editor.loadViewIfNeeded()
            let nav = try XCTUnwrap(editor.navigationController)
            XCTAssertTrue(nav.presentationController?.delegate === editor)

            // Simulate interactive swipe-down dismissal!
            if let pc = nav.presentationController {
                editor.presentationControllerDidDismiss(pc)
            }
            if root.presentedViewController != nil {
                root.dismiss(animated: false)
            }
        }

        try await eventually { editorDriver.isClosed }
        // Verify zero retain cycle keeping ViewEditorViewController alive!
        try await eventually { weakEditor == nil }
    }

    // MARK: 3B-P0-4: Management Auth Revocation & Driver Replacement Clear Cached State & Drop Late Updates

    func testJobStreamPublishesOneAssembledModelAndStopsOnDetach() async throws {
        let a = JobRowState(runCommandId: "a", name: "A")
        let b = JobRowState(runCommandId: "b", name: "B")
        let c = JobRowState(runCommandId: "c", name: "C")
        let initial = ManagementSnapshot(activity: ActivitySnapshot(jobs: [a, b]))
        let expected = ManagementSnapshot(activity: ActivitySnapshot(jobs: [b, c], hasMore: true))
        let driver = ContractManagementDriver(initial: initial)
        let app = P3P4AppDriver(
            workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()),
            connection: P3P4ConnectionDriver(initial: ConnectionSnapshot(phase: .connected))
        )
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        host.attachManagementDriver(driver)
        var observations: [ManagementSnapshot] = []
        _ = host.observeManagement { observations.append($0) }
        driver.emitRows(try driver.snapshot())
        let header = ManagementSnapshot(activity: ActivitySnapshot(hasMore: true))
        let envelope = contractEnvelope(revision: 2, generation: 1, json: try UiJson.encode(header))
        let batch = UiRowBatch(column: nil, beforeCount: 2, afterCount: 2, runs: [
            UiRowRun(start: 1, count: 1, json: nil),
            UiRowRun(start: nil, count: 1, json: try UiJson.encode([c]))
        ])
        driver.emitRows(envelope, base: 1, lists: [batch])
        driver.emitRows(envelope, base: 1, lists: [batch])
        try await eventually { host.managementSnapshot == expected }
        await host.detachManagementSession()
        driver.emitRows(contractEnvelope(revision: 3, generation: 1, json: try UiJson.encode(initial)))
        XCTAssertNil(host.managementSnapshot)
        XCTAssertEqual(observations, [initial, expected])
    }

    func testForegroundRefreshAppliesRustExpiryAndFencesAnOldManagementSession() async throws {
        func snapshot(_ node: String, expired: Bool) -> ManagementSnapshot {
            ManagementSnapshot(nodeId: node, subscriptions: SubscriptionOpsSnapshot(
                nodeId: node, paidSyncPreview: PaidSyncPreviewState(
                    previewId: "preview-\(node)", provider: "provider", accountId: "account",
                    expiresAtMs: 10, complete: true, isExpired: expired
                )
            ))
        }

        let app = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: app)
        self.host = host
        await host.restoreFromBackgroundPaused()
        XCTAssertNil(host.managementDriver)
        let first = ContractManagementDriver(initial: snapshot("A", expired: false))
        let replacement = ContractManagementDriver(initial: snapshot("B", expired: false))
        let gate = ContractReturnBarrier()
        defer { Task { await gate.release() } }
        let stale = contractEnvelope(revision: 99, generation: 1, json: try UiJson.encode(snapshot("A", expired: true)))
        first.onRefresh.withLock {
            $0 = {
                await gate.hold()
                return stale
            }
        }
        host.attachManagementDriver(first)
        await host.pauseAllMediaForBackground()
        let wake = Task { @MainActor in await host.restoreFromBackgroundPaused() }
        try await eventually { first.refreshes.withLock { $0 } == 1 }
        await host.replaceManagementDriver(replacement)
        await gate.release()
        await wake.value
        XCTAssertEqual(host.managementSnapshot, snapshot("B", expired: false))
        let fresh = contractEnvelope(revision: 2, generation: 1, json: try UiJson.encode(snapshot("B", expired: true)))
        replacement.onRefresh.withLock { $0 = { fresh } }
        await host.pauseAllMediaForBackground()
        await host.restoreFromBackgroundPaused()
        XCTAssertEqual(replacement.refreshes.withLock { $0 }, 1)
        XCTAssertEqual(host.managementSnapshot, snapshot("B", expired: true))
        XCTAssertEqual(host.managementSnapshot?.subscriptions.paidSyncPreview?.canApplyPauseMissing, false)
        XCTAssertTrue(replacement.subscriptionIntentKinds.isEmpty)
    }

    func testManagementAuthRevocationAndSessionReplacementClearStateAndDropLateUpdates() async throws {
        let driverA = ContractManagementDriver(initial: ManagementSnapshot(
            nodeId: "node-a",
            workspaceId: "ws-a",
            subscriptions: SubscriptionOpsSnapshot(
                nodeId: "node-a", workspaceId: "ws-a",
                groups: [ProviderGroupState(providerId: "p.a", label: "Provider A", totalSubscriptionCount: 1)]
            )
        ))
        let driverB = ContractManagementDriver(initial: ManagementSnapshot(
            nodeId: "node-b",
            workspaceId: "ws-b",
            subscriptions: SubscriptionOpsSnapshot(
                nodeId: "node-b", workspaceId: "ws-b",
                groups: [ProviderGroupState(providerId: "p.b", label: "Provider B", totalSubscriptionCount: 1)]
            )
        ))
        let connDriver = P3P4ConnectionDriver(initial: ConnectionSnapshot(phase: .connected))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()), connection: connDriver)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        var clearedCount = 0
        _ = host.observeManagementCleared { clearedCount += 1 }

        host.attachManagementDriver(driverA)
        XCTAssertEqual(host.managementSnapshot?.nodeId, "node-a")

        // Replace driver A with driver B -> previous driver closed, cleared notification fired, late A updates dropped!
        await host.replaceManagementDriver(driverB)
        XCTAssertTrue(driverA.isClosed)
        XCTAssertGreaterThanOrEqual(clearedCount, 1)
        XCTAssertEqual(host.managementSnapshot?.nodeId, "node-b")

        // Late snapshot pushed by stale driver A MUST be ignored!
        driverA.updateSnapshot { snap in
            ManagementSnapshot(nodeId: "stale-node-a", workspaceId: snap.workspaceId, subscriptions: snap.subscriptions, routes: snap.routes, activity: snap.activity)
        }
        try await Task.sleep(for: .milliseconds(30))
        XCTAssertEqual(host.managementSnapshot?.nodeId, "node-b")

        // Auth revocation clears cached management snapshot and closes active driver B!
        connDriver.push(ConnectionSnapshot(phase: .unauthorized))
        try await eventually { host.isAuthorizationRevoked && host.managementSnapshot == nil && driverB.isClosed }
    }

    // MARK: Deliverable 8a (F04): Two Distinct Saved Subscription Views & Hiding Progress Releases Live Observer

    func testDistinctComposedSubscriptionViewsAndHidingProgressReleasesLiveObserverWithoutCancellingJob() async throws {
        let obsKey = JobObservationKey(nodeId: "node-1", workspaceId: "default", namespace: "trove", runCommandId: "run-live-1")
        let runningRow = SubscriptionRowState(
            subscriptionId: "sub-alpha",
            revision: 3,
            draft: SubscriptionDraft(
                kind: .publicIdentity,
                title: "Creator Alpha",
                externalId: ExternalId(namespace: "provider.alpha", value: "alpha"),
                sourceProvider: "provider.alpha",
                config: SubscriptionConfig(enabled: true, intervalSecs: 3600, executionNodeId: "node-1")
            ),
            nextRunAtMs: 1_765_000_000_000,
            effectiveRoute: EffectiveRouteDisplay(source: .providerOverride, choice: .node(nodeId: "node-jp"), ready: true),
            activeRunCommandId: "run-live-1",
            liveProgress: SubscriptionLiveProgress(runCommandId: "run-live-1", phase: "download", percent: 42, ratePerSec: 12.4, etaSeconds: 18, stale: false),
            observationKey: obsKey
        )
        let group = ProviderGroupState(
            providerId: "provider.alpha", label: "Provider Alpha", pluginAvailable: true, authorized: true,
            totalSubscriptionCount: 1, entries: [runningRow]
        )

        let fullViewSpec = ViewSpec(
            name: "Full Ops Subscriptions",
            source: .subscriptions,
            presentation: ViewPresentation(
                layout: .list,
                fields: [
                    ViewFieldDisplay(key: "subscription.name", format: .text),
                    ViewFieldDisplay(key: "schedule.nextRun", format: .date),
                    ViewFieldDisplay(key: "route.effective", format: .badge),
                    ViewFieldDisplay(key: "run.progress", format: .progress),
                    ViewFieldDisplay(key: "history.lastStatus", format: .badge),
                ]
            ),
            actions: [
                ViewActionSpec(key: "subscription.runNow", scope: .row),
                ViewActionSpec(key: "subscription.edit", scope: .row),
                ViewActionSpec(key: "subscription.toggleEnabled", scope: .row),
                ViewActionSpec(key: "job.viewResults", scope: .row),
                ViewActionSpec(key: "job.cancel", scope: .row),
            ]
        )
        let compactViewSpec = ViewSpec(
            name: "Minimal Schedule View",
            source: .subscriptions,
            presentation: ViewPresentation(
                layout: .list,
                fields: [
                    ViewFieldDisplay(key: "subscription.name", format: .text),
                    ViewFieldDisplay(key: "schedule.nextRun", format: .date),
                ]
            ),
            actions: [
                ViewActionSpec(key: "subscription.edit", scope: .row),
            ]
        )
        let catalog = ViewListEnvelope(
            builtin: [],
            persisted: [
                ViewRecord(itemId: "sub-view-full", spec: fullViewSpec, enabled: true),
                ViewRecord(itemId: "sub-view-minimal", spec: compactViewSpec, enabled: true),
            ]
        )

        let tabFull = WorkspaceTab(
            tabId: "tab-sub-full", title: "Full Ops", pinState: .normal,
            kind: .independent(viewId: "sub-view-full"),
            root: .leaf(Pane(paneId: "p-sub-full", kind: .view(ViewPaneState(sessionId: "s-sub-full", context: ViewPaneContext(viewId: "sub-view-full")))))
        )
        let tabMinimal = WorkspaceTab(
            tabId: "tab-sub-min", title: "Minimal", pinState: .normal,
            kind: .independent(viewId: "sub-view-minimal"),
            root: .leaf(Pane(paneId: "p-sub-min", kind: .view(ViewPaneState(sessionId: "s-sub-min", context: ViewPaneContext(viewId: "sub-view-minimal")))))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-sub-full", activeFixedEntry: nil,
            focusedPaneId: "p-sub-full", activeAudioPaneId: nil,
            iconOnlyTabs: [], normalTabs: ["tab-sub-full", "tab-sub-min"], unpinnedTabs: [],
            fixedBottom: [], tabs: ["tab-sub-full": tabFull, "tab-sub-min": tabMinimal], closed: false
        )

        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [group])
        ))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: ws), catalog: catalog)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        await host.reloadViewsCatalog()
        host.attachManagementDriver(mgmtDriver)

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 720))

        // 1. Full Ops view renders progress, route, nextRun, Run Now AND acquires live progress observation!
        try await eventually {
            root.subscriptionsController.activeViewConfiguration.viewId == "sub-view-full"
                && root.subscriptionsController.acquiredObservationKeys.contains(obsKey)
        }
        root.subscriptionsController.collectionView.layoutIfNeeded()
        let fullCell = try XCTUnwrap(root.subscriptionsController.collectionView.visibleCells.first(where: { $0 is SubscriptionRowCell }) as? SubscriptionRowCell)
        XCTAssertFalse(fullCell.liveProgressLabel.isHidden)
        XCTAssertFalse(fullCell.routeLabel.isHidden)
        XCTAssertFalse(fullCell.nextRunLabel.isHidden)
        XCTAssertFalse(fullCell.runNowButton.isHidden)
        XCTAssertFalse(fullCell.editButton.isHidden)

        // 2. Switch to Minimal Schedule View (progress column hidden, only Edit action) ->
        //    distinct columns/buttons rendered AND live progress observer released WITHOUT cancelling background job!
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-sub-min"))
        try await eventually {
            root.subscriptionsController.activeViewConfiguration.viewId == "sub-view-minimal"
                && root.subscriptionsController.acquiredObservationKeys.isEmpty
                && mgmtDriver.activityIntentKinds.contains("release_observation")
        }
        root.subscriptionsController.collectionView.layoutIfNeeded()
        let minCell = try XCTUnwrap(root.subscriptionsController.collectionView.visibleCells.first(where: { $0 is SubscriptionRowCell }) as? SubscriptionRowCell)
        XCTAssertTrue(minCell.liveProgressLabel.isHidden, "Minimal view must hide progress column")
        XCTAssertTrue(minCell.routeLabel.isHidden, "Minimal view must hide route column")
        XCTAssertTrue(minCell.runNowButton.isHidden, "Minimal view must hide Run Now action")
        XCTAssertFalse(minCell.nextRunLabel.isHidden, "Minimal view keeps configured nextRunAt column")
        XCTAssertFalse(minCell.editButton.isHidden, "Minimal view keeps configured Edit action")
        XCTAssertFalse(mgmtDriver.activityIntentKinds.contains("cancel_job"), "Releasing progress observer must NEVER cancel running background jobs")
    }

    // MARK: Deliverable 8b (C01/C02/C03/C04): next_run_at, enqueueIfBusy + Withdraw, Indeterminate Warnings, Both Cold-Start Orders

    func testSubscriptionsC01NextRunC02EnqueueIfBusyC03IndeterminateWarningsAndC04BothColdStartOrders() async throws {
        let row = SubscriptionRowState(
            subscriptionId: "sub-busy",
            revision: 7,
            draft: SubscriptionDraft(
                kind: .publicIdentity,
                title: "Busy Creator",
                externalId: ExternalId(namespace: "provider.beta", value: "busy"),
                sourceProvider: "provider.beta",
                config: SubscriptionConfig(enabled: true, intervalSecs: 1800, executionNodeId: "node-1")
            ),
            nextRunAtMs: 1_766_000_000_000,
            effectiveRoute: EffectiveRouteDisplay(source: .providerOverride, choice: .node(nodeId: "n-hk"), ready: true),
            runNow: .deferred(requestId: "req-pending-9", reason: "Queued after active run", blockingRunId: nil, earliestAtMs: nil, pendingWakeup: true),
            canWithdrawPending: true
        )
        let group = ProviderGroupState(
            providerId: "provider.beta", label: "Provider Beta", pluginAvailable: true, authorized: true,
            totalSubscriptionCount: 1, supportsPaidSync: true,
            accounts: [ProviderAccountOption(accountId: "acct-1", provider: "provider.beta", label: "Main Account", enabled: true, credentialReady: true)],
            entries: [row]
        )

        // 1. Cold-start Order A (Routes opens FIRST): hydrates BOTH routes AND provider groups!
        let routesFirstMgmt = ContractManagementDriver(initial: ManagementSnapshot())
        let routesFirstHost = try await UiHostController.open(appDriver: P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace())))
        defer { Task { @MainActor in _ = await routesFirstHost.closeAll() } }
        routesFirstHost.attachManagementDriver(routesFirstMgmt)
        let routesVC = RoutesViewController(host: routesFirstHost)
        routesVC.loadViewIfNeeded()
        await routesVC.hydrateRoutesAndProviders()
        XCTAssertTrue(routesFirstMgmt.routeIntentKinds.contains("load_routes"))
        XCTAssertTrue(routesFirstMgmt.subscriptionIntentKinds.contains("load_provider_groups"))

        // 2. Cold-start Order B (Subscriptions opens FIRST): hydrates BOTH provider groups AND routes,
        //    AND SubscriptionEditorSheet reactively updates route choices when routes arrive!
        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [group]),
            routes: RouteOpsSnapshot(catalog: RouteCatalogSnapshot(directEnabled: true, nodes: [], pools: []))
        ))
        let host = try await UiHostController.open(appDriver: P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace())))
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let subsVC = SubscriptionsViewController(host: host)
        _ = try mountInWindow(subsVC, size: CGSize(width: 1024, height: 700))
        await subsVC.hydrateSubscriptionsAndRoutes()
        XCTAssertTrue(mgmtDriver.subscriptionIntentKinds.contains("load_provider_groups"))
        XCTAssertTrue(mgmtDriver.routeIntentKinds.contains("load_routes"))

        // Verify C01 `next_run_at_ms` renders on row cell!
        subsVC.collectionView.layoutIfNeeded()
        let cell = try XCTUnwrap(subsVC.collectionView.visibleCells.first(where: { $0 is SubscriptionRowCell }) as? SubscriptionRowCell)
        XCTAssertTrue(cell.nextRunLabel.text?.contains("2025-") == true || cell.nextRunLabel.text?.contains("Next run:") == true)
        XCTAssertTrue(cell.nextRunLabel.text?.contains("UTC") == true, "C01 must format next_run_at_ms timestamp")

        // Verify C02 Run Now passes `enqueueIfBusy: true` AND Withdraw Pending dispatches `withdraw_pending_run_now`!
        cell.runNowButton.sendActions(for: .touchUpInside)
        try await eventually {
            mgmtDriver.runNowEnqueueFlags.contains(where: { $0.subscriptionId == "sub-busy" && $0.enqueueIfBusy })
        }
        cell.withdrawPendingButton.sendActions(for: .touchUpInside)
        try await eventually {
            mgmtDriver.subscriptionIntentKinds.contains("withdraw_pending_run_now")
        }

        // Verify C04 reactive route hydration inside SubscriptionEditorSheet when nodes & pools arrive after open!
        let editor = try XCTUnwrap(subsVC.openEditSubscriptionSheet(for: "provider.beta", subscriptionId: "sub-busy"))
        editor.loadViewIfNeeded()
        mgmtDriver.updateSnapshot { old in
            ManagementSnapshot(
                nodeId: old.nodeId, workspaceId: old.workspaceId,
                subscriptions: old.subscriptions,
                routes: RouteOpsSnapshot(catalog: RouteCatalogSnapshot(
                    directEnabled: true,
                    nodes: [RouteNodeDisplay(id: "n-hk", name: "HK Edge", enabled: true, subscriptionId: "route-sub-1")],
                    pools: [RoutePoolDisplay(id: "pool-asia", nodeIds: ["n-hk"], selectedNode: "n-hk")]
                )),
                activity: old.activity
            )
        }
        try await eventually {
            editor.currentRouteChoices.contains(where: { $0.route == .node("n-hk") })
                && editor.currentRouteChoices.contains(where: { $0.route == .pool("pool-asia") })
        }

        // Verify C03 Paid Sync modal surfaces `indeterminate_count` & `warnings` and disables `pause_missing`!
        mgmtDriver.setPaidSyncPreview(PaidSyncPreviewState(
            previewId: "prev-indet-1",
            nodeId: "local",
            workspaceId: "default",
            provider: "provider.beta",
            accountId: "acct-1",
            batchId: "batch-1",
            ruleVersion: 1,
            expiresAtMs: UInt64(Date().timeIntervalSince1970 * 1000) + 60_000,
            complete: true,
            canApplyPauseMissing: false,
            indeterminateCount: 2,
            warnings: ["2 upstream records could not be conclusively mapped"],
            addedCount: 2,
            existingCount: 1,
            conflictCount: 0,
            mayPauseCount: 3
        ))
        let paidModal = try XCTUnwrap(subsVC.openPaidSyncModal(for: "provider.beta"))
        paidModal.loadViewIfNeeded()
        await paidModal.requestPreview()
        try await eventually { paidModal.currentPreview?.previewId == "prev-indet-1" }
        XCTAssertTrue(paidModal.summaryCountsLabel.text?.contains("Indeterminate 2") == true)
        XCTAssertTrue(paidModal.warningBannerLabel.text?.contains("conclusively mapped") == true)
        XCTAssertFalse(paidModal.pauseMissingSwitch.isEnabled, "C03 must disable pause_missing when indeterminate_count > 0")
        await paidModal.confirmApply()
        try await eventually {
            let payload = mgmtDriver.lastSubscriptionIntentPayload(kind: "confirm_apply_paid_sync")
            return (payload?["pause_missing"] as? Bool) == false
        }
    }

    // MARK: Deliverable 8c (D03/D05/D06): Target Stage Meters, Real Pause/Resume, Batch Member Highlights & Pending-Sync

    func testJobsD03TargetStageMetersD05PauseResumeAndD06BatchHighlights() async throws {
        let targetWithStages = JobTargetRowState(
            targetKey: "tgt-video-1",
            name: "Episode 01.mp4",
            mediaKind: "video",
            phase: "transcode",
            unit: "bytes",
            completed: 64 * 1024 * 1024,
            total: 128 * 1024 * 1024,
            percent: 50.0,
            ratePerSec: 8 * 1024 * 1024,
            etaSeconds: 8,
            awaitingDurableReconcile: true,
            stageMeters: [
                StageMeterView(phase: "download", unit: "bytes", completed: 128 * 1024 * 1024, total: 128 * 1024 * 1024, ratePerSec: 12.5 * 1024 * 1024, etaSeconds: 0, etaBasis: "bytes"),
                StageMeterView(phase: "transcode", unit: "items", completed: 50, total: 100, ratePerSec: 2.5, etaSeconds: 20, etaBasis: "items"),
            ]
        )
        let job = JobRowState(
            runCommandId: "run-ctrl-1",
            name: "Multi-Stage Sync",
            providerId: "provider.alpha",
            progress: JobProgressView(state: .running, phase: "transcode", displayPercent: 50, ratePerSec: 8 * 1024 * 1024, etaSeconds: 8),
            expanded: true,
            targets: ["tgt-video-1": targetWithStages],
            supportsPause: true,
            supportsResume: true,
            supportsCancel: true
        )

        let batchCtx = BatchViewOpenContext(
            runCommandId: "run-ctrl-1",
            workIds: ["work-1"],
            batchMemberIds: ["file-new-1"],
            pendingSyncFileIds: ["file-sync-pending-1"]
        )
        let batchViewSnap = ViewSnapshot(
            sessionId: "sess-batch-d06",
            viewId: "batch:run-ctrl-1",
            title: "Batch run-ctrl",
            layout: .list,
            rows: [
                ViewRow(rowId: "row-batch-1", workId: "work-1", title: "Updated Work 1", highlightedMemberIds: ["file-new-1"]),
            ],
            selection: "row-batch-1",
            batchContext: batchCtx
        )

        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            activity: ActivitySnapshot(jobs: [job])
        ))
        mgmtDriver.setBatchState(ViewThisBatchState(
            runCommandId: "run-ctrl-1",
            coverage: .complete,
            status: .ready,
            processedCount: 2,
            addedProjectedFiles: 1,
            totalTargets: 2,
            importedFileTotal: 1,
            importedWorkTotal: 1,
            hasAuthoritativeSummary: true,
            importedFileIds: ["file-new-1"],
            importedWorkIds: ["work-1"]
        ), for: "run-ctrl-1")

        let appDriver = P3P4AppDriver(
            workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()),
            customViews: ["batch:run-ctrl-1": batchViewSnap]
        )
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 720))
        root.showManagementSection(.jobs)
        root.jobsController.collectionView.layoutIfNeeded()

        // 1. D03: Verify JobTargetRowCell renders BOTH stage_meters separately with rates & ETAs + awaiting reconcile badge!
        let targetCell = try XCTUnwrap(root.jobsController.collectionView.visibleCells.first(where: { $0 is JobTargetRowCell }) as? JobTargetRowCell)
        XCTAssertEqual(targetCell.stagesStack.arrangedSubviews.count, 2)
        let stageTexts = targetCell.stagesStack.arrangedSubviews.compactMap { ($0 as? UILabel)?.text }
        XCTAssertTrue(stageTexts.contains(where: { $0.contains("Stage [download]") && $0.contains("MiB/s") }))
        XCTAssertTrue(stageTexts.contains(where: { $0.contains("Stage [transcode]") && $0.contains("2.5 items/s") && $0.contains("ETA 20s") }))
        XCTAssertTrue(targetCell.extraLabel.text?.contains("Awaiting Durable Reconcile") == true)

        // 2. D05: Tap Pause -> real `pauseJob`, then tap Resume -> real `resumeJob`!
        let jobCell = try XCTUnwrap(root.jobsController.collectionView.visibleCells.first(where: { $0 is JobRowCell }) as? JobRowCell)
        jobCell.pauseButton.sendActions(for: .touchUpInside)
        try await eventually {
            mgmtDriver.pausedJobIds == ["run-ctrl-1"]
                && root.jobsController.currentSnapshot?.jobs.first?.progress.state == .paused
        }
        root.jobsController.collectionView.layoutIfNeeded()
        let pausedJobCell = try XCTUnwrap(root.jobsController.collectionView.visibleCells.first(where: { $0 is JobRowCell }) as? JobRowCell)
        XCTAssertTrue(pausedJobCell.resumeButton.isEnabled)
        pausedJobCell.resumeButton.sendActions(for: .touchUpInside)
        try await eventually {
            mgmtDriver.resumedJobIds == ["run-ctrl-1"]
                && root.jobsController.currentSnapshot?.jobs.first?.progress.state == .running
        }

        // 3. D06: Open batch view passes `batchMemberIds` via `openBatchViewWithContext`, and ViewPane + Inspector highlight exact batch members + pending sync!
        let batchVC = await root.jobsController.openViewThisBatch(runCommandId: "run-ctrl-1")
        batchVC.loadViewIfNeeded()
        batchVC.triggerOpenImportedWorks()
        try await eventually {
            appDriver.openedBatchContexts.withLock {
                $0.contains(where: { $0.context.runCommandId == "run-ctrl-1" && $0.context.workIds == ["work-1"] && $0.context.batchMemberIds == ["file-new-1"] })
            }
        }
        try await eventually {
            root.paneTreeController.paneControllers.values.compactMap { $0 as? ViewPaneViewController }.contains(where: { $0.viewId == "batch:run-ctrl-1" })
        }
        let batchPane = try XCTUnwrap(root.paneTreeController.paneControllers.values.compactMap { $0 as? ViewPaneViewController }.first(where: { $0.viewId == "batch:run-ctrl-1" }))
        try await eventually { batchPane.visiblePhaseBannerText?.contains("Pending Sync") == true }
        batchPane.compactListCollectionView.layoutIfNeeded()
        XCTAssertNotNil(findView(withAccessibilityId: "trove.view.batch-highlight.row-batch-1", in: batchPane.compactListCollectionView))
        XCTAssertEqual(batchPane.inspectorController.highlightedMemberIds, ["file-new-1"])
    }

    // MARK: Deliverable 8d (E07 & F04): Incremental Per-Row Diff/Reconfigure Updates With ZERO Full `reloadData()`

    func testJobsAndSubscriptionsPerformIncrementalPerRowUpdatesWithoutFullReloadData() async throws {
        // 1. E07: JobsViewController with 3 jobs (job-1 expanded with targets t-1 & t-2)
        let t1 = JobTargetRowState(targetKey: "t-1", name: "File 1", phase: "download", unit: "bytes", completed: 10, total: 100, percent: 10)
        let t2 = JobTargetRowState(targetKey: "t-2", name: "File 2", phase: "download", unit: "bytes", completed: 20, total: 100, percent: 20)
        let j1 = JobRowState(runCommandId: "job-1", name: "Job 1", progress: JobProgressView(state: .running, phase: "download", displayPercent: 15), expanded: true, targets: ["t-1": t1, "t-2": t2])
        let j2 = JobRowState(runCommandId: "job-2", name: "Job 2", progress: JobProgressView(state: .running, phase: "download", displayPercent: 40))
        let j3 = JobRowState(runCommandId: "job-3", name: "Job 3", progress: JobProgressView(state: .succeeded, phase: "done", displayPercent: 100))

        // 2. F04: SubscriptionsViewController with 3 subscriptions (sub-1, sub-2, sub-3)
        func makeSubRow(_ id: String, percent: UInt32?) -> SubscriptionRowState {
            SubscriptionRowState(
                subscriptionId: id,
                revision: 1,
                draft: SubscriptionDraft(
                    kind: .publicIdentity, title: "Sub \(id)",
                    externalId: ExternalId(namespace: "p.a", value: id),
                    sourceProvider: "p.a", config: SubscriptionConfig(enabled: true, intervalSecs: 3600)
                ),
                liveProgress: percent.map { SubscriptionLiveProgress(runCommandId: "run-\(id)", phase: "download", percent: $0, ratePerSec: nil, etaSeconds: nil, stale: false) }
            )
        }
        let initialGroup = ProviderGroupState(
            providerId: "p.a", label: "Provider A", pluginAvailable: true, authorized: true,
            totalSubscriptionCount: 3, entries: [makeSubRow("sub-1", percent: 10), makeSubRow("sub-2", percent: 20), makeSubRow("sub-3", percent: nil)]
        )

        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [initialGroup]),
            activity: ActivitySnapshot(jobs: [j1, j2, j3])
        ))
        let host = try await UiHostController.open(appDriver: P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace())))
        self.host = host
        host.attachManagementDriver(mgmtDriver)

        let jobsVC = JobsViewController(host: host)
        _ = try mountInWindow(jobsVC, size: CGSize(width: 980, height: 700))
        XCTAssertEqual(jobsVC.fullReloadCount, 0)

        // Progress tick mutating ONLY target `t-1` inside `job-1` -> ONLY `.target("job-1", "t-1")` is reconfigured!
        let t1Ticked = JobTargetRowState(targetKey: "t-1", name: "File 1", phase: "download", unit: "bytes", completed: 55, total: 100, percent: 55)
        let j1Ticked = JobRowState(runCommandId: "job-1", name: "Job 1", progress: j1.progress, expanded: true, targets: ["t-1": t1Ticked, "t-2": t2])
        mgmtDriver.updateSnapshot { old in
            ManagementSnapshot(
                nodeId: old.nodeId, workspaceId: old.workspaceId,
                subscriptions: old.subscriptions, routes: old.routes,
                activity: ActivitySnapshot(jobs: [j1Ticked, j2, j3])
            )
        }
        try await eventually {
            jobsVC.lastReconfiguredItems == [.target(runCommandId: "job-1", targetKey: "t-1")]
        }
        XCTAssertEqual(jobsVC.fullReloadCount, 0, "E07 progress tick must NEVER trigger full table reloadData()")

        // Now verify SubscriptionsViewController incremental per-row reconfigure (F04)!
        let subsVC = SubscriptionsViewController(host: host)
        _ = try mountInWindow(subsVC, size: CGSize(width: 980, height: 700))
        XCTAssertEqual(subsVC.fullReloadCount, 0)

        let updatedGroup = ProviderGroupState(
            providerId: "p.a", label: "Provider A", pluginAvailable: true, authorized: true,
            totalSubscriptionCount: 3, entries: [makeSubRow("sub-1", percent: 10), makeSubRow("sub-2", percent: 75), makeSubRow("sub-3", percent: nil)]
        )
        mgmtDriver.updateSnapshot { old in
            ManagementSnapshot(
                nodeId: old.nodeId, workspaceId: old.workspaceId,
                subscriptions: SubscriptionOpsSnapshot(groups: [updatedGroup]),
                routes: old.routes, activity: old.activity
            )
        }
        try await eventually {
            subsVC.lastReconfiguredItems == [.subscription(providerId: "p.a", subscriptionId: "sub-2")]
        }
        XCTAssertEqual(subsVC.fullReloadCount, 0, "F04 progress tick must NEVER trigger full table reloadData()")
    }

    // MARK: P1-9: Built-In Subscriptions Preset Retains Full Controls While Restricted Custom View Enforces Action Set

    func testP1SubscriptionBuiltInPresetRetainsFullControlsWhileRestrictedCustomViewEnforcesActionSet() async throws {
        let obsKey = JobObservationKey(nodeId: "node-1", workspaceId: "default", namespace: "trove", runCommandId: "run-p19-1")
        let row = SubscriptionRowState(
            subscriptionId: "sub-p19",
            revision: 2,
            draft: SubscriptionDraft(
                kind: .publicIdentity,
                title: "Creator P19",
                externalId: ExternalId(namespace: "provider.alpha", value: "p19"),
                sourceProvider: "provider.alpha",
                config: SubscriptionConfig(enabled: true, intervalSecs: 3600, executionNodeId: "node-1")
            ),
            nextRunAtMs: 1_765_000_000_000,
            effectiveRoute: EffectiveRouteDisplay(source: .providerOverride, choice: .node(nodeId: "n-1"), ready: true),
            activeRunCommandId: "run-p19-1",
            liveProgress: SubscriptionLiveProgress(runCommandId: "run-p19-1", phase: "download", percent: 30, ratePerSec: 8.0, etaSeconds: 10, stale: false),
            canCancelActiveJob: true,
            observationKey: obsKey
        )
        let group = ProviderGroupState(
            providerId: "provider.alpha", label: "Provider Alpha", pluginAvailable: true, authorized: true,
            totalSubscriptionCount: 1, supportsPaidSync: true,
            accounts: [ProviderAccountOption(accountId: "a1", provider: "provider.alpha", label: "Main", enabled: true, credentialReady: true)],
            entries: [row]
        )

        // Built-in `subscriptions` preset matching Rust's `app_builtin_views` (only lists add, syncPaid, runNow):
        let builtinSpec = ViewSpec(
            name: "Subscriptions",
            source: .subscriptions,
            presentation: ViewPresentation(
                layout: .list,
                fields: [
                    ViewFieldDisplay(key: "subscription.name", format: .text),
                    ViewFieldDisplay(key: "subscription.enabled", format: .toggle),
                    ViewFieldDisplay(key: "schedule.nextRun", format: .date),
                    ViewFieldDisplay(key: "run.progress", format: .progress),
                ]
            ),
            actions: [
                ViewActionSpec(key: "subscription.add", scope: .group),
                ViewActionSpec(key: "subscription.syncPaid", scope: .group),
                ViewActionSpec(key: "subscription.runNow", scope: .row),
            ]
        )
        // Restricted custom persisted subscription view: displays `subscription.enabled` column
        // WITHOUT `subscription.toggle_enabled`, WITHOUT `subscription.create`/`add`, WITHOUT `subscription.sync_paid`,
        // WITHOUT `subscription.edit`, WITHOUT `job.cancel` — ONLY `subscription.run_now`!
        let restrictedSpec = ViewSpec(
            name: "Read-Only Status Board",
            source: .subscriptions,
            presentation: ViewPresentation(
                layout: .list,
                fields: [
                    ViewFieldDisplay(key: "subscription.name", format: .text),
                    ViewFieldDisplay(key: "subscription.enabled", format: .toggle),
                    ViewFieldDisplay(key: "schedule.nextRun", format: .date),
                ]
            ),
            actions: [
                ViewActionSpec(key: "subscription.run_now", scope: .row),
            ]
        )
        let catalog = ViewListEnvelope(
            builtin: [AppBuiltinViewPreset(id: "subscriptions", pinState: .iconOnly, spec: builtinSpec)],
            persisted: [ViewRecord(itemId: "sub-restricted", spec: restrictedSpec, enabled: true)]
        )

        let tabBuiltin = WorkspaceTab(
            tabId: "tab-sub-builtin", title: "Subscriptions", pinState: .normal,
            kind: .independent(viewId: "subscriptions"),
            root: .leaf(Pane(paneId: "p-sub-bi", kind: .view(ViewPaneState(sessionId: "s-sub-bi", context: ViewPaneContext(viewId: "subscriptions")))))
        )
        let tabRestricted = WorkspaceTab(
            tabId: "tab-sub-restricted", title: "Status Board", pinState: .normal,
            kind: .independent(viewId: "sub-restricted"),
            root: .leaf(Pane(paneId: "p-sub-rs", kind: .view(ViewPaneState(sessionId: "s-sub-rs", context: ViewPaneContext(viewId: "sub-restricted")))))
        )
        let ws = WorkspaceSnapshot(
            workspaceId: "default", activeTabId: "tab-sub-builtin", activeFixedEntry: nil,
            focusedPaneId: "p-sub-bi", activeAudioPaneId: nil,
            iconOnlyTabs: [], normalTabs: ["tab-sub-builtin", "tab-sub-restricted"], unpinnedTabs: [],
            fixedBottom: [], tabs: ["tab-sub-builtin": tabBuiltin, "tab-sub-restricted": tabRestricted], closed: false
        )

        let mgmtDriver = ContractManagementDriver(initial: ManagementSnapshot(
            subscriptions: SubscriptionOpsSnapshot(groups: [group])
        ))
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: ws), catalog: catalog)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        await host.reloadViewsCatalog()
        host.attachManagementDriver(mgmtDriver)

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 720))

        // 1. Built-in `subscriptions` screen MUST retain ALL standard controls (Add, Paid Sync, Toggle Enabled, Edit, Run Now, View Job, Cancel)!
        try await eventually { root.subscriptionsController.activeViewConfiguration.viewId == "subscriptions" }
        root.subscriptionsController.collectionView.layoutIfNeeded()
        let biHeader = try XCTUnwrap(
            root.subscriptionsController.collectionView.supplementaryView(
                forElementKind: UICollectionView.elementKindSectionHeader,
                at: IndexPath(item: 0, section: 0)
            ) as? ProviderGroupHeaderView
        )
        XCTAssertFalse(biHeader.addButton.isHidden)
        XCTAssertTrue(biHeader.addButton.isEnabled)
        XCTAssertFalse(biHeader.syncPaidButton.isHidden)
        XCTAssertTrue(biHeader.syncPaidButton.isEnabled)

        let biCell = try XCTUnwrap(root.subscriptionsController.collectionView.visibleCells.first(where: { $0 is SubscriptionRowCell }) as? SubscriptionRowCell)
        XCTAssertFalse(biCell.scheduleToggleSwitch.isHidden)
        XCTAssertTrue(biCell.scheduleToggleSwitch.isEnabled, "Built-in subscriptions view must keep enabled toggle interactive")
        XCTAssertFalse(biCell.editButton.isHidden, "Built-in subscriptions view must retain Edit button")
        XCTAssertFalse(biCell.runNowButton.isHidden)
        XCTAssertFalse(biCell.viewJobButton.isHidden, "Built-in subscriptions view must retain View Job button")
        XCTAssertFalse(biCell.cancelRunningJobButton.isHidden, "Built-in subscriptions view must retain Cancel button")

        // 2. Switch to Restricted Custom View -> Add, Paid Sync, Edit, View Job, Cancel hidden/blocked,
        //    AND `scheduleToggleSwitch` is visible (column displayed) but DISABLED (mutation action omitted)!
        _ = await host.dispatchWorkspace(.selectTab(tabId: "tab-sub-restricted"))
        try await eventually { root.subscriptionsController.activeViewConfiguration.viewId == "sub-restricted" }
        root.subscriptionsController.collectionView.layoutIfNeeded()

        let rsHeader = try XCTUnwrap(
            root.subscriptionsController.collectionView.supplementaryView(
                forElementKind: UICollectionView.elementKindSectionHeader,
                at: IndexPath(item: 0, section: 0)
            ) as? ProviderGroupHeaderView
        )
        XCTAssertTrue(rsHeader.addButton.isHidden, "P1-9: Restricted view must hide Provider Add when subscription.create/add omitted")
        XCTAssertTrue(rsHeader.syncPaidButton.isHidden, "P1-9: Restricted view must hide Paid Sync when subscription.sync_paid omitted")
        XCTAssertNil(root.subscriptionsController.openAddSubscriptionSheet(for: "provider.alpha"))
        XCTAssertNil(root.subscriptionsController.openPaidSyncModal(for: "provider.alpha"))

        let rsCell = try XCTUnwrap(root.subscriptionsController.collectionView.visibleCells.first(where: { $0 is SubscriptionRowCell }) as? SubscriptionRowCell)
        XCTAssertFalse(rsCell.scheduleToggleSwitch.isHidden, "Enabled column is configured, so status switch remains visible")
        XCTAssertFalse(rsCell.scheduleToggleSwitch.isEnabled, "P1-9: Toggle MUST be disabled when subscription.toggle_enabled is omitted")
        XCTAssertTrue(rsCell.editButton.isHidden, "P1-9: Edit must be hidden when omitted")
        XCTAssertTrue(rsCell.viewJobButton.isHidden, "P1-9: View Job must be hidden when omitted")
        XCTAssertTrue(rsCell.cancelRunningJobButton.isHidden, "P1-9: Cancel must be hidden when omitted")
        XCTAssertFalse(rsCell.runNowButton.isHidden, "Configured snake_case subscription.run_now must remain visible")

        // Attempting to fire valueChanged on disabled toggle MUST dispatch ZERO toggle_enabled intents!
        rsCell.scheduleToggleSwitch.isOn = false
        rsCell.scheduleToggleSwitch.sendActions(for: .valueChanged)
        try await Task.sleep(for: .milliseconds(30))
        XCTAssertFalse(mgmtDriver.subscriptionIntentKinds.contains("toggle_enabled"),
                       "P1-9: Disabled toggle switch must NEVER dispatch toggle_enabled mutation")
    }

    // MARK: - W3B: Natural-Language View Editor & ⌘K Command Palette Contracts

    func testW3BDeEngineeredViewEditorNaturalLanguageLabelsAndOperators() async throws {
        let initialSpec = ViewSpec(
            name: "Curated Reels",
            source: .works,
            query: AppViewQuery(
                predicate: AppPredicate.combining([
                    .field(FieldPredicate(field: "work.rating100", op: .gte, value: .int(80))),
                    .field(FieldPredicate(field: "work.hasVideo", op: .eq, value: .bool(true))),
                    .field(FieldPredicate(field: "work.tags", op: .contains, value: .string("favorite"))),
                ]),
                groups: ["work.source"],
                orders: [
                    ScopedOrder(scope: [], kind: .field(field: "work.source", direction: .asc)),
                    ScopedOrder(scope: ["work.source"], kind: .field(field: "work.latestImport", direction: .desc)),
                ]
            ),
            presentation: ViewPresentation(
                layout: .list,
                fields: [
                    ViewFieldDisplay(key: "work.title", format: .text),
                    ViewFieldDisplay(key: "work.rating100", format: .rating),
                    ViewFieldDisplay(key: "work.source", format: .text),
                ],
                inspector: ["work.title", "work.latestImport"]
            ),
            actions: [
                ViewActionSpec(key: "work.rate", scope: .row),
                ViewActionSpec(key: "work.clearRating", scope: .row),
            ]
        )
        let editorSnap = ViewEditorSnapshot(
            originalItemId: "view-curated-reels",
            draft: initialSpec,
            permissions: EditorPermissions(canWriteViews: true, canPublishMounts: false),
            orderTargets: [
                OrderTargetDescription(orderIndex: 0, scope: [], sortsGroupField: "work.source", scopeValid: true),
                OrderTargetDescription(orderIndex: 1, scope: ["work.source"], sortsGroupField: nil, scopeValid: true),
            ]
        )
        let editorDriver = ContractViewEditorDriver(initial: editorSnap)
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()))
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host

        let editorVC = ViewEditorViewController(host: host, driver: editorDriver)
        _ = try mountInWindow(editorVC, size: CGSize(width: 980, height: 740))
        try await eventually { editorVC.currentSnapshot?.draft.name == "Curated Reels" }
        editorVC.view.layoutIfNeeded()
        editorVC.ordersTableView.layoutIfNeeded()

        // 1. Predicate operator control uses natural-language labels (NEVER raw `eq`/`gte`/`present`/`missing`)!
        let opLabels = (0..<editorVC.customFilterOpControl.numberOfSegments).compactMap {
            editorVC.customFilterOpControl.titleForSegment(at: $0)
        }
        XCTAssertEqual(opLabels, ["is", "is at least", "contains", "is set", "is empty"])

        // 2. Rendered View Editor text uses clean humanized field & action labels and hides raw dotted keys!
        let rendered = collectAllTextStrings(in: editorVC.view).joined(separator: "\n")
        XCTAssertTrue(rendered.contains("Rating is at least 4★"), "Expected natural-language rating predicate, got:\n\(rendered)")
        XCTAssertTrue(rendered.contains("Has Video is Yes"))
        XCTAssertTrue(rendered.contains("Tags contains \"favorite\""))
        XCTAssertTrue(rendered.contains("Imported"))
        XCTAssertFalse(rendered.contains("work.rating100"), "Raw field key work.rating100 must not appear in View Editor UI")
        XCTAssertFalse(rendered.contains("work.hasVideo"), "Raw field key work.hasVideo must not appear in View Editor UI")
        XCTAssertFalse(rendered.contains("work.latestImport"), "Raw field key work.latestImport must not appear in View Editor UI")
        XCTAssertFalse(rendered.contains("work.clearRating"), "Raw action key work.clearRating must not appear in View Editor UI")
        XCTAssertFalse(rendered.contains("gte"), "Raw operator jargon `gte` must not appear in View Editor UI")
    }

    func testW3BCommandPaletteLiveFuzzyFilterNavigationAndCapabilityGating() async throws {
        let catalog = ViewListEnvelope(
            builtin: [
                AppBuiltinViewPreset(
                    id: "recent_imports",
                    pinState: .iconOnly,
                    spec: ViewSpec(name: "Recent Imports", source: .works, presentation: ViewPresentation(layout: .list))
                ),
            ],
            persisted: [
                ViewRecord(
                    itemId: "view-fav-clips",
                    spec: ViewSpec(name: "Favorite Clips", source: .works, presentation: ViewPresentation(layout: .gallery)),
                    enabled: true
                ),
            ]
        )
        let appDriver = P3P4AppDriver(workspace: P3P4WorkspaceDriver(initial: makeDefaultWorkspace()), catalog: catalog)
        let host = try await UiHostController.open(appDriver: appDriver)
        self.host = host
        await host.reloadViewsCatalog()

        let root = WorkspaceRootViewController(host: host)
        _ = try mountInWindow(root, size: CGSize(width: 1100, height: 740))

        // 1. Open ⌘K Command Palette from WorkspaceRootViewController -> live fuzzy filtering & shortcut badges!
        let palette = root.openCommandPalette()
        palette.view.layoutIfNeeded()
        XCTAssertNotNil(findView(withAccessibilityId: "trove.command-palette", in: root.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.command-palette.input", in: palette.view))
        XCTAssertNotNil(findView(withAccessibilityId: "trove.command-palette.list", in: palette.view))
        XCTAssertFalse(palette.entries.isEmpty)

        palette.updateQuery("favorite clips")
        XCTAssertTrue(palette.entries.contains(where: { $0.id == "view:view-fav-clips" }))

        palette.updateQuery("inspector")
        let inspEntry = try XCTUnwrap(palette.entries.first(where: { $0.id == "layout:toggle_inspector" }))
        XCTAssertEqual(inspEntry.shortcutHint, "⌘I")
        XCTAssertTrue(inspEntry.enabled)

        // Unmatched query displays empty state cleanly!
        palette.updateQuery("zzz-no-such-command-999")
        XCTAssertTrue(palette.entries.isEmpty)
        let emptyLbl = try XCTUnwrap(findView(withAccessibilityId: "trove.command-palette.empty", in: palette.view))
        XCTAssertFalse(emptyLbl.isHidden)

        // Arrow navigation wraps and Enter executes enabled entry & dismisses palette!
        palette.updateQuery("")
        let firstIdx = palette.selectedIndex
        palette.moveSelection(delta: 1)
        XCTAssertNotEqual(palette.selectedIndex, firstIdx)
        palette.moveSelection(delta: -1)
        XCTAssertEqual(palette.selectedIndex, firstIdx)

        palette.updateQuery("favorite clips")
        let executed = palette.executeSelectedEntry()
        XCTAssertTrue(executed)
        XCTAssertNil(root.activeCommandPaletteController, "Executing a palette command must dismiss the modal")
        try await eventually {
            host.workspaceSnapshot?.tabs.values.contains(where: { tab in
                if case let .independent(vid) = tab.kind { return vid == "view-fav-clips" }
                return false
            }) == true
        }

        // 2. Capability & read-only ceiling gating: disabled commands MUST show reason and refuse execution!
        var executedRestrictedCount = 0
        let gatedPalette = CommandPaletteViewController(host: host) {
            CommandPaletteContext(
                capabilities: Capabilities(
                    localLibrary: true,
                    localManagement: false,
                    remoteMedia: false,
                    remoteManagement: false,
                    searchReady: true
                ),
                readOnlyCeiling: true,
                views: [CommandPaletteViewItem(viewId: "recent_imports", title: "Recent Imports")],
                tabs: [],
                activeQuickFilterIds: ["rated_4_plus"],
                activeViewSource: .works,
                inspectorOpen: true,
                canSplitPane: true,
                canClosePane: false,
                canCloseActiveTab: false,
                hasUndoAvailable: true,
                hasSelectedRateableWork: true,
                selectedWorkTitle: "Protected Clip",
                canEditActiveView: true
            )
        }
        gatedPalette.onExecuteAction = { _ in executedRestrictedCount += 1 }
        gatedPalette.loadViewIfNeeded()

        let rate4Idx = try XCTUnwrap(gatedPalette.entries.firstIndex(where: { $0.id == "rating:stars_4" }))
        XCTAssertFalse(gatedPalette.entries[rate4Idx].enabled, "Read-only ceiling must disable rating command")
        XCTAssertNotNil(gatedPalette.entries[rate4Idx].disabledReason)
        XCTAssertFalse(gatedPalette.executeEntry(at: rate4Idx), "Disabled rating entry must refuse execution")

        let undoIdx = try XCTUnwrap(gatedPalette.entries.firstIndex(where: { $0.id == "rating:undo" }))
        XCTAssertFalse(gatedPalette.entries[undoIdx].enabled, "Read-only ceiling must disable undo command")
        XCTAssertFalse(gatedPalette.executeEntry(at: undoIdx))

        if let subsIdx = gatedPalette.entries.firstIndex(where: { $0.id == "mgmt:subscriptions" }) {
            XCTAssertFalse(gatedPalette.entries[subsIdx].enabled, "Missing management capability must disable subscriptions command")
            XCTAssertFalse(gatedPalette.executeEntry(at: subsIdx))
        }
        XCTAssertEqual(executedRestrictedCount, 0)
    }

    private func assertCanonicalUUIDv7(_ value: String, file: StaticString = #filePath, line: UInt = #line) {
        let pattern = #"^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"#
        XCTAssertNotNil(
            value.range(of: pattern, options: .regularExpression),
            "Expected canonical lowercase RFC 9562 UUIDv7, got: \(value)",
            file: file,
            line: line
        )
    }
}

final class UiRowCursorTests: XCTestCase {
    private let stream = UUID().uuidString

    private func row(_ id: String, title: String? = nil) -> ViewRow {
        ViewRow(rowId: id, workId: id, title: title ?? id)
    }

    private func view(_ revision: UInt64, _ rows: [ViewRow], columns: [ColumnState] = []) -> ViewSnapshot {
        ViewSnapshot(sessionId: "s", viewId: "v", title: "View", revision: revision, rows: rows,
                     columnNavigator: ColumnNavigatorSnapshot(columns: columns))
    }

    private func frame(
        _ model: ViewSnapshot, _ base: UInt64? = nil, _ batches: [UiRowBatch] = [],
        generation: UInt64 = 1, session: String? = nil
    ) throws -> UiRowFrame {
        let snapshot = contractEnvelope(revision: model.revision, generation: generation, json: try UiJson.encode(model))
        return UiRowFrame(sessionId: session ?? stream, base: base, snapshot: snapshot, lists: batches)
    }

    private func unexpectedReload() throws -> UiSnapshotEnvelope {
        XCTFail("Valid frames and old deliveries must never request a full snapshot")
        throw UiError(code: .internal, message: "Unexpected reload")
    }

    func testViewAndColumnsApplyAgainstOneImmutableBaseline() throws {
        var reader = UiRowCursor<ViewSnapshot>()
        let a = row("a"), b = row("b"), c = row("c"), d = row("d"), changed = row("b", title: "changed")
        let initial = view(1, [a, b, c], columns: [
            ColumnState(columnIndex: 7, title: "Left", rows: [a]),
            ColumnState(columnIndex: 9, title: "Right")
        ])
        let header = view(2, [], columns: [
            ColumnState(columnIndex: 7, title: "Left"), ColumnState(columnIndex: 9, title: "Right")
        ])
        let expected = view(2, [c, changed, a, d], columns: [
            ColumnState(columnIndex: 7, title: "Left"), ColumnState(columnIndex: 9, title: "Right", rows: [b])
        ])
        let initialFrame = try frame(initial)
        XCTAssertEqual(try reader.receive(initialFrame, reload: unexpectedReload)?.model, initial)
        let delta = try frame(header, 1, [
            UiRowBatch(column: 1, beforeCount: 0, afterCount: 1, runs: [
                UiRowRun(start: nil, count: 1, json: try UiJson.encode([b]))
            ]),
            UiRowBatch(column: nil, beforeCount: 3, afterCount: 4, runs: [
                UiRowRun(start: 2, count: 1, json: nil),
                UiRowRun(start: nil, count: 1, json: try UiJson.encode([changed])),
                UiRowRun(start: 0, count: 1, json: nil),
                UiRowRun(start: nil, count: 1, json: try UiJson.encode([d]))
            ]),
            UiRowBatch(column: 0, beforeCount: 1, afterCount: 0, runs: [])
        ])
        XCTAssertEqual(try reader.receive(delta, reload: unexpectedReload)?.model, expected)
        XCTAssertNil(try reader.receive(delta, reload: unexpectedReload))
        XCTAssertNil(try reader.receive(initialFrame, reload: unexpectedReload))
        XCTAssertNil(try reader.receive(frame(initial, session: "invalid"), reload: unexpectedReload))

        var late = UiRowCursor<ViewSnapshot>()
        let fresh = try frame(view(8, [d]))
        XCTAssertEqual(try late.receive(delta) { fresh.snapshot }?.model, view(8, [d]))
        XCTAssertNil(try late.receive(initialFrame, reload: unexpectedReload))
        XCTAssertEqual(try reader.receive(fresh, reload: unexpectedReload)?.model, view(8, [d]))
    }

    func testBadPlanCannotCommitPartialArraysOrPoisonRetry() throws {
        var reader = UiRowCursor<ViewSnapshot>()
        let first = row("a")
        let column = ColumnState(columnIndex: 8, title: "Left")
        let header = view(2, [], columns: [column])
        let reset = try frame(view(1, [first], columns: [column]))
        _ = try reader.receive(reset, reload: unexpectedReload)
        let root = UiRowBatch(column: nil, beforeCount: 1, afterCount: 1, runs: [
            UiRowRun(start: 0, count: 1, json: nil)
        ])
        let empty = UiRowBatch(column: 0, beforeCount: 0, afterCount: 0, runs: [])
        let bad: [UiRowFrame] = try [
            frame(header, 1, [root]), frame(header, 1, [root, root]),
            frame(header, 1, [root, UiRowBatch(column: 1, beforeCount: 0, afterCount: 0, runs: [])]),
            frame(header, 1, [root, UiRowBatch(column: 0, beforeCount: 1, afterCount: 0, runs: [])]),
            frame(header, 1, [root, UiRowBatch(column: 0, beforeCount: 0, afterCount: 1, runs: [])]),
            frame(header, 1, [root, UiRowBatch(column: 0, beforeCount: 0, afterCount: 1, runs: [
                UiRowRun(start: .max, count: 1, json: nil)
            ])]),
            frame(header, 1, [root, UiRowBatch(column: 0, beforeCount: 0, afterCount: 1, runs: [
                UiRowRun(start: nil, count: 1, json: "[]")
            ])]),
            frame(view(2, [], columns: [ColumnState(columnIndex: 9, title: "Left")]), 1, [root, empty]),
            frame(view(2, [], columns: [ColumnState(columnIndex: 8, title: "Left", path: ["new"])]), 1, [root, empty]),
            frame(view(2, [], columns: [ColumnState(columnIndex: 8, title: "Left", generation: 2)]), 1, [root, empty]),
            frame(view(2, [], columns: [ColumnState(columnIndex: 8, title: "Left", directoryKey: .string("k"))]), 1, [root, empty]),
            frame(view(2, []), 1, [root]),
            frame(view(2, [first], columns: [column]), 1, [root, empty]),
            frame(header, 0, [root, empty]),
            frame(header, 1, [root, empty], generation: 2),
            frame(header, 1, [root, empty], session: UUID().uuidString),
            frame(view(3, [], columns: [column]), 1, [root, empty])
        ]
        for frame in bad {
            XCTAssertThrowsError(try reader.receive(frame) {
                throw UiError(code: .unavailable, message: "No snapshot")
            })
        }
        let valid = try frame(header, 1, [root, empty])
        XCTAssertEqual(try reader.receive(valid, reload: unexpectedReload)?.model, view(2, [first], columns: [column]))
    }

    func testSkippedBaseRecoversAndOlderSessionsCannotReturn() throws {
        var reader = UiRowCursor<ViewSnapshot>()
        _ = try reader.receive(frame(view(1, [])), reload: unexpectedReload)
        let gap = try frame(view(5, []), 4, [UiRowBatch(column: nil, beforeCount: 0, afterCount: 0, runs: [])])
        let authoritative = view(6, [row("six")])
        let snapshot = try frame(authoritative).snapshot
        XCTAssertEqual(try reader.receive(gap) { snapshot }?.model, authoritative)
        XCTAssertNil(try reader.receive(gap, reload: unexpectedReload))
        let replacement = try frame(view(1, [row("next")]), generation: 2)
        XCTAssertEqual(try reader.receive(replacement, reload: unexpectedReload)?.model.rows, [row("next")])
        XCTAssertNil(try reader.receive(frame(view(99, [])), reload: unexpectedReload))
        let next = try frame(view(1, []), session: UUID().uuidString)
        XCTAssertNotNil(try reader.receive(next, reload: unexpectedReload))
        XCTAssertNil(try reader.receive(frame(view(100, []), generation: 3), reload: unexpectedReload))
    }

    func testCoordinatorPaneInstanceIdEnforcesGenerationMonotonicityAndRetirement() throws {
        var reader = UiRowCursor<ViewSnapshot>()
        let firstInstance = UUID().uuidString
        let secondInstance = UUID().uuidString

        let env1 = contractEnvelope(instanceId: firstInstance, revision: 6, generation: 1, json: try UiJson.encode(view(6, [row("a")])))
        let frame1 = UiRowFrame(sessionId: "pane-1", base: nil, snapshot: env1, lists: [])
        XCTAssertEqual(try reader.receive(frame1, reload: unexpectedReload)?.model.rows, [row("a")])

        let env2 = contractEnvelope(instanceId: firstInstance, revision: 1, generation: 2, json: try UiJson.encode(view(1, [row("b")])))
        let frame2 = UiRowFrame(sessionId: "pane-1", base: nil, snapshot: env2, lists: [])
        XCTAssertEqual(try reader.receive(frame2, reload: unexpectedReload)?.model.rows, [row("b")])

        let staleGen = contractEnvelope(instanceId: firstInstance, revision: 99, generation: 1, json: try UiJson.encode(view(99, [])))
        XCTAssertNil(try reader.receive(UiRowFrame(sessionId: "pane-1", base: nil, snapshot: staleGen, lists: []), reload: unexpectedReload))

        let reopenedEnv = contractEnvelope(instanceId: secondInstance, revision: 1, generation: 1, json: try UiJson.encode(view(1, [row("c")])))
        XCTAssertEqual(try reader.receive(UiRowFrame(sessionId: "pane-1", base: nil, snapshot: reopenedEnv, lists: []), reload: unexpectedReload)?.model.rows, [row("c")])

        let retiredEnv = contractEnvelope(instanceId: firstInstance, revision: 100, generation: 3, json: try UiJson.encode(view(100, [])))
        XCTAssertNil(try reader.receive(UiRowFrame(sessionId: "pane-1", base: nil, snapshot: retiredEnv, lists: []), reload: unexpectedReload))
    }
}
