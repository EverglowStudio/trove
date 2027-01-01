import Foundation

// MARK: - Single-Source Generated Rust DTO Aliases (`GeneratedModels.swift`)

/// Re-exported directly from `TroveGeneratedModels` (generated from `crates/trove-ffi/src/ui/schema.rs`).
typealias U64String = TroveGeneratedModels.U64String
typealias U64StringCodec = TroveGeneratedModels.U64StringCodec
typealias UiSnapshotEnvelopeWire = TroveGeneratedModels.UiSnapshotEnvelope
typealias UiDispatchDecisionWire = TroveGeneratedModels.UiDispatchDecision
typealias JSONValue = TroveGeneratedModels.JSONValue
typealias ItemPeerVersion = TroveGeneratedModels.ItemPeerVersion
typealias ItemVersion = TroveGeneratedModels.ItemVersion
typealias ItemReadVersion = TroveGeneratedModels.ItemReadVersion
typealias MediaItemKind = TroveGeneratedModels.MediaItemKind
typealias UiErrorCode = TroveGeneratedModels.UiErrorCode
typealias UiError = TroveGeneratedModels.UiError
typealias UiDebounceDeadline = TroveGeneratedModels.UiDebounceDeadline
typealias WorkspaceDebounceSlot = TroveGeneratedModels.WorkspaceDebounceSlot
typealias ColumnAnchorRestoreTarget = TroveGeneratedModels.ColumnAnchorRestoreTarget
typealias ReadyColumnAnchor = TroveGeneratedModels.ReadyColumnAnchor
typealias FrozenActionTarget = TroveGeneratedModels.FrozenActionTarget
typealias WorkRatingContext = TroveGeneratedModels.WorkRatingContext
typealias CoordinatorSnapshot = TroveGeneratedModels.CoordinatorSnapshot
typealias PaneReconcileSummary = TroveGeneratedModels.PaneReconcileSummary
typealias JournalCommandStatus = TroveGeneratedModels.JournalCommandStatus
typealias OrdinaryJournalEntry = TroveGeneratedModels.OrdinaryJournalEntry
typealias PendingSaveAsKey = TroveGeneratedModels.PendingSaveAsKey
typealias SaveAsCheckpointTicket = TroveGeneratedModels.SaveAsCheckpointTicket
typealias ManagementTransportKind = TroveGeneratedModels.ManagementTransportKind
typealias PendingWorkStatus = TroveGeneratedModels.PendingWorkStatus
typealias PendingWorkRemoval = TroveGeneratedModels.PendingWorkRemoval
typealias PendingWorkTaskRef = TroveGeneratedModels.PendingWorkTaskRef
typealias PendingWorkMeta = TroveGeneratedModels.PendingWorkMeta
typealias PendingWorkSnapshot = TroveGeneratedModels.PendingWorkSnapshot
typealias PendingWorkEvent = TroveGeneratedModels.PendingWorkEvent
typealias PendingWorkUpdate = TroveGeneratedModels.PendingWorkUpdate
typealias ClaimedManagementTask = TroveGeneratedModels.ClaimedManagementTask
typealias PortableManagementSnapshot = TroveGeneratedModels.PortableManagementSnapshot
typealias ManagementTransportRequest = TroveGeneratedModels.ManagementTransportRequest
typealias ManagementTransportResponse = TroveGeneratedModels.ManagementTransportResponse

// MARK: - JSON Coding Helpers

enum UiJson {
    static func encode<T: Encodable>(_ value: T) throws -> String {
        let data = try JSONEncoder().encode(value)
        guard let str = String(data: data, encoding: .utf8) else {
            throw EncodingError.invalidValue(value, .init(codingPath: [], debugDescription: "UTF-8 encode failed"))
        }
        return str
    }

    static func decode<T: Decodable>(_ type: T.Type, from json: String) throws -> T {
        guard let data = json.data(using: .utf8) else {
            throw DecodingError.dataCorrupted(.init(codingPath: [], debugDescription: "Invalid UTF-8 JSON string"))
        }
        return try JSONDecoder().decode(type, from: data)
    }
}

extension MediaItemKind {
    var supportsAudio: Bool {
        self == .video || self == .audio
    }
}

extension UiError: LocalizedError {
    var errorDescription: String? { message }

    init(code: UiErrorCode, message: String) {
        self.init(code: code, message: message, errorId: nil, retryable: false)
    }

    init(code: UiErrorCode, message: String, retryable: Bool) {
        self.init(code: code, message: message, errorId: nil, retryable: retryable)
    }

    init(code: UiErrorCode, message: String, errorId: String?) {
        self.init(code: code, message: message, errorId: errorId, retryable: false)
    }
}

// MARK: - ViewSpec, ViewRecord & Builtin Presets (Shared with Wave 3B View Editor)

typealias SidebarPinState = TroveGeneratedModels.SidebarPinState
typealias ViewLayout = TroveGeneratedModels.ViewLayout
typealias ViewSourceKind = TroveGeneratedModels.ViewSourceKind

/// Mirrors `trove_core::library::views::ViewSource` (PascalCase `kind` tags).
enum ViewSource: Sendable, Codable, Equatable, Hashable {
    case items(types: [String])
    case works
    case directory(viewId: String?, subroot: [String])
    case search
    case similar
    case subscriptions
    case jobs
    case jobTargets

    enum CodingKeys: String, CodingKey {
        case kind, types, subroot
        case viewId = "view_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "Items":
            let types = try c.decodeIfPresent([String].self, forKey: .types) ?? []
            self = .items(types: types)
        case "Works": self = .works
        case "Directory":
            let viewId = try c.decodeIfPresent(String.self, forKey: .viewId)
            let subroot = try c.decodeIfPresent([String].self, forKey: .subroot) ?? []
            self = .directory(viewId: viewId, subroot: subroot)
        case "Search": self = .search
        case "Similar": self = .similar
        case "Subscriptions": self = .subscriptions
        case "Jobs": self = .jobs
        case "JobTargets": self = .jobTargets
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown ViewSource kind \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .items(types):
            try c.encode("Items", forKey: .kind)
            if !types.isEmpty { try c.encode(types, forKey: .types) }
        case .works: try c.encode("Works", forKey: .kind)
        case let .directory(viewId, subroot):
            try c.encode("Directory", forKey: .kind)
            try c.encodeIfPresent(viewId, forKey: .viewId)
            if !subroot.isEmpty { try c.encode(subroot, forKey: .subroot) }
        case .search: try c.encode("Search", forKey: .kind)
        case .similar: try c.encode("Similar", forKey: .kind)
        case .subscriptions: try c.encode("Subscriptions", forKey: .kind)
        case .jobs: try c.encode("Jobs", forKey: .kind)
        case .jobTargets: try c.encode("JobTargets", forKey: .kind)
        }
    }

    var kind: ViewSourceKind {
        switch self {
        case .items: return .items
        case .works: return .works
        case .directory: return .directory
        case .search: return .search
        case .similar: return .similar
        case .subscriptions: return .subscriptions
        case .jobs: return .jobs
        case .jobTargets: return .jobTargets
        }
    }
}

enum FieldFormat: String, Sendable, Codable, Equatable, Hashable {
    case text
    case number
    case rating
    case date
    case duration
    case toggle
    case progress
    case badge
}

enum ActionScope: String, Sendable, Codable, Equatable, Hashable {
    case row
    case group
    case view
}

enum OrderDirection: String, Sendable, Codable, Equatable, Hashable {
    case asc
    case desc
}

enum OrderKind: Sendable, Codable, Equatable, Hashable {
    case field(field: String, direction: OrderDirection)
    case random(seed: String)

    enum CodingKeys: String, CodingKey {
        case kind, field, direction, seed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "field":
            self = .field(
                field: try c.decode(String.self, forKey: .field),
                direction: try c.decode(OrderDirection.self, forKey: .direction)
            )
        case "random":
            self = .random(seed: try c.decode(String.self, forKey: .seed))
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown OrderKind \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .field(field, direction):
            try c.encode("field", forKey: .kind)
            try c.encode(field, forKey: .field)
            try c.encode(direction, forKey: .direction)
        case let .random(seed):
            try c.encode("random", forKey: .kind)
            try c.encode(seed, forKey: .seed)
        }
    }
}

struct ScopedOrder: Sendable, Codable, Equatable, Hashable {
    let scope: [String]
    let kind: OrderKind

    enum CodingKeys: String, CodingKey { case scope, kind }

    init(scope: [String] = [], kind: OrderKind) {
        self.scope = scope
        self.kind = kind
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        scope = try c.decodeIfPresent([String].self, forKey: .scope) ?? []
        kind = try c.decode(OrderKind.self, forKey: .kind)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        if !scope.isEmpty { try c.encode(scope, forKey: .scope) }
        try c.encode(kind, forKey: .kind)
    }
}

enum FieldOp: String, Sendable, Codable, Equatable, Hashable, CaseIterable {
    case eq
    case ne
    case gt
    case gte
    case lt
    case lte
    case `in`
    case contains
    case missing
    case present
}

struct FieldPredicate: Sendable, Codable, Equatable, Hashable {
    let field: String
    let op: FieldOp
    let value: JSONValue?

    enum CodingKeys: String, CodingKey { case field, op, value }

    init(field: String, op: FieldOp, value: JSONValue? = nil) {
        self.field = field
        self.op = op
        self.value = value
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        field = try c.decode(String.self, forKey: .field)
        op = try c.decode(FieldOp.self, forKey: .op)
        value = try c.decodeIfPresent(JSONValue.self, forKey: .value)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(field, forKey: .field)
        try c.encode(op, forKey: .op)
        try c.encodeIfPresent(value, forKey: .value)
    }
}

enum TimeBound: Sendable, Codable, Equatable, Hashable {
    case instantMs(value: Int64)
    case civilDay(year: Int32, month: UInt8, day: UInt8)

    enum CodingKeys: String, CodingKey { case kind, value, year, month, day }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "instant_ms":
            self = .instantMs(value: try c.decode(Int64.self, forKey: .value))
        case "civil_day":
            self = .civilDay(
                year: try c.decode(Int32.self, forKey: .year),
                month: try c.decode(UInt8.self, forKey: .month),
                day: try c.decode(UInt8.self, forKey: .day)
            )
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown TimeBound kind \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .instantMs(value):
            try c.encode("instant_ms", forKey: .kind)
            try c.encode(value, forKey: .value)
        case let .civilDay(year, month, day):
            try c.encode("civil_day", forKey: .kind)
            try c.encode(year, forKey: .year)
            try c.encode(month, forKey: .month)
            try c.encode(day, forKey: .day)
        }
    }
}

struct TimeRangePredicate: Sendable, Codable, Equatable, Hashable {
    let field: String
    let timezone: String
    let start: TimeBound?
    let end: TimeBound?

    enum CodingKeys: String, CodingKey { case field, timezone, start, end }

    init(field: String, timezone: String = "Asia/Shanghai", start: TimeBound? = nil, end: TimeBound? = nil) {
        self.field = field
        self.timezone = timezone
        self.start = start
        self.end = end
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        field = try c.decode(String.self, forKey: .field)
        timezone = try c.decode(String.self, forKey: .timezone)
        start = try c.decodeIfPresent(TimeBound.self, forKey: .start)
        end = try c.decodeIfPresent(TimeBound.self, forKey: .end)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(field, forKey: .field)
        try c.encode(timezone, forKey: .timezone)
        try c.encodeIfPresent(start, forKey: .start)
        try c.encodeIfPresent(end, forKey: .end)
    }
}

/// Composable Boolean filter AST mirroring `trove_core::library::views::AppPredicate` (`#[serde(untagged)]`).
indirect enum AppPredicate: Sendable, Codable, Equatable, Hashable {
    case all([AppPredicate])
    case any([AppPredicate])
    case not(AppPredicate)
    case timeRange(TimeRangePredicate)
    case field(FieldPredicate)

    enum CodingKeys: String, CodingKey {
        case all, any, not
        case timeRange = "time_range"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        if c.contains(.all) {
            self = .all(try c.decode([AppPredicate].self, forKey: .all))
            return
        }
        if c.contains(.any) {
            self = .any(try c.decode([AppPredicate].self, forKey: .any))
            return
        }
        if c.contains(.not) {
            self = .not(try c.decode(AppPredicate.self, forKey: .not))
            return
        }
        if c.contains(.timeRange) {
            self = .timeRange(try c.decode(TimeRangePredicate.self, forKey: .timeRange))
            return
        }
        self = .field(try FieldPredicate(from: decoder))
    }

    func encode(to encoder: Encoder) throws {
        switch self {
        case let .all(items):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(items, forKey: .all)
        case let .any(items):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(items, forKey: .any)
        case let .not(child):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(child, forKey: .not)
        case let .timeRange(range):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(range, forKey: .timeRange)
        case let .field(fp):
            try fp.encode(to: encoder)
        }
    }

    /// Flattens top-level `all([...])` into a linear list for form editing.
    var flattenedClauses: [AppPredicate] {
        switch self {
        case let .all(children): return children
        default: return [self]
        }
    }

    static func combining(_ clauses: [AppPredicate]) -> AppPredicate? {
        switch clauses.count {
        case 0: return nil
        case 1: return clauses[0]
        default: return .all(clauses)
        }
    }

    var displaySummary: String {
        switch self {
        case let .all(children):
            return children.map(\.displaySummary).joined(separator: " AND ")
        case let .any(children):
            return "(" + children.map(\.displaySummary).joined(separator: " OR ") + ")"
        case let .not(child):
            return "NOT (\(child.displaySummary))"
        case let .timeRange(range):
            let s = range.start.map { bound -> String in
                switch bound {
                case let .instantMs(v): return "\(v)ms"
                case let .civilDay(y, m, d): return String(format: "%04d-%02d-%02d", y, m, d)
                }
            } ?? "-∞"
            let e = range.end.map { bound -> String in
                switch bound {
                case let .instantMs(v): return "\(v)ms"
                case let .civilDay(y, m, d): return String(format: "%04d-%02d-%02d", y, m, d)
                }
            } ?? "+∞"
            return "\(range.field) in [\(s), \(e)) (\(range.timezone))"
        case let .field(fp):
            switch fp.op {
            case .missing: return "\(fp.field) is missing"
            case .present: return "\(fp.field) is present"
            default:
                let val: String
                if let v = fp.value {
                    switch v {
                    case let .bool(b): val = b ? "true" : "false"
                    case let .int(i): val = "\(i)"
                    case let .double(d): val = "\(d)"
                    case let .string(s): val = "\"\(s)\""
                    default: val = (try? UiJson.encode(v)) ?? ""
                    }
                } else {
                    val = "null"
                }
                return "\(fp.field) \(fp.op.rawValue) \(val)"
            }
        }
    }
}

/// Optional directory-mount specification mirroring `trove_core::library::views::ViewMountSpec`.
struct ViewMountSpec: Sendable, Codable, Equatable, Hashable {
    let definition: JSONValue
    let matching: JSONValue
    let subroot: [String]
    let publish: Bool

    enum CodingKeys: String, CodingKey {
        case definition, matching, subroot, publish
    }

    init(
        definition: JSONValue = .object([:]),
        matching: JSONValue = .object([:]),
        subroot: [String] = [],
        publish: Bool = false
    ) {
        self.definition = definition
        self.matching = matching
        self.subroot = subroot
        self.publish = publish
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        definition = try c.decode(JSONValue.self, forKey: .definition)
        matching = try c.decode(JSONValue.self, forKey: .matching)
        subroot = try c.decodeIfPresent([String].self, forKey: .subroot) ?? []
        publish = try c.decodeIfPresent(Bool.self, forKey: .publish) ?? false
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(definition, forKey: .definition)
        try c.encode(matching, forKey: .matching)
        if !subroot.isEmpty { try c.encode(subroot, forKey: .subroot) }
        try c.encode(publish, forKey: .publish)
    }

    func with(subroot: [String]? = nil, publish: Bool? = nil) -> ViewMountSpec {
        ViewMountSpec(
            definition: definition,
            matching: matching,
            subroot: subroot ?? self.subroot,
            publish: publish ?? self.publish
        )
    }
}

struct AppViewQuery: Sendable, Codable, Equatable, Hashable {
    let predicate: AppPredicate?
    let groups: [String]
    let orders: [ScopedOrder]
    let groupTz: String?

    enum CodingKeys: String, CodingKey {
        case predicate = "where"
        case groups, orders
        case groupTz = "group_tz"
    }

    init(predicate: AppPredicate? = nil, groups: [String] = [], orders: [ScopedOrder] = [], groupTz: String? = nil) {
        self.predicate = predicate
        self.groups = groups
        self.orders = orders
        self.groupTz = groupTz
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        predicate = try c.decodeIfPresent(AppPredicate.self, forKey: .predicate)
        groups = try c.decodeIfPresent([String].self, forKey: .groups) ?? []
        orders = try c.decodeIfPresent([ScopedOrder].self, forKey: .orders) ?? []
        groupTz = try c.decodeIfPresent(String.self, forKey: .groupTz)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encodeIfPresent(predicate, forKey: .predicate)
        if !groups.isEmpty { try c.encode(groups, forKey: .groups) }
        if !orders.isEmpty { try c.encode(orders, forKey: .orders) }
        try c.encodeIfPresent(groupTz, forKey: .groupTz)
    }
}

struct ViewFieldDisplay: Sendable, Codable, Equatable, Hashable {
    let key: String
    let format: FieldFormat
}

struct ViewPresentation: Sendable, Codable, Equatable, Hashable {
    let layout: ViewLayout
    let fields: [ViewFieldDisplay]
    let inspector: [String]

    enum CodingKeys: String, CodingKey { case layout, fields, inspector }

    init(layout: ViewLayout, fields: [ViewFieldDisplay] = [], inspector: [String] = []) {
        self.layout = layout
        self.fields = fields
        self.inspector = inspector
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        layout = try c.decode(ViewLayout.self, forKey: .layout)
        fields = try c.decodeIfPresent([ViewFieldDisplay].self, forKey: .fields) ?? []
        inspector = try c.decodeIfPresent([String].self, forKey: .inspector) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(layout, forKey: .layout)
        if !fields.isEmpty { try c.encode(fields, forKey: .fields) }
        if !inspector.isEmpty { try c.encode(inspector, forKey: .inspector) }
    }
}

struct ViewActionSpec: Sendable, Codable, Equatable, Hashable {
    let key: String
    let scope: ActionScope
    let input: String?
    let params: [String: JSONValue]

    enum CodingKeys: String, CodingKey { case key, scope, input, params }

    init(key: String, scope: ActionScope, input: String? = nil, params: [String: JSONValue] = [:]) {
        self.key = key
        self.scope = scope
        self.input = input
        self.params = params
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        key = try c.decode(String.self, forKey: .key)
        scope = try c.decode(ActionScope.self, forKey: .scope)
        input = try c.decodeIfPresent(String.self, forKey: .input)
        params = try c.decodeIfPresent([String: JSONValue].self, forKey: .params) ?? [:]
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(key, forKey: .key)
        try c.encode(scope, forKey: .scope)
        try c.encodeIfPresent(input, forKey: .input)
        if !params.isEmpty { try c.encode(params, forKey: .params) }
    }
}

struct ViewSpec: Sendable, Codable, Equatable, Hashable {
    let version: UInt32
    let name: String
    let source: ViewSource
    let query: AppViewQuery
    let presentation: ViewPresentation
    let actions: [ViewActionSpec]
    let mount: ViewMountSpec?

    enum CodingKeys: String, CodingKey { case version, name, source, query, presentation, actions, mount }

    init(
        version: UInt32 = 1,
        name: String,
        source: ViewSource,
        query: AppViewQuery = .init(),
        presentation: ViewPresentation,
        actions: [ViewActionSpec] = [],
        mount: ViewMountSpec? = nil
    ) {
        self.version = version
        self.name = name
        self.source = source
        self.query = query
        self.presentation = presentation
        self.actions = actions
        self.mount = mount
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        version = try c.decode(UInt32.self, forKey: .version)
        name = try c.decode(String.self, forKey: .name)
        source = try c.decode(ViewSource.self, forKey: .source)
        query = try c.decodeIfPresent(AppViewQuery.self, forKey: .query) ?? .init()
        presentation = try c.decode(ViewPresentation.self, forKey: .presentation)
        actions = try c.decodeIfPresent([ViewActionSpec].self, forKey: .actions) ?? []
        mount = try c.decodeIfPresent(ViewMountSpec.self, forKey: .mount)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(version, forKey: .version)
        try c.encode(name, forKey: .name)
        try c.encode(source, forKey: .source)
        try c.encode(query, forKey: .query)
        try c.encode(presentation, forKey: .presentation)
        if !actions.isEmpty { try c.encode(actions, forKey: .actions) }
        try c.encodeIfPresent(mount, forKey: .mount)
    }
}

struct ViewRecord: Sendable, Codable, Equatable, Hashable {
    let itemId: String
    let spec: ViewSpec
    let enabled: Bool

    enum CodingKeys: String, CodingKey {
        case itemId = "item_id"
        case spec, enabled
    }
}

struct AppBuiltinViewPreset: Sendable, Codable, Equatable, Hashable {
    let id: String
    let pinState: SidebarPinState
    let spec: ViewSpec

    enum CodingKeys: String, CodingKey {
        case id
        case pinState = "pin_state"
        case spec
    }
}

struct ViewListEnvelope: Sendable, Codable, Equatable, Hashable {
    let builtin: [AppBuiltinViewPreset]
    let persisted: [ViewRecord]

    init(builtin: [AppBuiltinViewPreset] = [], persisted: [ViewRecord] = []) {
        self.builtin = builtin
        self.persisted = persisted
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        builtin = try c.decodeIfPresent([AppBuiltinViewPreset].self, forKey: .builtin) ?? []
        persisted = try c.decodeIfPresent([ViewRecord].self, forKey: .persisted) ?? []
    }
}

// MARK: - Cursor & Anchor

enum SortAtom: Sendable, Codable, Equatable, Hashable {
    case int(Int64)
    case text(String)
    case bool(Bool)
    case hash(String)
    case missing

    enum CodingKeys: String, CodingKey { case kind, value, hex }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "int": self = .int(try c.decode(Int64.self, forKey: .value))
        case "text": self = .text(try c.decode(String.self, forKey: .value))
        case "bool": self = .bool(try c.decode(Bool.self, forKey: .value))
        case "hash": self = .hash(try c.decode(String.self, forKey: .hex))
        case "missing": self = .missing
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown SortAtom \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .int(v): try c.encode("int", forKey: .kind); try c.encode(v, forKey: .value)
        case let .text(v): try c.encode("text", forKey: .kind); try c.encode(v, forKey: .value)
        case let .bool(v): try c.encode("bool", forKey: .kind); try c.encode(v, forKey: .value)
        case let .hash(h): try c.encode("hash", forKey: .kind); try c.encode(h, forKey: .hex)
        case .missing: try c.encode("missing", forKey: .kind)
        }
    }
}

struct CursorSortKey: Sendable, Codable, Equatable, Hashable {
    let direction: OrderDirection
    let value: SortAtom
}

typealias ViewAnchor = TroveGeneratedModels.ViewAnchor

// MARK: - Workspace & Layout Solver Models

enum FixedBottomEntryKind: String, Sendable, Codable, Equatable, Hashable {
    case routes
    case jobs
}

struct JobsBadge: Sendable, Codable, Equatable, Hashable {
    let activeCount: UInt64
    let hasError: Bool

    enum CodingKeys: String, CodingKey {
        case activeCount = "active_count"
        case hasError = "has_error"
    }

    init(activeCount: UInt64 = 0, hasError: Bool = false) {
        self.activeCount = activeCount
        self.hasError = hasError
    }
}

struct FixedBottomEntry: Sendable, Codable, Equatable, Hashable {
    let kind: FixedBottomEntryKind
    let title: String
    let jobsBadge: JobsBadge?

    enum CodingKeys: String, CodingKey {
        case kind, title
        case jobsBadge = "jobs_badge"
    }
}

typealias SplitAxis = TroveGeneratedModels.SplitAxis
typealias DropEdge = TroveGeneratedModels.DropEdge

struct PaneInspectorSelection: Sendable, Codable, Equatable, Hashable {
    let rowId: String
    let itemId: String?
    let workId: String?
    let fileId: String?

    enum CodingKeys: String, CodingKey {
        case rowId = "row_id"
        case itemId = "item_id"
        case workId = "work_id"
        case fileId = "file_id"
    }
}

struct BatchViewOpenContext: Sendable, Codable, Equatable, Hashable {
    let runCommandId: String
    let workIds: [String]
    let batchMemberIds: [String]
    let pendingSyncFileIds: [String]
    let hasPendingSync: Bool

    enum CodingKeys: String, CodingKey {
        case runCommandId = "run_command_id"
        case workIds = "work_ids"
        case batchMemberIds = "batch_member_ids"
        case pendingSyncFileIds = "pending_sync_file_ids"
        case hasPendingSync = "has_pending_sync"
    }

    init(
        runCommandId: String,
        workIds: [String],
        batchMemberIds: [String] = [],
        pendingSyncFileIds: [String] = [],
        hasPendingSync: Bool? = nil
    ) {
        self.runCommandId = runCommandId
        self.workIds = workIds
        self.batchMemberIds = batchMemberIds
        self.pendingSyncFileIds = pendingSyncFileIds
        self.hasPendingSync = hasPendingSync ?? !pendingSyncFileIds.isEmpty
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        runCommandId = try c.decode(String.self, forKey: .runCommandId)
        workIds = try c.decodeIfPresent([String].self, forKey: .workIds) ?? []
        batchMemberIds = try c.decodeIfPresent([String].self, forKey: .batchMemberIds) ?? []
        pendingSyncFileIds = try c.decodeIfPresent([String].self, forKey: .pendingSyncFileIds) ?? []
        hasPendingSync = try c.decodeIfPresent(Bool.self, forKey: .hasPendingSync) ?? !pendingSyncFileIds.isEmpty
    }
}

struct TargetStatusSnapshot: Sendable, Codable, Equatable, Hashable {
    let libraryNodeId: String
    let workspaceId: String
    let libraryIsRemote: Bool
    let remoteSyncConfigured: Bool
    let remoteSyncNodeId: String?
    let managementNodeId: String?
    let capabilities: Capabilities
    let readOnlyCeiling: Bool
    let canWriteViews: Bool

    enum CodingKeys: String, CodingKey {
        case libraryNodeId = "library_node_id"
        case workspaceId = "workspace_id"
        case libraryIsRemote = "library_is_remote"
        case remoteSyncConfigured = "remote_sync_configured"
        case remoteSyncNodeId = "remote_sync_node_id"
        case managementNodeId = "management_node_id"
        case capabilities
        case readOnlyCeiling = "read_only_ceiling"
        case canWriteViews = "can_write_views"
    }

    init(
        libraryNodeId: String = "local",
        workspaceId: String = "default",
        libraryIsRemote: Bool = false,
        remoteSyncConfigured: Bool = false,
        remoteSyncNodeId: String? = nil,
        managementNodeId: String? = nil,
        capabilities: Capabilities = .init(localLibrary: true, localManagement: false, remoteMedia: false, remoteManagement: false, searchReady: true),
        readOnlyCeiling: Bool = false,
        canWriteViews: Bool = true
    ) {
        self.libraryNodeId = libraryNodeId
        self.workspaceId = workspaceId
        self.libraryIsRemote = libraryIsRemote
        self.remoteSyncConfigured = remoteSyncConfigured
        self.remoteSyncNodeId = remoteSyncNodeId
        self.managementNodeId = managementNodeId
        self.capabilities = capabilities
        self.readOnlyCeiling = readOnlyCeiling
        self.canWriteViews = canWriteViews
    }

    var localManagementAuthorized: Bool { capabilities.localManagement }
    var remoteManagementAuthorized: Bool { capabilities.remoteManagement }
    var remoteSyncAttached: Bool { remoteSyncConfigured }

    var targetSummaryText: String {
        var parts: [String] = []
        let libLabel = libraryIsRemote ? "Remote: \(libraryNodeId)" : "Local: \(libraryNodeId)"
        parts.append(libLabel)
        if remoteSyncConfigured, let syncNode = remoteSyncNodeId, !syncNode.isEmpty {
            parts.append("Sync: \(syncNode)")
        }
        if let mgmtNode = managementNodeId, !mgmtNode.isEmpty {
            parts.append("Mgmt: \(mgmtNode)")
        } else {
            parts.append("Mgmt: None")
        }
        if readOnlyCeiling {
            parts.append("Read-Only")
        }
        return parts.joined(separator: " · ")
    }
}

/// Unified local drag payload bridging `SidebarViewController` (tabs & catalog views)
/// and `PaneTreeContainerViewController` (4-edge split & center-merge drop zones).
enum WorkspaceDragPayload: Sendable, Equatable {
    case pane(sourceTabId: String, sourcePaneId: String)
    case sidebarTab(tabId: String, pinState: SidebarPinState, primaryPaneId: String?)
    case catalogView(viewId: String, title: String)
}

/// Composed-view presentation & action configuration passed from a saved/builtin `trove:view`
/// (`ViewSource.subscriptions`) into `SubscriptionsViewController` (F04).
struct SubscriptionViewConfiguration: Sendable, Equatable {
    static let liveProgressFieldKeys: Set<String> = [
        "run.progress",
        "run.rate",
        "run.eta",
        "run.stage",
    ]

    static let defaultFieldKeys: [String] = [
        "subscription.provider",
        "subscription.name",
        "subscription.enabled",
        "subscription.interval",
        "subscription.kind",
        "schedule.nextRun",
        "schedule.blockedReason",
        "route.configured",
        "route.effective",
        "run.progress",
        "run.rate",
        "run.eta",
        "history.lastRunAt",
        "history.lastImported",
        "history.lastStatus",
    ]

    static let defaultActionKeys: Set<String> = [
        "subscription.add",
        "subscription.create",
        "subscription.edit",
        "subscription.toggleEnabled",
        "subscription.toggle_enabled",
        "subscription.syncPaid",
        "subscription.sync_paid",
        "subscription.runNow",
        "subscription.run_now",
        "job.viewResults",
        "job.view_results",
        "job.cancel",
    ]

    static let defaultAll = SubscriptionViewConfiguration(
        viewId: "subscriptions",
        title: "Subscriptions",
        orderedFieldKeys: defaultFieldKeys,
        enabledActionKeys: defaultActionKeys
    )

    let viewId: String?
    let title: String
    let orderedFieldKeys: [String]
    let visibleFieldKeys: Set<String>
    let enabledActionKeys: Set<String>

    var observesLiveProgress: Bool {
        !visibleFieldKeys.isDisjoint(with: Self.liveProgressFieldKeys)
    }

    var showScheduleColumn: Bool {
        !visibleFieldKeys.isDisjoint(with: ["subscription.interval", "subscription.kind", "subscription.provider", "schedule.blockedReason"])
    }

    var showAccountColumn: Bool {
        !visibleFieldKeys.isDisjoint(with: ["subscription.provider", "subscription.kind", "subscription.interval", "subscription.account"])
    }

    var showNextRunColumn: Bool {
        visibleFieldKeys.contains("schedule.nextRun")
    }

    var showRouteColumn: Bool {
        !visibleFieldKeys.isDisjoint(with: ["route.configured", "route.effective"])
    }

    var showProgressColumn: Bool {
        observesLiveProgress
    }

    var showLastRunColumn: Bool {
        !visibleFieldKeys.isDisjoint(with: ["history.lastRunAt", "history.lastImported", "history.lastStatus"])
    }

    var showAddAction: Bool {
        !enabledActionKeys.isDisjoint(with: ["subscription.add", "subscription.create"])
    }

    var showSyncPaidAction: Bool {
        !enabledActionKeys.isDisjoint(with: ["subscription.syncPaid", "subscription.sync_paid"])
    }

    var canToggleEnabled: Bool {
        !enabledActionKeys.isDisjoint(with: ["subscription.toggleEnabled", "subscription.toggle_enabled"])
    }

    var showToggleAction: Bool {
        canToggleEnabled || visibleFieldKeys.contains("subscription.enabled")
    }

    var showEditAction: Bool {
        enabledActionKeys.contains("subscription.edit")
    }

    var showRunNowAction: Bool {
        !enabledActionKeys.isDisjoint(with: ["subscription.runNow", "subscription.run_now"])
    }

    var showViewJobAction: Bool {
        !enabledActionKeys.isDisjoint(with: ["job.viewResults", "job.view_results", "subscription.viewRuns", "subscription.view_runs"])
    }

    var showCancelJobAction: Bool {
        enabledActionKeys.contains("job.cancel")
    }

    init(
        viewId: String?,
        title: String,
        orderedFieldKeys: [String],
        enabledActionKeys: Set<String>
    ) {
        self.viewId = viewId
        self.title = title
        self.orderedFieldKeys = orderedFieldKeys
        self.visibleFieldKeys = Set(orderedFieldKeys)
        self.enabledActionKeys = enabledActionKeys
    }

    static func from(viewId: String, spec: ViewSpec, isCustomPersisted: Bool = false) -> SubscriptionViewConfiguration {
        let configuredFields = spec.presentation.fields.map(\.key)
        let configuredActions = Set(spec.actions.map(\.key))
        let fields = configuredFields.isEmpty ? defaultFieldKeys : configuredFields
        let actions: Set<String>
        if !isCustomPersisted && viewId == "subscriptions" {
            // Built-in default subscriptions view preserves the full standard action set
            // (Add, Edit, Toggle Enabled, Run Now, Paid Sync, View Job, Cancel).
            actions = defaultActionKeys.union(configuredActions)
        } else if !configuredActions.isEmpty || (isCustomPersisted && !configuredFields.isEmpty) {
            actions = configuredActions
        } else {
            actions = defaultActionKeys
        }
        return SubscriptionViewConfiguration(
            viewId: viewId,
            title: spec.name.isEmpty ? "Subscriptions" : spec.name,
            orderedFieldKeys: fields,
            enabledActionKeys: actions
        )
    }
}

struct ViewPaneContext: Sendable, Codable, Equatable, Hashable {
    let viewId: String
    let layout: ViewLayout?
    let queryOverrideJson: String?
    let columnPath: [String]
    let selection: String?
    let anchor: ViewAnchor?
    let searchQuery: String?
    let batchContext: BatchViewOpenContext?

    enum CodingKeys: String, CodingKey {
        case viewId = "view_id"
        case layout
        case queryOverrideJson = "query_override_json"
        case columnPath = "column_path"
        case selection, anchor
        case searchQuery = "search_query"
        case batchContext = "batch_context"
    }

    init(
        viewId: String,
        layout: ViewLayout? = nil,
        queryOverrideJson: String? = nil,
        columnPath: [String] = [],
        selection: String? = nil,
        anchor: ViewAnchor? = nil,
        searchQuery: String? = nil,
        batchContext: BatchViewOpenContext? = nil
    ) {
        self.viewId = viewId
        self.layout = layout
        self.queryOverrideJson = queryOverrideJson
        self.columnPath = columnPath
        self.selection = selection
        self.anchor = anchor
        self.searchQuery = searchQuery
        self.batchContext = batchContext
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        viewId = try c.decode(String.self, forKey: .viewId)
        layout = try c.decodeIfPresent(ViewLayout.self, forKey: .layout)
        queryOverrideJson = try c.decodeIfPresent(String.self, forKey: .queryOverrideJson)
        columnPath = try c.decodeIfPresent([String].self, forKey: .columnPath) ?? []
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        anchor = try c.decodeIfPresent(ViewAnchor.self, forKey: .anchor)
        searchQuery = try c.decodeIfPresent(String.self, forKey: .searchQuery)
        batchContext = try c.decodeIfPresent(BatchViewOpenContext.self, forKey: .batchContext)
    }
}

struct ViewPaneState: Sendable, Codable, Equatable, Hashable {
    let sessionId: String
    let context: ViewPaneContext
    let inspector: PaneInspectorSelection?
    let searchInputExpanded: Bool
    let listColumnsMinWidth: UInt32?
    let columnDepth: Int

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case context, inspector
        case searchInputExpanded = "search_input_expanded"
        case listColumnsMinWidth = "list_columns_min_width"
        case columnDepth = "column_depth"
    }

    init(
        sessionId: String,
        context: ViewPaneContext,
        inspector: PaneInspectorSelection? = nil,
        searchInputExpanded: Bool = false,
        listColumnsMinWidth: UInt32? = nil,
        columnDepth: Int = 0
    ) {
        self.sessionId = sessionId
        self.context = context
        self.inspector = inspector
        self.searchInputExpanded = searchInputExpanded
        self.listColumnsMinWidth = listColumnsMinWidth
        self.columnDepth = columnDepth
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionId = try c.decode(String.self, forKey: .sessionId)
        context = try c.decode(ViewPaneContext.self, forKey: .context)
        inspector = try c.decodeIfPresent(PaneInspectorSelection.self, forKey: .inspector)
        searchInputExpanded = try c.decodeIfPresent(Bool.self, forKey: .searchInputExpanded) ?? false
        listColumnsMinWidth = try c.decodeIfPresent(UInt32.self, forKey: .listColumnsMinWidth)
        columnDepth = try c.decodeIfPresent(Int.self, forKey: .columnDepth) ?? 0
    }
}

typealias MediaPaneBinding = TroveGeneratedModels.MediaPaneBinding

struct MediaPaneState: Sendable, Codable, Equatable, Hashable {
    let binding: MediaPaneBinding?
    let positionMs: UInt64
    let isPlaying: Bool
    let wasPlayingBeforeLeave: Bool
    let playerPinned: Bool
    let volume: Float
    let userMuted: Bool

    enum CodingKeys: String, CodingKey {
        case binding
        case positionMs = "position_ms"
        case isPlaying = "is_playing"
        case wasPlayingBeforeLeave = "was_playing_before_leave"
        case playerPinned = "player_pinned"
        case volume
        case userMuted = "user_muted"
    }
}

/// Internally tagged `PaneKind` matching Rust `#[serde(tag = "kind", rename_all = "snake_case")]`.
enum PaneKind: Sendable, Codable, Equatable, Hashable {
    case view(ViewPaneState)
    case media(MediaPaneState)

    enum TagKey: String, CodingKey { case kind }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: TagKey.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "view": self = .view(try ViewPaneState(from: decoder))
        case "media": self = .media(try MediaPaneState(from: decoder))
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown PaneKind \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: TagKey.self)
        switch self {
        case let .view(v):
            try c.encode("view", forKey: .kind)
            try v.encode(to: encoder)
        case let .media(m):
            try c.encode("media", forKey: .kind)
            try m.encode(to: encoder)
        }
    }
}

struct Pane: Sendable, Codable, Equatable, Hashable {
    let paneId: String
    let kind: PaneKind

    enum CodingKeys: String, CodingKey {
        case paneId = "pane_id"
        case kind
    }

    var viewState: ViewPaneState? {
        if case let .view(v) = kind { return v }
        return nil
    }

    var mediaState: MediaPaneState? {
        if case let .media(m) = kind { return m }
        return nil
    }
}

/// Internally tagged binary split tree matching Rust `#[serde(tag = "node", rename_all = "snake_case")]`.
indirect enum PaneNode: Sendable, Codable, Equatable, Hashable {
    case leaf(Pane)
    case split(id: String, axis: SplitAxis, ratio: Double, first: PaneNode, second: PaneNode)

    enum CodingKeys: String, CodingKey {
        case node, id, axis, ratio, first, second
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let node = try c.decode(String.self, forKey: .node)
        switch node {
        case "leaf":
            self = .leaf(try Pane(from: decoder))
        case "split":
            self = .split(
                id: try c.decode(String.self, forKey: .id),
                axis: try c.decode(SplitAxis.self, forKey: .axis),
                ratio: try c.decode(Double.self, forKey: .ratio),
                first: try c.decode(PaneNode.self, forKey: .first),
                second: try c.decode(PaneNode.self, forKey: .second)
            )
        default:
            throw DecodingError.dataCorruptedError(forKey: .node, in: c, debugDescription: "Unknown PaneNode \(node)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .leaf(pane):
            try c.encode("leaf", forKey: .node)
            try pane.encode(to: encoder)
        case let .split(id, axis, ratio, first, second):
            try c.encode("split", forKey: .node)
            try c.encode(id, forKey: .id)
            try c.encode(axis, forKey: .axis)
            try c.encode(ratio, forKey: .ratio)
            try c.encode(first, forKey: .first)
            try c.encode(second, forKey: .second)
        }
    }

    func collectPanes() -> [Pane] {
        switch self {
        case let .leaf(pane): return [pane]
        case let .split(_, _, _, first, second): return first.collectPanes() + second.collectPanes()
        }
    }

    func findPane(_ paneId: String) -> Pane? {
        switch self {
        case let .leaf(pane): return pane.paneId == paneId ? pane : nil
        case let .split(_, _, _, first, second): return first.findPane(paneId) ?? second.findPane(paneId)
        }
    }
}

typealias LayoutRect = TroveGeneratedModels.LayoutRect

extension LayoutRect {
    var cgRect: CGRect {
        CGRect(x: x, y: y, width: width, height: height)
    }
}

struct LayoutChrome: Sendable, Codable, Equatable {
    let sidebarWidth: Double
    let dividerThickness: Double
    let outerPadding: Double
    let paneBorder: Double
    let toolbarHeight: Double
    let sectionHeaderHeight: Double
    let listRowHeight: Double
    let minViewWidth: Double
    let minMediaWidth: Double
    let minPaneHeight: Double
    let searchCollapseWidth: Double
    let columnAncestorCollapseWidth: Double

    enum CodingKeys: String, CodingKey {
        case sidebarWidth = "sidebar_width"
        case dividerThickness = "divider_thickness"
        case outerPadding = "outer_padding"
        case paneBorder = "pane_border"
        case toolbarHeight = "toolbar_height"
        case sectionHeaderHeight = "section_header_height"
        case listRowHeight = "list_row_height"
        case minViewWidth = "min_view_width"
        case minMediaWidth = "min_media_width"
        case minPaneHeight = "min_pane_height"
        case searchCollapseWidth = "search_collapse_width"
        case columnAncestorCollapseWidth = "column_ancestor_collapse_width"
    }

    static let net = LayoutChrome(
        sidebarWidth: 0,
        dividerThickness: 1,
        outerPadding: 0,
        paneBorder: 0,
        toolbarHeight: 36,
        sectionHeaderHeight: 24,
        listRowHeight: 36,
        minViewWidth: 300,
        minMediaWidth: 360,
        minPaneHeight: 200,
        searchCollapseWidth: 460,
        columnAncestorCollapseWidth: 560
    )

    static let zeroDividerNet = LayoutChrome(
        sidebarWidth: 0,
        dividerThickness: 0,
        outerPadding: 0,
        paneBorder: 0,
        toolbarHeight: 36,
        sectionHeaderHeight: 24,
        listRowHeight: 36,
        minViewWidth: 300,
        minMediaWidth: 360,
        minPaneHeight: 200,
        searchCollapseWidth: 460,
        columnAncestorCollapseWidth: 560
    )
}

struct PaneDegradation: Sendable, Codable, Equatable, Hashable {
    let collapsedSearchAndSecondaryTools: Bool
    let collapsedSecondaryListColumns: Bool
    let collapsedDistantAncestorColumns: Bool
    let stackedHidden: Bool

    enum CodingKeys: String, CodingKey {
        case collapsedSearchAndSecondaryTools = "collapsed_search_and_secondary_tools"
        case collapsedSecondaryListColumns = "collapsed_secondary_list_columns"
        case collapsedDistantAncestorColumns = "collapsed_distant_ancestor_columns"
        case stackedHidden = "stacked_hidden"
    }

    static let none = PaneDegradation(
        collapsedSearchAndSecondaryTools: false,
        collapsedSecondaryListColumns: false,
        collapsedDistantAncestorColumns: false,
        stackedHidden: false
    )
}

struct StackedSubtree: Sendable, Codable, Equatable, Hashable {
    let splitId: String
    let paneIds: [String]
    let activePaneId: String

    enum CodingKeys: String, CodingKey {
        case splitId = "split_id"
        case paneIds = "pane_ids"
        case activePaneId = "active_pane_id"
    }
}

struct ComputedPaneLayout: Sendable, Codable, Equatable, Hashable {
    let paneId: String
    let frame: LayoutRect
    let contentFrame: LayoutRect
    let degradation: PaneDegradation

    enum CodingKeys: String, CodingKey {
        case paneId = "pane_id"
        case frame
        case contentFrame = "content_frame"
        case degradation
    }
}

struct ComputedDivider: Sendable, Codable, Equatable, Hashable {
    let splitId: String
    let axis: SplitAxis
    let frame: LayoutRect

    enum CodingKeys: String, CodingKey {
        case splitId = "split_id"
        case axis, frame
    }
}

struct DegradationState: Sendable, Codable, Equatable, Hashable {
    let anySearchCollapsed: Bool
    let anyListColumnsCollapsed: Bool
    let anyAncestorColumnsCollapsed: Bool
    let stackedSubtrees: [StackedSubtree]

    enum CodingKeys: String, CodingKey {
        case anySearchCollapsed = "any_search_collapsed"
        case anyListColumnsCollapsed = "any_list_columns_collapsed"
        case anyAncestorColumnsCollapsed = "any_ancestor_columns_collapsed"
        case stackedSubtrees = "stacked_subtrees"
    }

    init(
        anySearchCollapsed: Bool = false,
        anyListColumnsCollapsed: Bool = false,
        anyAncestorColumnsCollapsed: Bool = false,
        stackedSubtrees: [StackedSubtree] = []
    ) {
        self.anySearchCollapsed = anySearchCollapsed
        self.anyListColumnsCollapsed = anyListColumnsCollapsed
        self.anyAncestorColumnsCollapsed = anyAncestorColumnsCollapsed
        self.stackedSubtrees = stackedSubtrees
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        anySearchCollapsed = try c.decodeIfPresent(Bool.self, forKey: .anySearchCollapsed) ?? false
        anyListColumnsCollapsed = try c.decodeIfPresent(Bool.self, forKey: .anyListColumnsCollapsed) ?? false
        anyAncestorColumnsCollapsed = try c.decodeIfPresent(Bool.self, forKey: .anyAncestorColumnsCollapsed) ?? false
        stackedSubtrees = try c.decodeIfPresent([StackedSubtree].self, forKey: .stackedSubtrees) ?? []
    }
}

struct ComputedLayout: Sendable, Codable, Equatable, Hashable {
    let contentBounds: LayoutRect
    let panes: [String: ComputedPaneLayout]
    let dividers: [ComputedDivider]
    let degradation: DegradationState

    enum CodingKeys: String, CodingKey {
        case contentBounds = "content_bounds"
        case panes, dividers, degradation
    }
}

typealias LayoutResult = ComputedLayout

enum TabKind: Sendable, Codable, Equatable, Hashable {
    case independent(viewId: String)
    case split(sourceTabId: String, sourceViewId: String)

    enum CodingKeys: String, CodingKey {
        case kind
        case viewId = "view_id"
        case sourceTabId = "source_tab_id"
        case sourceViewId = "source_view_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "independent":
            self = .independent(viewId: try c.decode(String.self, forKey: .viewId))
        case "split":
            self = .split(
                sourceTabId: try c.decode(String.self, forKey: .sourceTabId),
                sourceViewId: try c.decode(String.self, forKey: .sourceViewId)
            )
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown TabKind \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .independent(viewId):
            try c.encode("independent", forKey: .kind)
            try c.encode(viewId, forKey: .viewId)
        case let .split(sourceTabId, sourceViewId):
            try c.encode("split", forKey: .kind)
            try c.encode(sourceTabId, forKey: .sourceTabId)
            try c.encode(sourceViewId, forKey: .sourceViewId)
        }
    }
}

struct WorkspaceTab: Sendable, Codable, Equatable, Hashable {
    let tabId: String
    let title: String
    let pinState: SidebarPinState
    let kind: TabKind
    let root: PaneNode
    let maximizedPaneId: String?
    let stackedSelections: [String: String]

    enum CodingKeys: String, CodingKey {
        case tabId = "tab_id"
        case title
        case pinState = "pin_state"
        case kind, root
        case maximizedPaneId = "maximized_pane_id"
        case stackedSelections = "stacked_selections"
    }

    var isSplitTab: Bool {
        if case .split = kind { return true }
        if case .split = root { return true }
        return false
    }

    init(
        tabId: String,
        title: String,
        pinState: SidebarPinState,
        kind: TabKind,
        root: PaneNode,
        maximizedPaneId: String? = nil,
        stackedSelections: [String: String] = [:]
    ) {
        self.tabId = tabId
        self.title = title
        self.pinState = pinState
        self.kind = kind
        self.root = root
        self.maximizedPaneId = maximizedPaneId
        self.stackedSelections = stackedSelections
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        tabId = try c.decode(String.self, forKey: .tabId)
        title = try c.decode(String.self, forKey: .title)
        pinState = try c.decode(SidebarPinState.self, forKey: .pinState)
        kind = try c.decode(TabKind.self, forKey: .kind)
        root = try c.decode(PaneNode.self, forKey: .root)
        maximizedPaneId = try c.decodeIfPresent(String.self, forKey: .maximizedPaneId)
        stackedSelections = try c.decodeIfPresent([String: String].self, forKey: .stackedSelections) ?? [:]
    }
}

typealias TabState = WorkspaceTab

/// Projected 3-state sidebar model derived directly from `WorkspaceSnapshot`.
struct SidebarState: Sendable, Equatable, Hashable {
    let iconOnlyTabs: [WorkspaceTab]
    let normalTabs: [WorkspaceTab]
    let unpinnedTabs: [WorkspaceTab]
    let fixedBottom: [FixedBottomEntry]
    let activeTabId: String
    let activeFixedEntry: FixedBottomEntryKind?
}

struct WorkspaceSnapshot: Sendable, Codable, Equatable, Hashable {
    let workspaceId: String
    let activeTabId: String
    let activeFixedEntry: FixedBottomEntryKind?
    let focusedPaneId: String?
    let activeAudioPaneId: String?
    let iconOnlyTabs: [String]
    let normalTabs: [String]
    let unpinnedTabs: [String]
    let fixedBottom: [FixedBottomEntry]
    let tabs: [String: WorkspaceTab]
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case workspaceId = "workspace_id"
        case activeTabId = "active_tab_id"
        case activeFixedEntry = "active_fixed_entry"
        case focusedPaneId = "focused_pane_id"
        case activeAudioPaneId = "active_audio_pane_id"
        case iconOnlyTabs = "icon_only_tabs"
        case normalTabs = "normal_tabs"
        case unpinnedTabs = "unpinned_tabs"
        case fixedBottom = "fixed_bottom"
        case tabs, closed
    }

    var activeTab: WorkspaceTab? { tabs[activeTabId] }

    var sidebar: SidebarState {
        SidebarState(
            iconOnlyTabs: iconOnlyTabs.compactMap { tabs[$0] },
            normalTabs: normalTabs.compactMap { tabs[$0] },
            unpinnedTabs: unpinnedTabs.compactMap { tabs[$0] },
            fixedBottom: fixedBottom,
            activeTabId: activeTabId,
            activeFixedEntry: activeFixedEntry
        )
    }

    func allPaneIds() -> Set<String> {
        var ids: Set<String> = []
        for tab in tabs.values {
            for pane in tab.root.collectPanes() {
                ids.insert(pane.paneId)
            }
        }
        return ids
    }
}

enum WorkspaceIntent: Sendable, Encodable, Equatable {
    case selectTab(tabId: String)
    case selectFixedBottom(entry: FixedBottomEntryKind)
    case updateJobsBadge(badge: JobsBadge)
    case addViewTab(tabId: String, viewId: String, title: String, layout: ViewLayout?, select: Bool)
    case setTabPinState(tabId: String, pinState: SidebarPinState, targetIndex: Int?)
    case reorderTabInSection(tabId: String, targetIndex: Int)
    case singleClickRow(tabId: String, paneId: String, selection: PaneInspectorSelection)
    case updateViewContext(tabId: String, paneId: String, context: ViewPaneContext)
    case doubleClickMedia(tabId: String, paneId: String, media: MediaPaneBinding)
    case setPlayerPinned(tabId: String, paneId: String, pinned: Bool)
    case updateMediaPlayback(tabId: String, paneId: String, positionMs: UInt64, isPlaying: Bool)
    case updateMediaKind(tabId: String, paneId: String, mediaKind: MediaItemKind)
    case updateMediaStageState(
        tabId: String,
        paneId: String,
        mediaGeneration: UInt64,
        binding: MediaPaneBinding?,
        mediaKind: MediaItemKind,
        positionMs: UInt64,
        isPlaying: Bool,
        activateAudio: Bool,
        positionIsExplicit: Bool = false,
        restorePending: Bool = false
    )
    case focusPane(tabId: String, paneId: String)
    case activateAudioPane(tabId: String, paneId: String)
    case setMediaVolume(tabId: String, paneId: String, volume: Float)
    case setMediaUserMuted(tabId: String, paneId: String, muted: Bool)
    case mergePaneToCenter(sourceTabId: String, sourcePaneId: String, targetTabId: String, targetPaneId: String)
    case splitPaneAtEdge(sourceTabId: String, sourcePaneId: String, targetTabId: String, targetPaneId: String, edge: DropEdge)
    case resizeSplit(tabId: String, splitId: String, ratio: Double, commit: Bool)
    case equalizeSplits(tabId: String)
    case maximizePane(tabId: String, paneId: String)
    case restoreMaximizedPane(tabId: String)
    case selectStackedPane(tabId: String, splitId: String, paneId: String)
    case closeTab(tabId: String)
    case closeWorkspace

    enum CodingKeys: String, CodingKey {
        case kind, entry, badge, title, layout, select, selection, context, media, binding, pinned, volume, muted, edge, ratio, commit
        case tabId = "tab_id"
        case viewId = "view_id"
        case pinState = "pin_state"
        case targetIndex = "target_index"
        case paneId = "pane_id"
        case positionMs = "position_ms"
        case isPlaying = "is_playing"
        case mediaKind = "media_kind"
        case mediaGeneration = "media_generation"
        case activateAudio = "activate_audio"
        case positionIsExplicit = "position_is_explicit"
        case restorePending = "restore_pending"
        case sourceTabId = "source_tab_id"
        case sourcePaneId = "source_pane_id"
        case targetTabId = "target_tab_id"
        case targetPaneId = "target_pane_id"
        case splitId = "split_id"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .selectTab(tabId):
            try c.encode("select_tab", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
        case let .selectFixedBottom(entry):
            try c.encode("select_fixed_bottom", forKey: .kind)
            try c.encode(entry, forKey: .entry)
        case let .updateJobsBadge(badge):
            try c.encode("update_jobs_badge", forKey: .kind)
            try c.encode(badge, forKey: .badge)
        case let .addViewTab(tabId, viewId, title, layout, select):
            try c.encode("add_view_tab", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(viewId, forKey: .viewId)
            try c.encode(title, forKey: .title)
            try c.encode(layout, forKey: .layout)
            try c.encode(select, forKey: .select)
        case let .setTabPinState(tabId, pinState, targetIndex):
            try c.encode("set_tab_pin_state", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(pinState, forKey: .pinState)
            try c.encode(targetIndex, forKey: .targetIndex)
        case let .reorderTabInSection(tabId, targetIndex):
            try c.encode("reorder_tab_in_section", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(targetIndex, forKey: .targetIndex)
        case let .singleClickRow(tabId, paneId, selection):
            try c.encode("single_click_row", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(selection, forKey: .selection)
        case let .updateViewContext(tabId, paneId, context):
            try c.encode("update_view_context", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(context, forKey: .context)
        case let .doubleClickMedia(tabId, paneId, media):
            try c.encode("double_click_media", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(media, forKey: .media)
        case let .setPlayerPinned(tabId, paneId, pinned):
            try c.encode("set_player_pinned", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(pinned, forKey: .pinned)
        case let .updateMediaPlayback(tabId, paneId, positionMs, isPlaying):
            try c.encode("update_media_playback", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(positionMs, forKey: .positionMs)
            try c.encode(isPlaying, forKey: .isPlaying)
        case let .updateMediaKind(tabId, paneId, mediaKind):
            try c.encode("update_media_kind", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(mediaKind, forKey: .mediaKind)
        case let .updateMediaStageState(tabId, paneId, mediaGeneration, binding, mediaKind, positionMs, isPlaying, activateAudio, positionIsExplicit, restorePending):
            try c.encode("update_media_stage_state", forKey: .kind)
            try U64StringCodec.encode(mediaGeneration, to: &c, forKey: .mediaGeneration)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encodeIfPresent(binding, forKey: .binding)
            try c.encode(mediaKind, forKey: .mediaKind)
            try c.encode(positionMs, forKey: .positionMs)
            try c.encode(isPlaying, forKey: .isPlaying)
            try c.encode(activateAudio, forKey: .activateAudio)
            if positionIsExplicit {
                try c.encode(true, forKey: .positionIsExplicit)
            }
            if restorePending {
                try c.encode(true, forKey: .restorePending)
            }
        case let .focusPane(tabId, paneId):
            try c.encode("focus_pane", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
        case let .activateAudioPane(tabId, paneId):
            try c.encode("activate_audio_pane", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
        case let .setMediaVolume(tabId, paneId, volume):
            try c.encode("set_media_volume", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(volume, forKey: .volume)
        case let .setMediaUserMuted(tabId, paneId, muted):
            try c.encode("set_media_user_muted", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(muted, forKey: .muted)
        case let .mergePaneToCenter(sourceTabId, sourcePaneId, targetTabId, targetPaneId):
            try c.encode("merge_pane_to_center", forKey: .kind)
            try c.encode(sourceTabId, forKey: .sourceTabId)
            try c.encode(sourcePaneId, forKey: .sourcePaneId)
            try c.encode(targetTabId, forKey: .targetTabId)
            try c.encode(targetPaneId, forKey: .targetPaneId)
        case let .splitPaneAtEdge(sourceTabId, sourcePaneId, targetTabId, targetPaneId, edge):
            try c.encode("split_pane_at_edge", forKey: .kind)
            try c.encode(sourceTabId, forKey: .sourceTabId)
            try c.encode(sourcePaneId, forKey: .sourcePaneId)
            try c.encode(targetTabId, forKey: .targetTabId)
            try c.encode(targetPaneId, forKey: .targetPaneId)
            try c.encode(edge, forKey: .edge)
        case let .resizeSplit(tabId, splitId, ratio, commit):
            try c.encode("resize_split", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(splitId, forKey: .splitId)
            try c.encode(ratio, forKey: .ratio)
            try c.encode(commit, forKey: .commit)
        case let .equalizeSplits(tabId):
            try c.encode("equalize_splits", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
        case let .maximizePane(tabId, paneId):
            try c.encode("maximize_pane", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(paneId, forKey: .paneId)
        case let .restoreMaximizedPane(tabId):
            try c.encode("restore_maximized_pane", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
        case let .selectStackedPane(tabId, splitId, paneId):
            try c.encode("select_stacked_pane", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
            try c.encode(splitId, forKey: .splitId)
            try c.encode(paneId, forKey: .paneId)
        case let .closeTab(tabId):
            try c.encode("close_tab", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
        case .closeWorkspace:
            try c.encode("close_workspace", forKey: .kind)
        }
    }
}

/// Ordered work directives mirrored onto the workspace coordinator facts stream as `work.<tag>`.
enum WorkspaceWorkDirective: Sendable, Decodable, Equatable {
    case muteAudioPane(paneId: String)
    case applyAudioState(paneId: String, volume: Float, effectiveMuted: Bool)
    case stopAudioTrack(paneId: String)
    case pauseMediaPane(paneId: String)
    case resumeMediaPane(paneId: String, positionMs: UInt64)
    case openMediaInPane(tabId: String, paneId: String, media: MediaPaneBinding)
    case cloneViewSession(fromSessionId: String, toSessionId: String, context: ViewPaneContext)
    case drainTabResources(tabId: String, paneIds: [String], viewSessionIds: [String], mediaPaneIds: [String])
    case drainAllSessions(paneIds: [String], viewSessionIds: [String], mediaPaneIds: [String])
    case persistWorkspace
    case unknown(kind: String)

    enum CodingKeys: String, CodingKey {
        case kind, volume, media, context
        case paneId = "pane_id"
        case effectiveMuted = "effective_muted"
        case positionMs = "position_ms"
        case tabId = "tab_id"
        case fromSessionId = "from_session_id"
        case toSessionId = "to_session_id"
        case paneIds = "pane_ids"
        case viewSessionIds = "view_session_ids"
        case mediaPaneIds = "media_pane_ids"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "mute_audio_pane":
            self = .muteAudioPane(paneId: try c.decode(String.self, forKey: .paneId))
        case "apply_audio_state":
            self = .applyAudioState(
                paneId: try c.decode(String.self, forKey: .paneId),
                volume: try c.decode(Float.self, forKey: .volume),
                effectiveMuted: try c.decode(Bool.self, forKey: .effectiveMuted)
            )
        case "stop_audio_track":
            self = .stopAudioTrack(paneId: try c.decode(String.self, forKey: .paneId))
        case "pause_media_pane":
            self = .pauseMediaPane(paneId: try c.decode(String.self, forKey: .paneId))
        case "resume_media_pane":
            self = .resumeMediaPane(
                paneId: try c.decode(String.self, forKey: .paneId),
                positionMs: try c.decode(UInt64.self, forKey: .positionMs)
            )
        case "open_media_in_pane":
            self = .openMediaInPane(
                tabId: try c.decode(String.self, forKey: .tabId),
                paneId: try c.decode(String.self, forKey: .paneId),
                media: try c.decode(MediaPaneBinding.self, forKey: .media)
            )
        case "clone_view_session":
            self = .cloneViewSession(
                fromSessionId: try c.decode(String.self, forKey: .fromSessionId),
                toSessionId: try c.decode(String.self, forKey: .toSessionId),
                context: try c.decode(ViewPaneContext.self, forKey: .context)
            )
        case "drain_tab_resources":
            self = .drainTabResources(
                tabId: try c.decode(String.self, forKey: .tabId),
                paneIds: try c.decodeIfPresent([String].self, forKey: .paneIds) ?? [],
                viewSessionIds: try c.decodeIfPresent([String].self, forKey: .viewSessionIds) ?? [],
                mediaPaneIds: try c.decodeIfPresent([String].self, forKey: .mediaPaneIds) ?? []
            )
        case "drain_all_sessions":
            self = .drainAllSessions(
                paneIds: try c.decodeIfPresent([String].self, forKey: .paneIds) ?? [],
                viewSessionIds: try c.decodeIfPresent([String].self, forKey: .viewSessionIds) ?? [],
                mediaPaneIds: try c.decodeIfPresent([String].self, forKey: .mediaPaneIds) ?? []
            )
        case "persist_workspace":
            self = .persistWorkspace
        default:
            self = .unknown(kind: kind)
        }
    }
}

// MARK: - View Session Models

enum ViewPhase: Sendable, Codable, Equatable, Hashable {
    case idle
    case loading
    case ready
    case empty
    case indexPreparing
    case indexCatchingUp
    case disconnected
    case stale
    case permissionDenied
    case error(UiError)
    case closed

    enum CodingKeys: String, CodingKey { case phase, error }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let phase = try c.decode(String.self, forKey: .phase)
        switch phase {
        case "idle": self = .idle
        case "loading": self = .loading
        case "ready": self = .ready
        case "empty": self = .empty
        case "index_preparing": self = .indexPreparing
        case "index_catching_up": self = .indexCatchingUp
        case "disconnected": self = .disconnected
        case "stale": self = .stale
        case "permission_denied": self = .permissionDenied
        case "error": self = .error(try c.decode(UiError.self, forKey: .error))
        case "closed": self = .closed
        default: throw DecodingError.dataCorruptedError(forKey: .phase, in: c, debugDescription: "Unknown ViewPhase \(phase)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .idle: try c.encode("idle", forKey: .phase)
        case .loading: try c.encode("loading", forKey: .phase)
        case .ready: try c.encode("ready", forKey: .phase)
        case .empty: try c.encode("empty", forKey: .phase)
        case .indexPreparing: try c.encode("index_preparing", forKey: .phase)
        case .indexCatchingUp: try c.encode("index_catching_up", forKey: .phase)
        case .disconnected: try c.encode("disconnected", forKey: .phase)
        case .stale: try c.encode("stale", forKey: .phase)
        case .permissionDenied: try c.encode("permission_denied", forKey: .phase)
        case let .error(e): try c.encode("error", forKey: .phase); try c.encode(e, forKey: .error)
        case .closed: try c.encode("closed", forKey: .phase)
        }
    }
}

enum RefreshNotice: Sendable, Codable, Equatable, Hashable {
    case newItemsAvailable(version: ItemReadVersion)
    case definitionUpdated(viewId: String)
    case seedUpdated(scope: [String])
    case cursorInvalidated

    enum CodingKeys: String, CodingKey {
        case notice, version, scope
        case viewId = "view_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let notice = try c.decode(String.self, forKey: .notice)
        switch notice {
        case "new_items_available":
            self = .newItemsAvailable(version: try c.decode(ItemReadVersion.self, forKey: .version))
        case "definition_updated":
            self = .definitionUpdated(viewId: try c.decode(String.self, forKey: .viewId))
        case "seed_updated":
            self = .seedUpdated(scope: try c.decodeIfPresent([String].self, forKey: .scope) ?? [])
        case "cursor_invalidated":
            self = .cursorInvalidated
        default:
            throw DecodingError.dataCorruptedError(forKey: .notice, in: c, debugDescription: "Unknown RefreshNotice \(notice)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .newItemsAvailable(version):
            try c.encode("new_items_available", forKey: .notice)
            try c.encode(version, forKey: .version)
        case let .definitionUpdated(viewId):
            try c.encode("definition_updated", forKey: .notice)
            try c.encode(viewId, forKey: .viewId)
        case let .seedUpdated(scope):
            try c.encode("seed_updated", forKey: .notice)
            try c.encode(scope, forKey: .scope)
        case .cursorInvalidated:
            try c.encode("cursor_invalidated", forKey: .notice)
        }
    }
}

struct ViewCapabilities: Sendable, Codable, Equatable, Hashable {
    let canSearch: Bool
    let canRate: Bool
    let canEditView: Bool
    let canRerandomize: Bool
    let supportedLayouts: [ViewLayout]

    enum CodingKeys: String, CodingKey {
        case canSearch = "can_search"
        case canRate = "can_rate"
        case canEditView = "can_edit_view"
        case canRerandomize = "can_rerandomize"
        case supportedLayouts = "supported_layouts"
    }

    init(
        canSearch: Bool = true,
        canRate: Bool = true,
        canEditView: Bool = true,
        canRerandomize: Bool = false,
        supportedLayouts: [ViewLayout] = [.list, .gallery, .column]
    ) {
        self.canSearch = canSearch
        self.canRate = canRate
        self.canEditView = canEditView
        self.canRerandomize = canRerandomize
        self.supportedLayouts = supportedLayouts
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        canSearch = try c.decodeIfPresent(Bool.self, forKey: .canSearch) ?? false
        canRate = try c.decodeIfPresent(Bool.self, forKey: .canRate) ?? false
        canEditView = try c.decodeIfPresent(Bool.self, forKey: .canEditView) ?? false
        canRerandomize = try c.decodeIfPresent(Bool.self, forKey: .canRerandomize) ?? false
        supportedLayouts = try c.decodeIfPresent([ViewLayout].self, forKey: .supportedLayouts) ?? [.list]
    }
}

enum FieldDisplayValue: Sendable, Codable, Equatable, Hashable {
    case text(String)
    case integer(Int64)
    case boolean(Bool)
    case timestampMs(Int64)
    case durationMs(Int64)
    case stringList([String])
    case rating100(Int64)
    case progress(percent: Double?, label: String, stale: Bool)
    case empty
    case unauthorized
    case loading
    case stale
    case failed(String)

    enum CodingKeys: String, CodingKey {
        case kind, value, values, percent, label, stale, message
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "text": self = .text(try c.decode(String.self, forKey: .value))
        case "integer": self = .integer(try c.decode(Int64.self, forKey: .value))
        case "boolean": self = .boolean(try c.decode(Bool.self, forKey: .value))
        case "timestamp_ms": self = .timestampMs(try c.decode(Int64.self, forKey: .value))
        case "duration_ms": self = .durationMs(try c.decode(Int64.self, forKey: .value))
        case "string_list": self = .stringList(try c.decodeIfPresent([String].self, forKey: .values) ?? [])
        case "rating100": self = .rating100(try c.decode(Int64.self, forKey: .value))
        case "progress":
            self = .progress(
                percent: try c.decodeIfPresent(Double.self, forKey: .percent),
                label: try c.decode(String.self, forKey: .label),
                stale: try c.decodeIfPresent(Bool.self, forKey: .stale) ?? false
            )
        case "empty": self = .empty
        case "unauthorized": self = .unauthorized
        case "loading": self = .loading
        case "stale": self = .stale
        case "failed": self = .failed(try c.decode(String.self, forKey: .message))
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown FieldDisplayValue \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .text(v): try c.encode("text", forKey: .kind); try c.encode(v, forKey: .value)
        case let .integer(v): try c.encode("integer", forKey: .kind); try c.encode(v, forKey: .value)
        case let .boolean(v): try c.encode("boolean", forKey: .kind); try c.encode(v, forKey: .value)
        case let .timestampMs(v): try c.encode("timestamp_ms", forKey: .kind); try c.encode(v, forKey: .value)
        case let .durationMs(v): try c.encode("duration_ms", forKey: .kind); try c.encode(v, forKey: .value)
        case let .stringList(v): try c.encode("string_list", forKey: .kind); try c.encode(v, forKey: .values)
        case let .rating100(v): try c.encode("rating100", forKey: .kind); try c.encode(v, forKey: .value)
        case let .progress(percent, label, stale):
            try c.encode("progress", forKey: .kind)
            try c.encodeIfPresent(percent, forKey: .percent)
            try c.encode(label, forKey: .label)
            try c.encode(stale, forKey: .stale)
        case .empty: try c.encode("empty", forKey: .kind)
        case .unauthorized: try c.encode("unauthorized", forKey: .kind)
        case .loading: try c.encode("loading", forKey: .kind)
        case .stale: try c.encode("stale", forKey: .kind)
        case let .failed(msg): try c.encode("failed", forKey: .kind); try c.encode(msg, forKey: .message)
        }
    }

    var formattedShort: String {
        switch self {
        case let .text(s): return s
        case let .integer(i): return "\(i)"
        case let .boolean(b): return b ? "Yes" : "No"
        case let .timestampMs(ms):
            let date = Date(timeIntervalSince1970: TimeInterval(ms) / 1000.0)
            return date.formatted(date: .numeric, time: .shortened)
        case let .durationMs(ms):
            let total = max(0, ms / 1000)
            let m = total / 60
            let s = total % 60
            return String(format: "%d:%02d", m, s)
        case let .stringList(arr): return arr.joined(separator: ", ")
        case let .rating100(score):
            if score == 0 { return "0 (Rated)" }
            if score % 20 == 0 && (20...100).contains(score) {
                return String(repeating: "★", count: Int(score / 20))
            }
            return "\(score)/100"
        case let .progress(pct, label, stale):
            let p = pct.map { "\(Int($0.rounded()))%" } ?? "…"
            return stale ? "\(label) (\(p), stale)" : "\(label) \(p)"
        case .empty: return "—"
        case .unauthorized: return "Locked"
        case .loading: return "…"
        case .stale: return "Stale"
        case let .failed(msg): return "Err: \(msg)"
        }
    }
}

struct RowFieldValue: Sendable, Codable, Equatable, Hashable {
    let key: String
    let format: FieldFormat
    let value: FieldDisplayValue
}

typealias BadgeTone = TroveGeneratedModels.BadgeTone

typealias Badge = TroveGeneratedModels.Badge
typealias MediaRef = TroveGeneratedModels.MediaRef

struct RowBinding: Sendable, Codable, Equatable, Hashable {
    let artifactId: String?
    let bindingId: String?
    let fileId: String?
    let expectedHash: String?
    let expectedSize: UInt64?
    let entryIdentity: JSONValue?
    let directoryKey: JSONValue?
    let aliasOccurrence: String?
    let isDirectory: Bool

    enum CodingKeys: String, CodingKey {
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
        case entryIdentity = "entry_identity"
        case directoryKey = "directory_key"
        case aliasOccurrence = "alias_occurrence"
        case isDirectory = "is_directory"
    }

    init(
        artifactId: String? = nil,
        bindingId: String? = nil,
        fileId: String? = nil,
        expectedHash: String? = nil,
        expectedSize: UInt64? = nil,
        entryIdentity: JSONValue? = nil,
        directoryKey: JSONValue? = nil,
        aliasOccurrence: String? = nil,
        isDirectory: Bool = false
    ) {
        self.artifactId = artifactId
        self.bindingId = bindingId
        self.fileId = fileId
        self.expectedHash = expectedHash
        self.expectedSize = expectedSize
        self.entryIdentity = entryIdentity
        self.directoryKey = directoryKey
        self.aliasOccurrence = aliasOccurrence
        self.isDirectory = isDirectory
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        artifactId = try c.decodeIfPresent(String.self, forKey: .artifactId)
        bindingId = try c.decodeIfPresent(String.self, forKey: .bindingId)
        fileId = try c.decodeIfPresent(String.self, forKey: .fileId)
        expectedHash = try c.decodeIfPresent(String.self, forKey: .expectedHash)
        expectedSize = try c.decodeIfPresent(UInt64.self, forKey: .expectedSize)
        entryIdentity = try c.decodeIfPresent(JSONValue.self, forKey: .entryIdentity)
        directoryKey = try c.decodeIfPresent(JSONValue.self, forKey: .directoryKey)
        aliasOccurrence = try c.decodeIfPresent(String.self, forKey: .aliasOccurrence)
        isDirectory = try c.decodeIfPresent(Bool.self, forKey: .isDirectory) ?? false
    }
}

struct AvailableAction: Sendable, Codable, Equatable, Hashable {
    let key: String
    let scope: ActionScope
    let enabled: Bool
    let disabledReason: String?
    let input: String?

    enum CodingKeys: String, CodingKey {
        case key, scope, enabled, input
        case disabledReason = "disabled_reason"
    }
}

typealias SectionSnapshot = TroveGeneratedModels.SectionSnapshot

extension SectionSnapshot {
    init(
        sectionId: String,
        level: Int = 0,
        groupField: String = "date",
        groupKey: String = "",
        label: String,
        path: [String] = [],
        continuedFromPrevious: Bool = false,
        totalItems: UInt64 = 0
    ) {
        self.init(
            sectionId: sectionId,
            level: UInt32(max(0, level)),
            groupField: groupField,
            groupKey: groupKey,
            label: label,
            path: path,
            continuedFromPrevious: continuedFromPrevious,
            totalItems: totalItems
        )
    }
}

typealias RenderedRowGroup = TroveGeneratedModels.RenderedRowGroup
typealias ColumnAnchorRestoreSnapshot = TroveGeneratedModels.ColumnAnchorRestoreSnapshot

typealias ViewSection = SectionSnapshot

struct ViewRow: Sendable, Codable, Equatable, Hashable {
    let rowId: String
    let itemId: String?
    let workId: String?
    let binding: RowBinding?
    let groupPath: [String]
    let sortKeys: [CursorSortKey]
    let title: String
    let subtitle: String?
    let fields: [RowFieldValue]
    let badges: [Badge]
    let mediaRef: MediaRef?
    let availableActions: [AvailableAction]
    let highlightedMemberIds: [String]
    let currentRating100: Int64?
    let workVersion: ItemVersion?

    enum CodingKeys: String, CodingKey {
        case rowId = "row_id"
        case itemId = "item_id"
        case workId = "work_id"
        case binding
        case groupPath = "group_path"
        case sortKeys = "sort_keys"
        case title, subtitle, fields, badges
        case mediaRef = "media_ref"
        case availableActions = "available_actions"
        case highlightedMemberIds = "highlighted_member_ids"
        case currentRating100 = "current_rating100"
        case workVersion = "work_version"
    }

    init(
        rowId: String,
        itemId: String? = nil,
        workId: String? = nil,
        binding: RowBinding? = nil,
        groupPath: [String] = [],
        sortKeys: [CursorSortKey] = [],
        title: String,
        subtitle: String? = nil,
        fields: [RowFieldValue] = [],
        badges: [Badge] = [],
        mediaRef: MediaRef? = nil,
        availableActions: [AvailableAction] = [],
        highlightedMemberIds: [String] = [],
        currentRating100: Int64? = nil,
        workVersion: ItemVersion? = nil
    ) {
        self.rowId = rowId
        self.itemId = itemId
        self.workId = workId
        self.binding = binding
        self.groupPath = groupPath
        self.sortKeys = sortKeys
        self.title = title
        self.subtitle = subtitle
        self.fields = fields
        self.badges = badges
        self.mediaRef = mediaRef
        self.availableActions = availableActions
        self.highlightedMemberIds = highlightedMemberIds
        self.currentRating100 = currentRating100
        self.workVersion = workVersion
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        rowId = try c.decode(String.self, forKey: .rowId)
        itemId = try c.decodeIfPresent(String.self, forKey: .itemId)
        workId = try c.decodeIfPresent(String.self, forKey: .workId)
        binding = try c.decodeIfPresent(RowBinding.self, forKey: .binding)
        groupPath = try c.decodeIfPresent([String].self, forKey: .groupPath) ?? []
        sortKeys = try c.decodeIfPresent([CursorSortKey].self, forKey: .sortKeys) ?? []
        title = try c.decode(String.self, forKey: .title)
        subtitle = try c.decodeIfPresent(String.self, forKey: .subtitle)
        fields = try c.decodeIfPresent([RowFieldValue].self, forKey: .fields) ?? []
        badges = try c.decodeIfPresent([Badge].self, forKey: .badges) ?? []
        mediaRef = try c.decodeIfPresent(MediaRef.self, forKey: .mediaRef)
        availableActions = try c.decodeIfPresent([AvailableAction].self, forKey: .availableActions) ?? []
        highlightedMemberIds = try c.decodeIfPresent([String].self, forKey: .highlightedMemberIds) ?? []
        currentRating100 = try c.decodeIfPresent(Int64.self, forKey: .currentRating100)
        workVersion = try c.decodeIfPresent(ItemVersion.self, forKey: .workVersion)
    }

    func fieldValue(for key: String) -> RowFieldValue? {
        fields.first { $0.key == key }
    }
}

typealias SearchReadinessPhase = TroveGeneratedModels.SearchReadinessPhase

struct SearchRestoreContext: Sendable, Codable, Equatable, Hashable {
    let path: [String]
    let queryOverride: AppViewQuery?
    let selection: String?
    let anchor: ViewAnchor?
    let layout: ViewLayout

    enum CodingKeys: String, CodingKey {
        case path
        case queryOverride = "query_override"
        case selection, anchor, layout
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        path = try c.decodeIfPresent([String].self, forKey: .path) ?? []
        queryOverride = try c.decodeIfPresent(AppViewQuery.self, forKey: .queryOverride)
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        anchor = try c.decodeIfPresent(ViewAnchor.self, forKey: .anchor)
        layout = try c.decode(ViewLayout.self, forKey: .layout)
    }
}

struct SearchUiState: Sendable, Codable, Equatable, Hashable {
    let isActive: Bool
    let inputExpanded: Bool
    let queryText: String
    let readiness: SearchReadinessPhase
    let restoreContext: SearchRestoreContext?

    enum CodingKeys: String, CodingKey {
        case isActive = "is_active"
        case inputExpanded = "input_expanded"
        case queryText = "query_text"
        case readiness
        case restoreContext = "restore_context"
    }

    init(
        isActive: Bool = false,
        inputExpanded: Bool = false,
        queryText: String = "",
        readiness: SearchReadinessPhase = .ready,
        restoreContext: SearchRestoreContext? = nil
    ) {
        self.isActive = isActive
        self.inputExpanded = inputExpanded
        self.queryText = queryText
        self.readiness = readiness
        self.restoreContext = restoreContext
    }
}

typealias SearchState = SearchUiState

typealias ListColumnSpec = TroveGeneratedModels.ListColumnSpec
typealias ListColumnPreferences = TroveGeneratedModels.ListColumnPreferences

extension ListColumnPreferences {
    init() {
        self.init(columns: [])
    }
}

/// Persisted viewport anchor (`first_visible_row_id` + `pixel_offset`) reported by List & Gallery views.
struct ViewportAnchorState: Sendable, Codable, Equatable, Hashable {
    let firstVisibleRowId: String
    let pixelOffset: Double

    enum CodingKeys: String, CodingKey {
        case firstVisibleRowId = "first_visible_row_id"
        case pixelOffset = "pixel_offset"
    }
}

/// Stable descriptor identifying one persistent random order layer in a `ViewSpec` (G02/G03).
struct RandomOrderRuleDescriptor: Sendable, Codable, Equatable, Hashable {
    let ruleKey: String
    let orderIndex: Int
    let scope: [String]
    let seedFingerprint: String

    enum CodingKeys: String, CodingKey {
        case ruleKey = "rule_key"
        case orderIndex = "order_index"
        case scope
        case seedFingerprint = "seed_fingerprint"
    }

    var displayLabel: String {
        if scope.isEmpty {
            return "Top-Level Order (Layer \(orderIndex + 1))"
        }
        return "\(scope.joined(separator: " / ")) (Layer \(orderIndex + 1))"
    }
}

/// Wire payload returned by Rust `TroveUiApp.resolve_view_reference_json` (G02/G03).
struct ResolvedViewReference: Sendable, Codable, Equatable, Hashable {
    let viewId: String
    let persistedItemId: String?
    let definitionVersion: ItemVersion?
    let spec: ViewSpec

    enum CodingKeys: String, CodingKey {
        case viewId = "view_id"
        case persistedItemId = "persisted_item_id"
        case definitionVersion = "definition_version"
        case spec
    }
}

/// Wire payload carrying restored view layout, query, selection, and column preferences.
struct ViewOpenContextPayload: Sendable, Codable, Equatable, Hashable {
    let layout: ViewLayout?
    let path: [String]?
    let columnPath: [String]?
    let queryOverride: AppViewQuery?
    let queryOverrideJson: String?
    let selection: String?
    let anchor: ViewAnchor?
    let anchorRowId: String?
    let pixelOffset: Double?
    let searchQuery: String?
    let listColumnPrefs: ListColumnPreferences?

    enum CodingKeys: String, CodingKey {
        case layout, path, selection, anchor
        case columnPath = "column_path"
        case queryOverride = "query_override"
        case queryOverrideJson = "query_override_json"
        case pixelOffset = "pixel_offset"
        case searchQuery = "search_query"
        case listColumnPrefs = "list_column_prefs"
    }

    init(
        layout: ViewLayout? = nil,
        path: [String]? = nil,
        columnPath: [String]? = nil,
        queryOverride: AppViewQuery? = nil,
        queryOverrideJson: String? = nil,
        selection: String? = nil,
        anchor: ViewAnchor? = nil,
        anchorRowId: String? = nil,
        pixelOffset: Double? = nil,
        searchQuery: String? = nil,
        listColumnPrefs: ListColumnPreferences? = nil
    ) {
        self.layout = layout
        self.path = path
        self.columnPath = columnPath
        self.queryOverride = queryOverride
        self.queryOverrideJson = queryOverrideJson
        self.selection = selection
        self.anchor = anchor
        self.anchorRowId = anchorRowId ?? anchor?.rowId
        self.pixelOffset = pixelOffset
        self.searchQuery = searchQuery
        self.listColumnPrefs = listColumnPrefs
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        layout = try c.decodeIfPresent(ViewLayout.self, forKey: .layout)
        path = try c.decodeIfPresent([String].self, forKey: .path)
        columnPath = try c.decodeIfPresent([String].self, forKey: .columnPath)
        queryOverride = try c.decodeIfPresent(AppViewQuery.self, forKey: .queryOverride)
        queryOverrideJson = try c.decodeIfPresent(String.self, forKey: .queryOverrideJson)
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        if let parsedAnchor = try? c.decodeIfPresent(ViewAnchor.self, forKey: .anchor) {
            anchor = parsedAnchor
            anchorRowId = parsedAnchor.rowId
        } else if let strAnchor = try? c.decodeIfPresent(String.self, forKey: .anchor) {
            anchor = ViewAnchor(rowId: strAnchor, lastKnownKeys: nil)
            anchorRowId = strAnchor
        } else {
            anchor = nil
            anchorRowId = nil
        }
        pixelOffset = try c.decodeIfPresent(Double.self, forKey: .pixelOffset)
        searchQuery = try c.decodeIfPresent(String.self, forKey: .searchQuery)
        listColumnPrefs = try c.decodeIfPresent(ListColumnPreferences.self, forKey: .listColumnPrefs)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encodeIfPresent(layout, forKey: .layout)
        try c.encodeIfPresent(path, forKey: .path)
        try c.encodeIfPresent(columnPath, forKey: .columnPath)
        try c.encodeIfPresent(queryOverride, forKey: .queryOverride)
        try c.encodeIfPresent(queryOverrideJson, forKey: .queryOverrideJson)
        try c.encodeIfPresent(selection, forKey: .selection)
        if let anchor {
            try c.encode(anchor, forKey: .anchor)
        } else if let anchorRowId {
            try c.encode(anchorRowId, forKey: .anchor)
        }
        try c.encodeIfPresent(pixelOffset, forKey: .pixelOffset)
        try c.encodeIfPresent(searchQuery, forKey: .searchQuery)
        try c.encodeIfPresent(listColumnPrefs, forKey: .listColumnPrefs)
    }
}

typealias ListColumnsLayoutSnapshot = TroveGeneratedModels.ListColumnsLayoutSnapshot

extension ListColumnsLayoutSnapshot {
    init(
        isCompact: Bool = false,
        showStickyHeader: Bool = true,
        availableWidth: Double = 800,
        minWideWidth: Double = 494,
        visibleColumns: [ListColumnSpec] = []
    ) {
        self.init(
            isCompact: isCompact,
            showStickyHeader: showStickyHeader,
            availableWidth: availableWidth,
            minWideWidth: minWideWidth,
            visibleColumns: visibleColumns,
            overflowToInspector: []
        )
    }
}

typealias ListColumnsLayout = ListColumnsLayoutSnapshot

struct ColumnState: Sendable, Codable, Equatable, Hashable {
    let columnIndex: Int
    let title: String
    let path: [String]
    let directoryKey: JSONValue?
    let directoryIdentityKey: String
    let generation: UInt64
    fileprivate(set) var rows: [ViewRow]
    let selection: String?
    let cursor: String?
    let hasMore: Bool
    let prevCursor: String?
    let hasPrev: Bool
    let windowStartIndex: Int
    let residentPageCount: Int
    let anchor: ViewAnchor?
    let loading: Bool

    enum CodingKeys: String, CodingKey {
        case columnIndex = "column_index"
        case title, path
        case directoryKey = "directory_key"
        case directoryIdentityKey = "directory_identity_key"
        case generation, rows, selection, cursor
        case hasMore = "has_more"
        case prevCursor = "prev_cursor"
        case hasPrev = "has_prev"
        case windowStartIndex = "window_start_index"
        case residentPageCount = "resident_page_count"
        case anchor, loading
    }

    init(
        columnIndex: Int,
        title: String,
        path: [String] = [],
        directoryKey: JSONValue? = nil,
        directoryIdentityKey: String = "",
        generation: UInt64 = 1,
        rows: [ViewRow] = [],
        selection: String? = nil,
        cursor: String? = nil,
        hasMore: Bool = false,
        prevCursor: String? = nil,
        hasPrev: Bool = false,
        windowStartIndex: Int = 0,
        residentPageCount: Int = 1,
        anchor: ViewAnchor? = nil,
        loading: Bool = false
    ) {
        self.columnIndex = columnIndex
        self.title = title
        self.path = path
        self.directoryKey = directoryKey
        self.directoryIdentityKey = directoryIdentityKey
        self.generation = generation
        self.rows = rows
        self.selection = selection
        self.cursor = cursor
        self.hasMore = hasMore
        self.prevCursor = prevCursor
        self.hasPrev = hasPrev
        self.windowStartIndex = windowStartIndex
        self.residentPageCount = residentPageCount
        self.anchor = anchor
        self.loading = loading
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        columnIndex = try c.decode(Int.self, forKey: .columnIndex)
        title = try c.decode(String.self, forKey: .title)
        path = try c.decodeIfPresent([String].self, forKey: .path) ?? []
        directoryKey = try c.decodeIfPresent(JSONValue.self, forKey: .directoryKey)
        directoryIdentityKey = try c.decodeIfPresent(String.self, forKey: .directoryIdentityKey) ?? ""
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        rows = try c.decodeIfPresent([ViewRow].self, forKey: .rows) ?? []
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        cursor = try c.decodeIfPresent(String.self, forKey: .cursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
        prevCursor = try c.decodeIfPresent(String.self, forKey: .prevCursor)
        hasPrev = try c.decodeIfPresent(Bool.self, forKey: .hasPrev) ?? false
        windowStartIndex = try c.decodeIfPresent(Int.self, forKey: .windowStartIndex) ?? 0
        residentPageCount = try c.decodeIfPresent(Int.self, forKey: .residentPageCount) ?? 0
        anchor = try c.decodeIfPresent(ViewAnchor.self, forKey: .anchor)
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(columnIndex, forKey: .columnIndex)
        try c.encode(title, forKey: .title)
        try c.encode(path, forKey: .path)
        try c.encodeIfPresent(directoryKey, forKey: .directoryKey)
        try c.encode(directoryIdentityKey, forKey: .directoryIdentityKey)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try c.encode(rows, forKey: .rows)
        try c.encodeIfPresent(selection, forKey: .selection)
        try c.encodeIfPresent(cursor, forKey: .cursor)
        try c.encode(hasMore, forKey: .hasMore)
        try c.encodeIfPresent(prevCursor, forKey: .prevCursor)
        try c.encode(hasPrev, forKey: .hasPrev)
        try c.encode(windowStartIndex, forKey: .windowStartIndex)
        try c.encode(residentPageCount, forKey: .residentPageCount)
        try c.encodeIfPresent(anchor, forKey: .anchor)
        try c.encode(loading, forKey: .loading)
    }
}

struct ColumnNavigatorSnapshot: Sendable, Codable, Equatable, Hashable {
    let breadcrumbCollapsedAncestors: [String]
    let visibleColumnIndices: [Int]
    fileprivate(set) var columns: [ColumnState]
    let inspectorFile: ViewRow?

    enum CodingKeys: String, CodingKey {
        case breadcrumbCollapsedAncestors = "breadcrumb_collapsed_ancestors"
        case visibleColumnIndices = "visible_column_indices"
        case columns
        case inspectorFile = "inspector_file"
    }

    init(
        breadcrumbCollapsedAncestors: [String] = [],
        visibleColumnIndices: [Int] = [],
        columns: [ColumnState] = [],
        inspectorFile: ViewRow? = nil
    ) {
        self.breadcrumbCollapsedAncestors = breadcrumbCollapsedAncestors
        self.visibleColumnIndices = visibleColumnIndices
        self.columns = columns
        self.inspectorFile = inspectorFile
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        breadcrumbCollapsedAncestors = try c.decodeIfPresent([String].self, forKey: .breadcrumbCollapsedAncestors) ?? []
        visibleColumnIndices = try c.decodeIfPresent([Int].self, forKey: .visibleColumnIndices) ?? []
        columns = try c.decodeIfPresent([ColumnState].self, forKey: .columns) ?? []
        inspectorFile = try c.decodeIfPresent(ViewRow.self, forKey: .inspectorFile)
    }
}

struct ViewSnapshot: Sendable, Codable, Equatable, Hashable {
    let sessionId: String
    let viewId: String
    let title: String
    let sourceKind: ViewSourceKind
    let generation: UInt64
    let revision: UInt64
    let readVersion: ItemReadVersion?
    let definitionVersion: ItemVersion?
    let phase: ViewPhase
    let capabilities: ViewCapabilities
    let readOnlyCeiling: Bool
    let layout: ViewLayout
    let path: [String]
    let activeSortField: String?
    let activeSortDirection: OrderDirection?
    let sections: [SectionSnapshot]
    let renderedGroups: [RenderedRowGroup]
    fileprivate(set) var rows: [ViewRow]
    let selection: String?
    let anchor: ViewAnchor?
    let hasPrevious: Bool
    let hasNext: Bool
    let residentPageCount: Int
    let totalRows: UInt64
    let pendingActions: [String]
    let refreshNotice: RefreshNotice?
    let search: SearchUiState
    fileprivate(set) var columnNavigator: ColumnNavigatorSnapshot?
    let columnAnchorRestore: ColumnAnchorRestoreSnapshot?
    let listColumns: ListColumnsLayoutSnapshot
    let resolvedMedia: MediaOpenTarget?
    let mediaError: UiError?
    let lastRefreshError: UiError?
    let batchContext: BatchViewOpenContext?
    let randomOrderRules: [RandomOrderRuleDescriptor]

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case viewId = "view_id"
        case title
        case sourceKind = "source_kind"
        case generation, revision
        case readVersion = "read_version"
        case definitionVersion = "definition_version"
        case phase, capabilities, layout, path, sections, rows, selection, anchor
        case renderedGroups = "rendered_groups"
        case readOnlyCeiling = "read_only_ceiling"
        case activeSortField = "active_sort_field"
        case activeSortDirection = "active_sort_direction"
        case hasPrevious = "has_previous"
        case hasNext = "has_next"
        case residentPageCount = "resident_page_count"
        case totalRows = "total_rows"
        case pendingActions = "pending_actions"
        case refreshNotice = "refresh_notice"
        case search
        case columnNavigator = "column_navigator"
        case columnAnchorRestore = "column_anchor_restore"
        case listColumns = "list_columns"
        case resolvedMedia = "resolved_media"
        case mediaError = "media_error"
        case lastRefreshError = "last_refresh_error"
        case batchContext = "batch_context"
        case randomOrderRules = "random_order_rules"
    }

    init(
        sessionId: String,
        viewId: String,
        title: String,
        sourceKind: ViewSourceKind = .works,
        generation: UInt64 = 1,
        revision: UInt64 = 1,
        readVersion: ItemReadVersion? = nil,
        definitionVersion: ItemVersion? = nil,
        phase: ViewPhase = .ready,
        capabilities: ViewCapabilities = .init(),
        readOnlyCeiling: Bool = false,
        layout: ViewLayout = .list,
        path: [String] = [],
        activeSortField: String? = nil,
        activeSortDirection: OrderDirection? = nil,
        sections: [SectionSnapshot] = [],
        renderedGroups: [RenderedRowGroup] = [],
        rows: [ViewRow] = [],
        selection: String? = nil,
        anchor: ViewAnchor? = nil,
        hasPrevious: Bool = false,
        hasNext: Bool = false,
        residentPageCount: Int = 1,
        totalRows: UInt64 = 0,
        pendingActions: [String] = [],
        refreshNotice: RefreshNotice? = nil,
        search: SearchUiState = .init(),
        columnNavigator: ColumnNavigatorSnapshot? = nil,
        columnAnchorRestore: ColumnAnchorRestoreSnapshot? = nil,
        listColumns: ListColumnsLayoutSnapshot = .init(),
        resolvedMedia: MediaOpenTarget? = nil,
        mediaError: UiError? = nil,
        lastRefreshError: UiError? = nil,
        batchContext: BatchViewOpenContext? = nil,
        randomOrderRules: [RandomOrderRuleDescriptor] = []
    ) {
        self.sessionId = sessionId
        self.viewId = viewId
        self.title = title
        self.sourceKind = sourceKind
        self.generation = generation
        self.revision = revision
        self.readVersion = readVersion
        self.definitionVersion = definitionVersion
        self.phase = phase
        self.capabilities = capabilities
        self.readOnlyCeiling = readOnlyCeiling
        self.layout = layout
        self.path = path
        self.activeSortField = activeSortField
        self.activeSortDirection = activeSortDirection
        self.sections = sections
        self.renderedGroups = renderedGroups
        self.rows = rows
        self.selection = selection
        self.anchor = anchor
        self.hasPrevious = hasPrevious
        self.hasNext = hasNext
        self.residentPageCount = residentPageCount
        self.totalRows = totalRows
        self.pendingActions = pendingActions
        self.refreshNotice = refreshNotice
        self.search = search
        self.columnNavigator = columnNavigator
        self.columnAnchorRestore = columnAnchorRestore
        self.listColumns = listColumns
        self.resolvedMedia = resolvedMedia
        self.mediaError = mediaError
        self.lastRefreshError = lastRefreshError
        self.batchContext = batchContext
        self.randomOrderRules = randomOrderRules
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionId = try c.decode(String.self, forKey: .sessionId)
        viewId = try c.decode(String.self, forKey: .viewId)
        title = try c.decode(String.self, forKey: .title)
        sourceKind = try c.decode(ViewSourceKind.self, forKey: .sourceKind)
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        revision = try U64StringCodec.decode(from: c, forKey: .revision)
        readVersion = try c.decodeIfPresent(ItemReadVersion.self, forKey: .readVersion)
        definitionVersion = try c.decodeIfPresent(ItemVersion.self, forKey: .definitionVersion)
        phase = try c.decode(ViewPhase.self, forKey: .phase)
        capabilities = try c.decode(ViewCapabilities.self, forKey: .capabilities)
        readOnlyCeiling = try c.decodeIfPresent(Bool.self, forKey: .readOnlyCeiling) ?? false
        layout = try c.decode(ViewLayout.self, forKey: .layout)
        path = try c.decodeIfPresent([String].self, forKey: .path) ?? []
        activeSortField = try c.decodeIfPresent(String.self, forKey: .activeSortField)
        activeSortDirection = try c.decodeIfPresent(OrderDirection.self, forKey: .activeSortDirection)
        sections = try c.decodeIfPresent([SectionSnapshot].self, forKey: .sections) ?? []
        renderedGroups = try c.decodeIfPresent([RenderedRowGroup].self, forKey: .renderedGroups) ?? []
        rows = try c.decodeIfPresent([ViewRow].self, forKey: .rows) ?? []
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        anchor = try c.decodeIfPresent(ViewAnchor.self, forKey: .anchor)
        hasPrevious = try c.decodeIfPresent(Bool.self, forKey: .hasPrevious) ?? false
        hasNext = try c.decodeIfPresent(Bool.self, forKey: .hasNext) ?? false
        residentPageCount = try c.decodeIfPresent(Int.self, forKey: .residentPageCount) ?? 0
        totalRows = try c.decodeIfPresent(UInt64.self, forKey: .totalRows) ?? 0
        pendingActions = try c.decodeIfPresent([String].self, forKey: .pendingActions) ?? []
        refreshNotice = try c.decodeIfPresent(RefreshNotice.self, forKey: .refreshNotice)
        search = try c.decodeIfPresent(SearchUiState.self, forKey: .search) ?? .init()
        columnNavigator = try c.decodeIfPresent(ColumnNavigatorSnapshot.self, forKey: .columnNavigator)
        columnAnchorRestore = try c.decodeIfPresent(ColumnAnchorRestoreSnapshot.self, forKey: .columnAnchorRestore)
        listColumns = try c.decodeIfPresent(ListColumnsLayoutSnapshot.self, forKey: .listColumns) ?? .init()
        resolvedMedia = try c.decodeIfPresent(MediaOpenTarget.self, forKey: .resolvedMedia)
        mediaError = try c.decodeIfPresent(UiError.self, forKey: .mediaError)
        lastRefreshError = try c.decodeIfPresent(UiError.self, forKey: .lastRefreshError)
        batchContext = try c.decodeIfPresent(BatchViewOpenContext.self, forKey: .batchContext)
        randomOrderRules = try c.decodeIfPresent([RandomOrderRuleDescriptor].self, forKey: .randomOrderRules) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(sessionId, forKey: .sessionId)
        try c.encode(viewId, forKey: .viewId)
        try c.encode(title, forKey: .title)
        try c.encode(sourceKind, forKey: .sourceKind)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try U64StringCodec.encode(revision, to: &c, forKey: .revision)
        try c.encodeIfPresent(readVersion, forKey: .readVersion)
        try c.encodeIfPresent(definitionVersion, forKey: .definitionVersion)
        try c.encode(phase, forKey: .phase)
        try c.encode(capabilities, forKey: .capabilities)
        try c.encode(readOnlyCeiling, forKey: .readOnlyCeiling)
        try c.encode(layout, forKey: .layout)
        try c.encode(path, forKey: .path)
        try c.encodeIfPresent(activeSortField, forKey: .activeSortField)
        try c.encodeIfPresent(activeSortDirection, forKey: .activeSortDirection)
        try c.encode(sections, forKey: .sections)
        try c.encode(renderedGroups, forKey: .renderedGroups)
        try c.encode(rows, forKey: .rows)
        try c.encodeIfPresent(selection, forKey: .selection)
        try c.encodeIfPresent(anchor, forKey: .anchor)
        try c.encode(hasPrevious, forKey: .hasPrevious)
        try c.encode(hasNext, forKey: .hasNext)
        try c.encode(residentPageCount, forKey: .residentPageCount)
        try c.encode(totalRows, forKey: .totalRows)
        try c.encode(pendingActions, forKey: .pendingActions)
        try c.encodeIfPresent(refreshNotice, forKey: .refreshNotice)
        try c.encode(search, forKey: .search)
        try c.encodeIfPresent(columnNavigator, forKey: .columnNavigator)
        try c.encodeIfPresent(columnAnchorRestore, forKey: .columnAnchorRestore)
        try c.encode(listColumns, forKey: .listColumns)
        try c.encodeIfPresent(resolvedMedia, forKey: .resolvedMedia)
        try c.encodeIfPresent(mediaError, forKey: .mediaError)
        try c.encodeIfPresent(lastRefreshError, forKey: .lastRefreshError)
        try c.encodeIfPresent(batchContext, forKey: .batchContext)
        try c.encode(randomOrderRules, forKey: .randomOrderRules)
    }
}

struct ViewActionRequestedFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let commandId: String
    let actionKey: String
    let rowId: String?

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case commandId = "command_id"
        case actionKey = "action_key"
        case rowId = "row_id"
    }
}

struct ViewActionFailedFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let commandId: String
    let actionKey: String
    let error: UiError

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case commandId = "command_id"
        case actionKey = "action_key"
        case error
    }
}

struct ViewReRandomizedFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let viewId: String
    let commandId: String
    let scope: [String]
    let newSeed: String
    let newVersion: ItemVersion

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case viewId = "view_id"
        case commandId = "command_id"
        case scope
        case newSeed = "new_seed"
        case newVersion = "new_version"
    }
}

struct WorkExcludedByFilterFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let workId: String
    let retainPlayback: Bool

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case workId = "work_id"
        case retainPlayback = "retain_playback"
    }
}

struct MediaOpenReadyFact: Sendable, Decodable, Equatable {
    let target: MediaOpenTarget
}

struct ViewAuthorizationRevokedFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let generation: UInt64
    let clearedRowIds: [String]

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case generation
        case clearedRowIds = "cleared_row_ids"
    }

    init(sessionId: String, generation: UInt64, clearedRowIds: [String]) {
        self.sessionId = sessionId
        self.generation = generation
        self.clearedRowIds = clearedRowIds
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionId = try c.decode(String.self, forKey: .sessionId)
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        clearedRowIds = try c.decode([String].self, forKey: .clearedRowIds)
    }
}

struct SortRejectedFact: Sendable, Decodable, Equatable {
    let sessionId: String
    let fieldKey: String
    let error: UiError

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case fieldKey = "field_key"
        case error
    }
}

typealias PageRequestDirection = TroveGeneratedModels.PageRequestDirection

enum ViewIntent: Sendable, Encodable, Equatable {
    case changeQuery(spec: ViewSpec, queryOverride: AppViewQuery?)
    case sortByField(fieldKey: String, direction: OrderDirection?)
    case restoreContext(
        layout: ViewLayout,
        path: [String],
        queryOverride: AppViewQuery?,
        selection: String?,
        anchor: String?,
        listColumnPrefs: ListColumnPreferences?
    )
    case setListColumnPreferences(prefs: ListColumnPreferences)
    case requestPage(direction: PageRequestDirection)
    case select(rowId: String?)
    case setVisible(firstVisibleRowId: String?, visibleRowIds: [String])
    case openMedia(rowId: String, memberIndex: Int?)
    case setLayout(layout: ViewLayout)
    case enterSearch
    case updateSearchText(text: String)
    case updateSearchTextDebounced(text: String, delayMs: UInt64?)
    case flushSearchDebounce
    case submitSearch
    case collapseSearchInput
    case exitSearch
    case columnSelectEntry(columnIndex: Int, rowId: String)
    case columnBack
    case columnRequestPage(columnIndex: Int)
    case columnRequestPrevPage(columnIndex: Int)
    case beginColumnAnchorRestore(targets: [ColumnAnchorRestoreTarget])
    case acknowledgeColumnAnchorApplied(columnIndex: Int)
    case cancelColumnAnchorRestore
    case setAvailableWidth(width: Double)
    case reorderListColumn(fromIndex: Int, toIndex: Int)
    case resizeListColumn(fieldKey: String, width: Double)
    case targetedWorkInvalidated(workId: String, newRating100: Int64?, removedFromFilter: Bool)
    case applyRefresh
    case saveDefinition(spec: ViewSpec)
    case definitionVersionedRefreshed(
        viewId: String,
        spec: ViewSpec,
        rerandomizedScope: [String]?,
        definitionVersion: ItemVersion?
    )
    case reRandomizeRule(
        commandId: String,
        ruleKey: String?,
        scope: [String]?,
        orderIndex: Int?,
        newSeed: String?,
        expectedVersion: ItemVersion?
    )
    case setReadOnlyCeiling(readOnly: Bool)
    case setWriteAuthorization(canWriteViews: Bool)
    case runAction(actionKey: String, rowId: String?, commandId: String, payload: JSONValue)
    case actionSettled(commandId: String)
    case reconcile
    case revokeAuthorization(reason: String)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, spec, direction, layout, path, selection, anchor, prefs, text, width, payload, reason, scope, targets
        case delayMs = "delay_ms"
        case queryOverride = "query_override"
        case listColumnPrefs = "list_column_prefs"
        case rowId = "row_id"
        case firstVisibleRowId = "first_visible_row_id"
        case visibleRowIds = "visible_row_ids"
        case memberIndex = "member_index"
        case columnIndex = "column_index"
        case fromIndex = "from_index"
        case toIndex = "to_index"
        case fieldKey = "field_key"
        case workId = "work_id"
        case newRating100 = "new_rating100"
        case removedFromFilter = "removed_from_filter"
        case actionKey = "action_key"
        case commandId = "command_id"
        case ruleKey = "rule_key"
        case orderIndex = "order_index"
        case newSeed = "new_seed"
        case expectedVersion = "expected_version"
        case viewId = "view_id"
        case rerandomizedScope = "rerandomized_scope"
        case definitionVersion = "definition_version"
        case readOnly = "read_only"
        case canWriteViews = "can_write_views"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .changeQuery(spec, queryOverride):
            try c.encode("change_query", forKey: .kind)
            try c.encode(spec, forKey: .spec)
            try c.encode(queryOverride, forKey: .queryOverride)
        case let .sortByField(fieldKey, direction):
            try c.encode("sort_by_field", forKey: .kind)
            try c.encode(fieldKey, forKey: .fieldKey)
            try c.encode(direction, forKey: .direction)
        case let .restoreContext(layout, path, queryOverride, selection, anchor, listColumnPrefs):
            try c.encode("restore_context", forKey: .kind)
            try c.encode(layout, forKey: .layout)
            try c.encode(path, forKey: .path)
            try c.encode(queryOverride, forKey: .queryOverride)
            try c.encode(selection, forKey: .selection)
            try c.encode(anchor, forKey: .anchor)
            try c.encode(listColumnPrefs, forKey: .listColumnPrefs)
        case let .setListColumnPreferences(prefs):
            try c.encode("set_list_column_preferences", forKey: .kind)
            try c.encode(prefs, forKey: .prefs)
        case let .requestPage(direction):
            try c.encode("request_page", forKey: .kind)
            try c.encode(direction, forKey: .direction)
        case let .select(rowId):
            try c.encode("select", forKey: .kind)
            try c.encode(rowId, forKey: .rowId)
        case let .setVisible(firstVisibleRowId, visibleRowIds):
            try c.encode("set_visible", forKey: .kind)
            try c.encode(firstVisibleRowId, forKey: .firstVisibleRowId)
            try c.encode(visibleRowIds, forKey: .visibleRowIds)
        case let .openMedia(rowId, memberIndex):
            try c.encode("open_media", forKey: .kind)
            try c.encode(rowId, forKey: .rowId)
            try c.encode(memberIndex, forKey: .memberIndex)
        case let .setLayout(layout):
            try c.encode("set_layout", forKey: .kind)
            try c.encode(layout, forKey: .layout)
        case .enterSearch:
            try c.encode("enter_search", forKey: .kind)
        case let .updateSearchText(text):
            try c.encode("update_search_text", forKey: .kind)
            try c.encode(text, forKey: .text)
        case let .updateSearchTextDebounced(text, delayMs):
            try c.encode("update_search_text_debounced", forKey: .kind)
            try c.encode(text, forKey: .text)
            try c.encodeIfPresent(delayMs, forKey: .delayMs)
        case .flushSearchDebounce:
            try c.encode("flush_search_debounce", forKey: .kind)
        case .submitSearch:
            try c.encode("submit_search", forKey: .kind)
        case .collapseSearchInput:
            try c.encode("collapse_search_input", forKey: .kind)
        case .exitSearch:
            try c.encode("exit_search", forKey: .kind)
        case let .columnSelectEntry(columnIndex, rowId):
            try c.encode("column_select_entry", forKey: .kind)
            try c.encode(columnIndex, forKey: .columnIndex)
            try c.encode(rowId, forKey: .rowId)
        case .columnBack:
            try c.encode("column_back", forKey: .kind)
        case let .columnRequestPage(columnIndex):
            try c.encode("column_request_page", forKey: .kind)
            try c.encode(columnIndex, forKey: .columnIndex)
        case let .columnRequestPrevPage(columnIndex):
            try c.encode("column_request_prev_page", forKey: .kind)
            try c.encode(columnIndex, forKey: .columnIndex)
        case let .beginColumnAnchorRestore(targets):
            try c.encode("begin_column_anchor_restore", forKey: .kind)
            try c.encode(targets, forKey: .targets)
        case let .acknowledgeColumnAnchorApplied(columnIndex):
            try c.encode("acknowledge_column_anchor_applied", forKey: .kind)
            try c.encode(columnIndex, forKey: .columnIndex)
        case .cancelColumnAnchorRestore:
            try c.encode("cancel_column_anchor_restore", forKey: .kind)
        case let .setAvailableWidth(width):
            try c.encode("set_available_width", forKey: .kind)
            try c.encode(width, forKey: .width)
        case let .reorderListColumn(fromIndex, toIndex):
            try c.encode("reorder_list_column", forKey: .kind)
            try c.encode(fromIndex, forKey: .fromIndex)
            try c.encode(toIndex, forKey: .toIndex)
        case let .resizeListColumn(fieldKey, width):
            try c.encode("resize_list_column", forKey: .kind)
            try c.encode(fieldKey, forKey: .fieldKey)
            try c.encode(width, forKey: .width)
        case let .targetedWorkInvalidated(workId, newRating100, removedFromFilter):
            try c.encode("targeted_work_invalidated", forKey: .kind)
            try c.encode(workId, forKey: .workId)
            try c.encode(newRating100, forKey: .newRating100)
            try c.encode(removedFromFilter, forKey: .removedFromFilter)
        case .applyRefresh:
            try c.encode("apply_refresh", forKey: .kind)
        case let .saveDefinition(spec):
            try c.encode("save_definition", forKey: .kind)
            try c.encode(spec, forKey: .spec)
        case let .definitionVersionedRefreshed(viewId, spec, rerandomizedScope, definitionVersion):
            try c.encode("definition_versioned_refreshed", forKey: .kind)
            try c.encode(viewId, forKey: .viewId)
            try c.encode(spec, forKey: .spec)
            try c.encodeIfPresent(rerandomizedScope, forKey: .rerandomizedScope)
            try c.encodeIfPresent(definitionVersion, forKey: .definitionVersion)
        case let .reRandomizeRule(commandId, ruleKey, scope, orderIndex, newSeed, expectedVersion):
            try c.encode("re_randomize_rule", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encodeIfPresent(ruleKey, forKey: .ruleKey)
            try c.encodeIfPresent(scope, forKey: .scope)
            try c.encodeIfPresent(orderIndex, forKey: .orderIndex)
            try c.encodeIfPresent(newSeed, forKey: .newSeed)
            try c.encodeIfPresent(expectedVersion, forKey: .expectedVersion)
        case let .setReadOnlyCeiling(readOnly):
            try c.encode("set_read_only_ceiling", forKey: .kind)
            try c.encode(readOnly, forKey: .readOnly)
        case let .setWriteAuthorization(canWriteViews):
            try c.encode("set_write_authorization", forKey: .kind)
            try c.encode(canWriteViews, forKey: .canWriteViews)
        case let .runAction(actionKey, rowId, commandId, payload):
            try c.encode("run_action", forKey: .kind)
            try c.encode(actionKey, forKey: .actionKey)
            try c.encode(rowId, forKey: .rowId)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(payload, forKey: .payload)
        case let .actionSettled(commandId):
            try c.encode("action_settled", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
        case .reconcile:
            try c.encode("reconcile", forKey: .kind)
        case let .revokeAuthorization(reason):
            try c.encode("revoke_authorization", forKey: .kind)
            try c.encode(reason, forKey: .reason)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - Inspector Models

struct WorkBindingCandidate: Sendable, Codable, Equatable, Hashable {
    let workId: String
    let workTitle: String
    let artifactId: String
    let bindingId: String
    let rating100: Int64?

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case workTitle = "work_title"
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case rating100
    }
}

enum DisambiguationState: Sendable, Codable, Equatable, Hashable {
    case none
    case singleWork(workId: String, workTitle: String, artifactId: String? = nil, bindingId: String? = nil, rating100: Int64?)
    case ambiguousMultiWork(
        fileId: String,
        candidates: [WorkBindingCandidate],
        chosenWorkId: String?,
        chosenArtifactId: String? = nil,
        chosenBindingId: String? = nil
    )
    case orphanFile(fileId: String)
    case nonMediaEntity(itemId: String)

    enum CodingKeys: String, CodingKey {
        case kind, candidates, rating100
        case workId = "work_id"
        case workTitle = "work_title"
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case chosenWorkId = "chosen_work_id"
        case chosenArtifactId = "chosen_artifact_id"
        case chosenBindingId = "chosen_binding_id"
        case itemId = "item_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "none": self = .none
        case "single_work":
            self = .singleWork(
                workId: try c.decode(String.self, forKey: .workId),
                workTitle: try c.decode(String.self, forKey: .workTitle),
                artifactId: try c.decodeIfPresent(String.self, forKey: .artifactId),
                bindingId: try c.decodeIfPresent(String.self, forKey: .bindingId),
                rating100: try c.decodeIfPresent(Int64.self, forKey: .rating100)
            )
        case "ambiguous_multi_work":
            self = .ambiguousMultiWork(
                fileId: try c.decode(String.self, forKey: .fileId),
                candidates: try c.decodeIfPresent([WorkBindingCandidate].self, forKey: .candidates) ?? [],
                chosenWorkId: try c.decodeIfPresent(String.self, forKey: .chosenWorkId),
                chosenArtifactId: try c.decodeIfPresent(String.self, forKey: .chosenArtifactId),
                chosenBindingId: try c.decodeIfPresent(String.self, forKey: .chosenBindingId)
            )
        case "orphan_file":
            self = .orphanFile(fileId: try c.decode(String.self, forKey: .fileId))
        case "non_media_entity":
            self = .nonMediaEntity(itemId: try c.decode(String.self, forKey: .itemId))
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown DisambiguationState \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .none: try c.encode("none", forKey: .kind)
        case let .singleWork(workId, workTitle, artifactId, bindingId, rating100):
            try c.encode("single_work", forKey: .kind)
            try c.encode(workId, forKey: .workId)
            try c.encode(workTitle, forKey: .workTitle)
            try c.encodeIfPresent(artifactId, forKey: .artifactId)
            try c.encodeIfPresent(bindingId, forKey: .bindingId)
            try c.encodeIfPresent(rating100, forKey: .rating100)
        case let .ambiguousMultiWork(fileId, candidates, chosenWorkId, chosenArtifactId, chosenBindingId):
            try c.encode("ambiguous_multi_work", forKey: .kind)
            try c.encode(fileId, forKey: .fileId)
            try c.encode(candidates, forKey: .candidates)
            try c.encodeIfPresent(chosenWorkId, forKey: .chosenWorkId)
            try c.encodeIfPresent(chosenArtifactId, forKey: .chosenArtifactId)
            try c.encodeIfPresent(chosenBindingId, forKey: .chosenBindingId)
        case let .orphanFile(fileId):
            try c.encode("orphan_file", forKey: .kind)
            try c.encode(fileId, forKey: .fileId)
        case let .nonMediaEntity(itemId):
            try c.encode("non_media_entity", forKey: .kind)
            try c.encode(itemId, forKey: .itemId)
        }
    }

    var resolvedWorkId: String? {
        switch self {
        case let .singleWork(workId, _, _, _, _): return workId
        case let .ambiguousMultiWork(_, _, chosenWorkId, _, _): return chosenWorkId
        case .none, .orphanFile, .nonMediaEntity: return nil
        }
    }

    var resolvedArtifactId: String? {
        switch self {
        case let .singleWork(_, _, artifactId, _, _): return artifactId
        case let .ambiguousMultiWork(_, candidates, chosenWorkId, chosenArtifactId, _):
            if let chosenArtifactId { return chosenArtifactId }
            guard let chosenWorkId else { return nil }
            return candidates.first(where: { $0.workId == chosenWorkId })?.artifactId
        case .none, .orphanFile, .nonMediaEntity: return nil
        }
    }

    var resolvedBindingId: String? {
        switch self {
        case let .singleWork(_, _, _, bindingId, _): return bindingId
        case let .ambiguousMultiWork(_, candidates, chosenWorkId, _, chosenBindingId):
            if let chosenBindingId { return chosenBindingId }
            guard let chosenWorkId else { return nil }
            return candidates.first(where: { $0.workId == chosenWorkId })?.bindingId
        case .none, .orphanFile, .nonMediaEntity: return nil
        }
    }
}

struct InspectorMemberSummary: Sendable, Codable, Equatable, Hashable {
    let artifactId: String
    let bindingId: String
    let fileId: String
    let title: String
    let mediaKind: MediaItemKind
    let expectedHash: String
    let expectedSize: UInt64

    enum CodingKeys: String, CodingKey {
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case title
        case mediaKind = "media_kind"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
    }
}

struct InspectorRelation: Sendable, Codable, Equatable, Hashable {
    let relation: String
    let targetId: String
    let label: String

    enum CodingKeys: String, CodingKey {
        case relation
        case targetId = "target_id"
        case label
    }
}

struct InspectorTarget: Sendable, Codable, Equatable, Hashable {
    let rowId: String
    let itemId: String?
    let workId: String?
    let artifactId: String?
    let bindingId: String?
    let fileId: String?
    let expectedHash: String?
    let expectedSize: UInt64?

    enum CodingKeys: String, CodingKey {
        case rowId = "row_id"
        case itemId = "item_id"
        case workId = "work_id"
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
    }
}

struct InspectorDetail: Sendable, Codable, Equatable, Hashable {
    let title: String
    let sourceProvider: String?
    let mediaCount: UInt64
    let rating100: Int64?
    let lockedFields: [String]
    let fields: [RowFieldValue]
    let relations: [InspectorRelation]
    let members: [InspectorMemberSummary]
    let disambiguation: DisambiguationState
    let expectedVersion: ItemVersion?

    enum CodingKeys: String, CodingKey {
        case title
        case sourceProvider = "source_provider"
        case mediaCount = "media_count"
        case rating100
        case lockedFields = "locked_fields"
        case fields, relations, members, disambiguation
        case expectedVersion = "expected_version"
    }

    init(
        title: String,
        sourceProvider: String? = nil,
        mediaCount: UInt64 = 0,
        rating100: Int64? = nil,
        lockedFields: [String] = [],
        fields: [RowFieldValue] = [],
        relations: [InspectorRelation] = [],
        members: [InspectorMemberSummary] = [],
        disambiguation: DisambiguationState = .none,
        expectedVersion: ItemVersion? = nil
    ) {
        self.title = title
        self.sourceProvider = sourceProvider
        self.mediaCount = mediaCount
        self.rating100 = rating100
        self.lockedFields = lockedFields
        self.fields = fields
        self.relations = relations
        self.members = members
        self.disambiguation = disambiguation
        self.expectedVersion = expectedVersion
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        title = try c.decode(String.self, forKey: .title)
        sourceProvider = try c.decodeIfPresent(String.self, forKey: .sourceProvider)
        mediaCount = try c.decodeIfPresent(UInt64.self, forKey: .mediaCount) ?? 0
        rating100 = try c.decodeIfPresent(Int64.self, forKey: .rating100)
        lockedFields = try c.decodeIfPresent([String].self, forKey: .lockedFields) ?? []
        fields = try c.decodeIfPresent([RowFieldValue].self, forKey: .fields) ?? []
        relations = try c.decodeIfPresent([InspectorRelation].self, forKey: .relations) ?? []
        members = try c.decodeIfPresent([InspectorMemberSummary].self, forKey: .members) ?? []
        disambiguation = try c.decodeIfPresent(DisambiguationState.self, forKey: .disambiguation) ?? .none
        expectedVersion = try c.decodeIfPresent(ItemVersion.self, forKey: .expectedVersion)
    }
}

enum InspectorPhase: Sendable, Codable, Equatable, Hashable {
    case empty
    case loading
    case ready
    case permissionDenied
    case error(UiError)
    case closed

    enum CodingKeys: String, CodingKey { case phase, error }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let phase = try c.decode(String.self, forKey: .phase)
        switch phase {
        case "empty": self = .empty
        case "loading": self = .loading
        case "ready": self = .ready
        case "permission_denied": self = .permissionDenied
        case "error": self = .error(try c.decode(UiError.self, forKey: .error))
        case "closed": self = .closed
        default: throw DecodingError.dataCorruptedError(forKey: .phase, in: c, debugDescription: "Unknown InspectorPhase \(phase)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .empty: try c.encode("empty", forKey: .phase)
        case .loading: try c.encode("loading", forKey: .phase)
        case .ready: try c.encode("ready", forKey: .phase)
        case .permissionDenied: try c.encode("permission_denied", forKey: .phase)
        case let .error(e): try c.encode("error", forKey: .phase); try c.encode(e, forKey: .error)
        case .closed: try c.encode("closed", forKey: .phase)
        }
    }
}

struct FrozenWriteTarget: Sendable, Codable, Equatable, Hashable {
    let previousRating100: Int64?
    let targetId: String
    let bindingId: String?
    let expectedVersion: ItemVersion?
    let actionKey: String
    let params: JSONValue

    enum CodingKeys: String, CodingKey {
        case previousRating100 = "previous_rating100"
        case targetId = "target_id"
        case bindingId = "binding_id"
        case expectedVersion = "expected_version"
        case actionKey = "action_key"
        case params
    }
}

extension FrozenWriteTarget {
    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        // Explicit null is an observed unrated work. A missing field is an
        // incomplete write credential and cannot safely authorize Undo.
        previousRating100 = try c.decode(Int64?.self, forKey: .previousRating100)
        targetId = try c.decode(String.self, forKey: .targetId)
        bindingId = try c.decodeIfPresent(String.self, forKey: .bindingId)
        expectedVersion = try c.decodeIfPresent(ItemVersion.self, forKey: .expectedVersion)
        actionKey = try c.decode(String.self, forKey: .actionKey)
        params = try c.decode(JSONValue.self, forKey: .params)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(previousRating100, forKey: .previousRating100)
        try c.encode(targetId, forKey: .targetId)
        try c.encodeIfPresent(bindingId, forKey: .bindingId)
        try c.encodeIfPresent(expectedVersion, forKey: .expectedVersion)
        try c.encode(actionKey, forKey: .actionKey)
        try c.encode(params, forKey: .params)
    }
}

struct InspectorWriteDecision: Decodable {
    let admission: String
    let facts: [InspectorFactEvent]
}

enum InspectorFactEvent: Sendable, Decodable, Equatable {
    case writePrepared(frozen: FrozenWriteTarget)
    case writeRejected(actionKey: String, reason: String)
    case closed
    case unknown(kind: String)

    enum CodingKeys: String, CodingKey {
        case kind, frozen, reason
        case actionKey = "action_key"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "write_prepared":
            self = .writePrepared(frozen: try c.decode(FrozenWriteTarget.self, forKey: .frozen))
        case "write_rejected":
            self = .writeRejected(
                actionKey: try c.decode(String.self, forKey: .actionKey),
                reason: try c.decode(String.self, forKey: .reason)
            )
        case "closed":
            self = .closed
        default:
            self = .unknown(kind: kind)
        }
    }
}

struct InspectorSnapshot: Sendable, Codable, Equatable, Hashable {
    let generation: UInt64
    let phase: InspectorPhase
    let target: InspectorTarget?
    let detail: InspectorDetail?
    let canPreview: Bool
    let canRate: Bool
    let ratingDisabledReason: String?
    let resolvedWorkId: String?
    let resolvedArtifactId: String?
    let resolvedBindingId: String?
    let activeUndoToken: UndoToken?
    let consumedUndoCommandIds: [String]

    enum CodingKeys: String, CodingKey {
        case generation, phase, target, detail
        case canPreview = "can_preview"
        case canRate = "can_rate"
        case ratingDisabledReason = "rating_disabled_reason"
        case resolvedWorkId = "resolved_work_id"
        case resolvedArtifactId = "resolved_artifact_id"
        case resolvedBindingId = "resolved_binding_id"
        case activeUndoToken = "active_undo_token"
        case consumedUndoCommandIds = "consumed_undo_command_ids"
    }

    init(
        generation: UInt64 = 0,
        phase: InspectorPhase = .empty,
        target: InspectorTarget? = nil,
        detail: InspectorDetail? = nil,
        canPreview: Bool = false,
        canRate: Bool = false,
        ratingDisabledReason: String? = "no_selection",
        resolvedWorkId: String? = nil,
        resolvedArtifactId: String? = nil,
        resolvedBindingId: String? = nil,
        activeUndoToken: UndoToken? = nil,
        consumedUndoCommandIds: [String] = []
    ) {
        self.generation = generation
        self.phase = phase
        self.target = target
        self.detail = detail
        self.canPreview = canPreview
        self.canRate = canRate
        self.ratingDisabledReason = ratingDisabledReason
        self.resolvedWorkId = resolvedWorkId ?? detail?.disambiguation.resolvedWorkId
        self.resolvedArtifactId = resolvedArtifactId ?? detail?.disambiguation.resolvedArtifactId
        self.resolvedBindingId = resolvedBindingId ?? detail?.disambiguation.resolvedBindingId
        self.activeUndoToken = activeUndoToken
        self.consumedUndoCommandIds = consumedUndoCommandIds
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        phase = try c.decode(InspectorPhase.self, forKey: .phase)
        target = try c.decodeIfPresent(InspectorTarget.self, forKey: .target)
        detail = try c.decodeIfPresent(InspectorDetail.self, forKey: .detail)
        canPreview = try c.decodeIfPresent(Bool.self, forKey: .canPreview) ?? false
        canRate = try c.decodeIfPresent(Bool.self, forKey: .canRate) ?? false
        ratingDisabledReason = try c.decodeIfPresent(String.self, forKey: .ratingDisabledReason)
        resolvedWorkId = try c.decodeIfPresent(String.self, forKey: .resolvedWorkId) ?? detail?.disambiguation.resolvedWorkId
        resolvedArtifactId = try c.decodeIfPresent(String.self, forKey: .resolvedArtifactId) ?? detail?.disambiguation.resolvedArtifactId
        resolvedBindingId = try c.decodeIfPresent(String.self, forKey: .resolvedBindingId) ?? detail?.disambiguation.resolvedBindingId
        activeUndoToken = try c.decodeIfPresent(UndoToken.self, forKey: .activeUndoToken)
        consumedUndoCommandIds = try c.decodeIfPresent([String].self, forKey: .consumedUndoCommandIds) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try c.encode(phase, forKey: .phase)
        try c.encodeIfPresent(target, forKey: .target)
        try c.encodeIfPresent(detail, forKey: .detail)
        try c.encode(canPreview, forKey: .canPreview)
        try c.encode(canRate, forKey: .canRate)
        try c.encodeIfPresent(ratingDisabledReason, forKey: .ratingDisabledReason)
        try c.encodeIfPresent(resolvedWorkId, forKey: .resolvedWorkId)
        try c.encodeIfPresent(resolvedArtifactId, forKey: .resolvedArtifactId)
        try c.encodeIfPresent(resolvedBindingId, forKey: .resolvedBindingId)
        try c.encodeIfPresent(activeUndoToken, forKey: .activeUndoToken)
        try c.encode(consumedUndoCommandIds, forKey: .consumedUndoCommandIds)
    }
}

enum InspectorIntent: Sendable, Encodable, Equatable {
    case select(target: InspectorTarget)
    case clear
    case selectDisambiguatedWork(workId: String)
    case prepareWriteAction(actionKey: String, params: JSONValue)
    case workRatingUpdated(workId: String, newRating100: Int64?, newVersion: ItemVersion?)
    case offerUndoToken(token: UndoToken)
    case markUndoConsumed(originalCommandId: String)
    case syncConsumedUndos(originalCommandIds: [String])
    case close

    enum CodingKeys: String, CodingKey {
        case kind, target, params, token
        case workId = "work_id"
        case actionKey = "action_key"
        case newRating100 = "new_rating100"
        case newVersion = "new_version"
        case originalCommandId = "original_command_id"
        case originalCommandIds = "original_command_ids"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .select(target):
            try c.encode("select", forKey: .kind)
            try c.encode(target, forKey: .target)
        case .clear:
            try c.encode("clear", forKey: .kind)
        case let .selectDisambiguatedWork(workId):
            try c.encode("select_disambiguated_work", forKey: .kind)
            try c.encode(workId, forKey: .workId)
        case let .prepareWriteAction(actionKey, params):
            try c.encode("prepare_write_action", forKey: .kind)
            try c.encode(actionKey, forKey: .actionKey)
            try c.encode(params, forKey: .params)
        case let .workRatingUpdated(workId, newRating100, newVersion):
            try c.encode("work_rating_updated", forKey: .kind)
            try c.encode(workId, forKey: .workId)
            try c.encode(newRating100, forKey: .newRating100)
            try c.encode(newVersion, forKey: .newVersion)
        case let .offerUndoToken(token):
            try c.encode("offer_undo_token", forKey: .kind)
            try c.encode(token, forKey: .token)
        case let .markUndoConsumed(originalCommandId):
            try c.encode("mark_undo_consumed", forKey: .kind)
            try c.encode(originalCommandId, forKey: .originalCommandId)
        case let .syncConsumedUndos(originalCommandIds):
            try c.encode("sync_consumed_undos", forKey: .kind)
            try c.encode(originalCommandIds, forKey: .originalCommandIds)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - ActionCenter & Rating Models

typealias ActionCategory = TroveGeneratedModels.ActionCategory
typealias WorkRatingInput = TroveGeneratedModels.WorkRatingInput
typealias UndoToken = TroveGeneratedModels.UndoToken

struct CommandReceipt: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let confirmedVersion: ItemVersion?
    let newRating100: Int64?
    let ratingCleared: Bool
    let skippedLockedFields: [String]
    let undoToken: UndoToken?

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case confirmedVersion = "confirmed_version"
        case newRating100 = "new_rating100"
        case ratingCleared = "rating_cleared"
        case skippedLockedFields = "skipped_locked_fields"
        case undoToken = "undo_token"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        commandId = try c.decode(String.self, forKey: .commandId)
        confirmedVersion = try c.decodeIfPresent(ItemVersion.self, forKey: .confirmedVersion)
        newRating100 = try c.decodeIfPresent(Int64.self, forKey: .newRating100)
        ratingCleared = try c.decodeIfPresent(Bool.self, forKey: .ratingCleared) ?? false
        skippedLockedFields = try c.decodeIfPresent([String].self, forKey: .skippedLockedFields) ?? []
        undoToken = try c.decodeIfPresent(UndoToken.self, forKey: .undoToken)
    }
}

enum CommandStatus: Sendable, Codable, Equatable, Hashable {
    case queued
    case pending
    case succeeded(receipt: CommandReceipt)
    case failed(error: UiError)
    case unknownAwaitingReconcile(reason: String)

    var isTerminal: Bool {
        switch self {
        case .succeeded, .failed:
            return true
        case .queued, .pending, .unknownAwaitingReconcile:
            return false
        }
    }

    enum CodingKeys: String, CodingKey { case status, receipt, error, reason }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let status = try c.decode(String.self, forKey: .status)
        switch status {
        case "queued": self = .queued
        case "pending": self = .pending
        case "succeeded": self = .succeeded(receipt: try c.decode(CommandReceipt.self, forKey: .receipt))
        case "failed": self = .failed(error: try c.decode(UiError.self, forKey: .error))
        case "unknown_awaiting_reconcile":
            self = .unknownAwaitingReconcile(reason: try c.decode(String.self, forKey: .reason))
        default: throw DecodingError.dataCorruptedError(forKey: .status, in: c, debugDescription: "Unknown CommandStatus \(status)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .queued: try c.encode("queued", forKey: .status)
        case .pending: try c.encode("pending", forKey: .status)
        case let .succeeded(receipt): try c.encode("succeeded", forKey: .status); try c.encode(receipt, forKey: .receipt)
        case let .failed(error): try c.encode("failed", forKey: .status); try c.encode(error, forKey: .error)
        case let .unknownAwaitingReconcile(reason):
            try c.encode("unknown_awaiting_reconcile", forKey: .status)
            try c.encode(reason, forKey: .reason)
        }
    }
}

struct ActionRecord: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let category: ActionCategory
    let actionKey: String
    let targetEntityId: String
    let idempotentReconcilable: Bool
    let status: CommandStatus
    let createdAtMs: UInt64
    let updatedAtMs: UInt64

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case category
        case actionKey = "action_key"
        case targetEntityId = "target_entity_id"
        case idempotentReconcilable = "idempotent_reconcilable"
        case status
        case createdAtMs = "created_at_ms"
        case updatedAtMs = "updated_at_ms"
    }
}

struct ActionCenterSnapshot: Sendable, Codable, Equatable, Hashable {
    let commands: [String: ActionRecord]
    let activeByEntity: [String: String]
    let unresolvedCount: Int
    let latestUndo: UndoToken?
    let lastPersistError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case commands
        case activeByEntity = "active_by_entity"
        case unresolvedCount = "unresolved_count"
        case latestUndo = "latest_undo"
        case lastPersistError = "last_persist_error"
        case closed
    }

    init(
        commands: [String: ActionRecord] = [:],
        activeByEntity: [String: String] = [:],
        unresolvedCount: Int = 0,
        latestUndo: UndoToken? = nil,
        lastPersistError: UiError? = nil,
        closed: Bool = false
    ) {
        self.commands = commands
        self.activeByEntity = activeByEntity
        self.unresolvedCount = unresolvedCount
        self.latestUndo = latestUndo
        self.lastPersistError = lastPersistError
        self.closed = closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        commands = try c.decodeIfPresent([String: ActionRecord].self, forKey: .commands) ?? [:]
        activeByEntity = try c.decodeIfPresent([String: String].self, forKey: .activeByEntity) ?? [:]
        unresolvedCount = try c.decodeIfPresent(Int.self, forKey: .unresolvedCount) ?? 0
        latestUndo = try c.decodeIfPresent(UndoToken.self, forKey: .latestUndo)
        lastPersistError = try c.decodeIfPresent(UiError.self, forKey: .lastPersistError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

enum ActionIntent: Sendable, Encodable, Equatable {
    case rateWork(
        commandId: String,
        workId: String,
        bindingId: String?,
        expectedVersion: ItemVersion?,
        previousRating100: Int64?,
        input: WorkRatingInput,
        activeFilterMayExclude: Bool
    )
    case dispatchUndo(newCommandId: String, undoToken: UndoToken)
    case connectionInterrupted(reason: String)
    case reconcilePending
    case dismissSettled(commandId: String)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, input, reason
        case commandId = "command_id"
        case workId = "work_id"
        case bindingId = "binding_id"
        case expectedVersion = "expected_version"
        case previousRating100 = "previous_rating100"
        case activeFilterMayExclude = "active_filter_may_exclude"
        case newCommandId = "new_command_id"
        case undoToken = "undo_token"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .rateWork(commandId, workId, bindingId, expectedVersion, previousRating100, input, activeFilterMayExclude):
            try c.encode("rate_work", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(workId, forKey: .workId)
            try c.encode(bindingId, forKey: .bindingId)
            try c.encode(expectedVersion, forKey: .expectedVersion)
            try c.encode(previousRating100, forKey: .previousRating100)
            try c.encode(input, forKey: .input)
            try c.encode(activeFilterMayExclude, forKey: .activeFilterMayExclude)
        case let .dispatchUndo(newCommandId, undoToken):
            try c.encode("dispatch_undo", forKey: .kind)
            try c.encode(newCommandId, forKey: .newCommandId)
            try c.encode(undoToken, forKey: .undoToken)
        case let .connectionInterrupted(reason):
            try c.encode("connection_interrupted", forKey: .kind)
            try c.encode(reason, forKey: .reason)
        case .reconcilePending:
            try c.encode("reconcile_pending", forKey: .kind)
        case let .dismissSettled(commandId):
            try c.encode("dismiss_settled", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

struct WorkRatingCommittedFact: Sendable, Decodable, Equatable {
    let commandId: String
    let workId: String
    let previousRating100: Int64?
    let newRating100: Int64?
    let confirmedVersion: ItemVersion?
    let retainPlayback: Bool
    let undoToken: UndoToken?

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case workId = "work_id"
        case previousRating100 = "previous_rating100"
        case newRating100 = "new_rating100"
        case confirmedVersion = "confirmed_version"
        case retainPlayback = "retain_playback"
        case undoToken = "undo_token"
    }
}

struct ConflictRequiresReloadFact: Sendable, Decodable, Equatable {
    let commandId: String
    let targetEntityId: String
    let reason: String

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case targetEntityId = "target_entity_id"
        case reason
    }
}

struct ActionCommandRejectedFact: Sendable, Decodable, Equatable {
    let commandId: String
    let actionKey: String
    let error: UiError

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case actionKey = "action_key"
        case error
    }
}

// MARK: - Media Stage Models

typealias MediaOpenTarget = TroveGeneratedModels.MediaOpenTarget

extension MediaPaneBinding {
    // Match Rust MediaPaneState::matches_target. Titles and detected kinds can change in place.
    func matchesTarget(_ binding: MediaPaneBinding) -> Bool {
        fileId == binding.fileId && expectedHash == binding.expectedHash && expectedSize == binding.expectedSize
            && rowId == binding.rowId && workId == binding.workId && artifactId == binding.artifactId
            && bindingId == binding.bindingId && aliasOccurrence == binding.aliasOccurrence
    }

    func workspaceTarget(tabId: String) -> MediaOpenTarget {
        MediaOpenTarget(
            sessionId: "workspace-\(tabId)",
            queryGeneration: 1,
            rowId: rowId,
            title: title,
            workId: workId,
            artifactId: artifactId,
            bindingId: bindingId,
            fileId: fileId,
            expectedHash: expectedHash,
            expectedSize: expectedSize,
            aliasOccurrence: aliasOccurrence,
            mediaKind: mediaKind
        )
    }
}

extension MediaOpenTarget {
    var asPaneBinding: MediaPaneBinding { paneBinding(title: title) }

    func paneBinding(title: String) -> MediaPaneBinding {
        MediaPaneBinding(
            title: title,
            rowId: rowId,
            workId: workId,
            artifactId: artifactId,
            bindingId: bindingId,
            fileId: fileId,
            expectedHash: expectedHash,
            expectedSize: expectedSize,
            aliasOccurrence: aliasOccurrence,
            mediaKind: mediaKind
        )
    }
}

struct WorkMediaGroup: Sendable, Codable, Equatable, Hashable {
    let workId: String
    let title: String
    let rating100: Int64?
    let members: [MediaOpenTarget]

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case title, rating100, members
    }
}

struct SimilarWorkBinding: Sendable, Codable, Equatable, Hashable {
    let workId: String
    let workTitle: String
    let artifactId: String
    let artifactTitle: String
    let bindingId: String
    let mediaRole: String?
    let rating100: Int64?

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case workTitle = "work_title"
        case artifactId = "artifact_id"
        case artifactTitle = "artifact_title"
        case bindingId = "binding_id"
        case mediaRole = "media_role"
        case rating100
    }
}

struct SimilarMediaEntry: Sendable, Codable, Equatable, Hashable {
    let target: MediaOpenTarget
    let clarityRank: Int64
    let originalRank: Int64
    let workBindings: [SimilarWorkBinding]

    enum CodingKeys: String, CodingKey {
        case target
        case clarityRank = "clarity_rank"
        case originalRank = "original_rank"
        case workBindings = "work_bindings"
    }
}

struct SimilarClusterMediaGroup: Sendable, Codable, Equatable, Hashable {
    let clusterId: String
    let clusterKey: String
    let members: [SimilarMediaEntry]

    enum CodingKeys: String, CodingKey {
        case clusterId = "cluster_id"
        case clusterKey = "cluster_key"
        case members
    }
}

enum MediaSequence: Sendable, Codable, Equatable, Hashable {
    case empty
    case works(groups: [WorkMediaGroup])
    case similarClusters(clusters: [SimilarClusterMediaGroup])
    case flat(items: [MediaOpenTarget])

    enum CodingKeys: String, CodingKey { case kind, groups, clusters, items }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "empty": self = .empty
        case "works": self = .works(groups: try c.decodeIfPresent([WorkMediaGroup].self, forKey: .groups) ?? [])
        case "similar_clusters":
            self = .similarClusters(clusters: try c.decodeIfPresent([SimilarClusterMediaGroup].self, forKey: .clusters) ?? [])
        case "flat": self = .flat(items: try c.decodeIfPresent([MediaOpenTarget].self, forKey: .items) ?? [])
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown MediaSequence \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .empty: try c.encode("empty", forKey: .kind)
        case let .works(groups): try c.encode("works", forKey: .kind); try c.encode(groups, forKey: .groups)
        case let .similarClusters(clusters): try c.encode("similar_clusters", forKey: .kind); try c.encode(clusters, forKey: .clusters)
        case let .flat(items): try c.encode("flat", forKey: .kind); try c.encode(items, forKey: .items)
        }
    }
}

typealias MediaStageErrorKind = TroveGeneratedModels.MediaStageErrorKind
typealias MediaStageError = TroveGeneratedModels.MediaStageError
typealias PlaybackIntent = TroveGeneratedModels.PlaybackIntent
typealias PlaybackState = TroveGeneratedModels.PlaybackState
typealias BoundaryNotice = TroveGeneratedModels.BoundaryNotice

typealias MediaStageCloseReport = TroveGeneratedModels.MediaStageCloseReport
typealias MediaStageClosePhase = TroveGeneratedModels.MediaStageClosePhase

extension MediaStageCloseReport {
    var isClean: Bool {
        !skippedRustReaderClose && readErrors.isEmpty && backendErrors.isEmpty && cleanupErrors.isEmpty
    }
}

enum MediaStageWork: Sendable, Codable, Equatable, Hashable {
    case retireNativeMedia(paneId: String, generation: UInt64)
    case stopAudio(paneId: String, mediaGeneration: UInt64?)
    case openMedia(paneId: String, mediaGeneration: UInt64, target: MediaOpenTarget, autoPlay: Bool)
    case setPlayback(paneId: String, mediaGeneration: UInt64, playing: Bool)
    case seekMedia(paneId: String, mediaGeneration: UInt64, targetMs: UInt64)
    case applyAudio(paneId: String, volume: Float, userMuted: Bool)
    case drainReads(paneId: String)
    case releaseSurfaces(paneId: String)
    case awaitBackendClose(paneId: String)
    case closeRustReader(paneId: String)

    enum CodingKeys: String, CodingKey {
        case kind, generation, target, playing, volume
        case paneId = "pane_id"
        case mediaGeneration = "media_generation"
        case autoPlay = "auto_play"
        case targetMs = "target_ms"
        case userMuted = "user_muted"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        let paneId = try c.decode(String.self, forKey: .paneId)
        switch kind {
        case "retire_native_media":
            self = .retireNativeMedia(
                paneId: paneId,
                generation: try U64StringCodec.decode(from: c, forKey: .generation)
            )
        case "stop_audio":
            self = .stopAudio(paneId: paneId, mediaGeneration: try U64StringCodec.decodeIfPresent(from: c, forKey: .mediaGeneration))
        case "open_media":
            self = .openMedia(
                paneId: paneId,
                mediaGeneration: try U64StringCodec.decode(from: c, forKey: .mediaGeneration),
                target: try c.decode(MediaOpenTarget.self, forKey: .target),
                autoPlay: try c.decode(Bool.self, forKey: .autoPlay)
            )
        case "set_playback":
            self = .setPlayback(
                paneId: paneId,
                mediaGeneration: try U64StringCodec.decode(from: c, forKey: .mediaGeneration),
                playing: try c.decode(Bool.self, forKey: .playing)
            )
        case "seek_media":
            self = .seekMedia(
                paneId: paneId,
                mediaGeneration: try U64StringCodec.decode(from: c, forKey: .mediaGeneration),
                targetMs: try c.decode(UInt64.self, forKey: .targetMs)
            )
        case "apply_audio":
            self = .applyAudio(
                paneId: paneId,
                volume: try c.decode(Float.self, forKey: .volume),
                userMuted: try c.decode(Bool.self, forKey: .userMuted)
            )
        case "drain_reads": self = .drainReads(paneId: paneId)
        case "release_surfaces": self = .releaseSurfaces(paneId: paneId)
        case "await_backend_close": self = .awaitBackendClose(paneId: paneId)
        case "close_rust_reader": self = .closeRustReader(paneId: paneId)
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown MediaStageWork \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .retireNativeMedia(paneId, generation):
            try c.encode("retire_native_media", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        case let .stopAudio(paneId, gen):
            try c.encode("stop_audio", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encodeIfPresent(gen, to: &c, forKey: .mediaGeneration)
        case let .openMedia(paneId, gen, target, autoPlay):
            try c.encode("open_media", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(target, forKey: .target)
            try c.encode(autoPlay, forKey: .autoPlay)
        case let .setPlayback(paneId, gen, playing):
            try c.encode("set_playback", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(playing, forKey: .playing)
        case let .seekMedia(paneId, gen, targetMs):
            try c.encode("seek_media", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(targetMs, forKey: .targetMs)
        case let .applyAudio(paneId, volume, userMuted):
            try c.encode("apply_audio", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(volume, forKey: .volume)
            try c.encode(userMuted, forKey: .userMuted)
        case let .drainReads(paneId):
            try c.encode("drain_reads", forKey: .kind); try c.encode(paneId, forKey: .paneId)
        case let .releaseSurfaces(paneId):
            try c.encode("release_surfaces", forKey: .kind); try c.encode(paneId, forKey: .paneId)
        case let .awaitBackendClose(paneId):
            try c.encode("await_backend_close", forKey: .kind); try c.encode(paneId, forKey: .paneId)
        case let .closeRustReader(paneId):
            try c.encode("close_rust_reader", forKey: .kind); try c.encode(paneId, forKey: .paneId)
        }
    }
}

/// 4-tuple host task identity (`instance_id`, `session_id`, `generation`, `task_id`).
/// A newly opened pane instance changes `instance_id` even when `pane_id` / `session_id` is reused.
struct HostTask: Sendable, Equatable, Hashable {
    let instanceId: String
    let sessionId: String
    let generation: UInt64
    let taskId: UInt64

    init(instanceId: String = "", sessionId: String, generation: UInt64, taskId: UInt64) {
        self.instanceId = instanceId
        self.sessionId = sessionId
        self.generation = generation
        self.taskId = taskId
    }
}

struct PendingHostWork<Work: Sendable & Decodable>: Decodable, Sendable {
    let instanceId: String
    let sessionId: String
    let generation: UInt64
    let taskId: UInt64
    let work: Work

    init(
        instanceId: String = "",
        sessionId: String,
        generation: UInt64,
        taskId: UInt64,
        work: Work
    ) {
        self.instanceId = instanceId
        self.sessionId = sessionId
        self.generation = generation
        self.taskId = taskId
        self.work = work
    }

    var identity: HostTask {
        HostTask(instanceId: instanceId, sessionId: sessionId, generation: generation, taskId: taskId)
    }

    enum CodingKeys: String, CodingKey {
        case instanceId = "instance_id"
        case sessionId = "session_id"
        case generation
        case taskId = "task_id"
        case work
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        instanceId = try c.decodeIfPresent(String.self, forKey: .instanceId) ?? ""
        sessionId = try c.decode(String.self, forKey: .sessionId)
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        taskId = try U64StringCodec.decode(from: c, forKey: .taskId)
        work = try c.decode(Work.self, forKey: .work)
    }
}

extension PendingHostWork: Encodable where Work: Encodable {
    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(instanceId, forKey: .instanceId)
        try c.encode(sessionId, forKey: .sessionId)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try U64StringCodec.encode(taskId, to: &c, forKey: .taskId)
        try c.encode(work, forKey: .work)
    }
}
extension PendingHostWork: Equatable where Work: Equatable {}
extension PendingHostWork: Hashable where Work: Hashable {}

typealias PendingMediaStageWork = PendingHostWork<MediaStageWork>
typealias PendingThumbnailWork = PendingHostWork<ThumbnailWork>
typealias PendingWorkspaceWork = PendingHostWork<WorkspaceWorkDirective>

struct WorkspaceDirectives: Decodable {
    let pendingWork: [PendingWorkspaceWork]

    enum CodingKeys: String, CodingKey {
        case pendingWork = "pending_work"
    }
}

struct WorkspaceCompletion: Encodable {
    let kind = "directive_completed"
    let directiveKind: String
    let target: String
    let error: UiError?

    enum CodingKeys: String, CodingKey {
        case kind
        case directiveKind = "directive_kind"
        case target, error
    }

    init(_ work: WorkspaceWorkDirective, error: UiError?) throws {
        self.error = error
        switch work {
        case let .cloneViewSession(_, toSessionId, _):
            directiveKind = "clone_view_session"
            target = toSessionId
        case let .openMediaInPane(_, paneId, _):
            directiveKind = "open_media_in_pane"
            target = paneId
        case let .pauseMediaPane(paneId):
            directiveKind = "pause_media_pane"
            target = paneId
        case let .resumeMediaPane(paneId, _):
            directiveKind = "resume_media_pane"
            target = paneId
        case let .muteAudioPane(paneId):
            directiveKind = "mute_audio_pane"
            target = paneId
        case let .applyAudioState(paneId, _, _):
            directiveKind = "apply_audio_state"
            target = paneId
        case let .stopAudioTrack(paneId):
            directiveKind = "stop_audio_track"
            target = paneId
        case .drainTabResources, .drainAllSessions:
            throw UiError(code: .permissionDenied, message: "Coordinator-owned drain directives cannot be settled by host")
        case .persistWorkspace, .unknown:
            throw UiError(code: .invalidArgument, message: "Unexpected workspace directive")
        }
    }
}

enum MediaStageReply: Sendable, Encodable, Equatable {
    case nativeMediaRetired(generation: UInt64, error: String? = nil)
    case audioStopped(error: UiError? = nil)
    case surfacesReleased(error: UiError? = nil)
    case backendClosed(acknowledged: Bool = true, error: UiError? = nil)

    enum CodingKeys: String, CodingKey { case kind, generation, acknowledged, error }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .nativeMediaRetired(generation, error):
            try c.encode("native_media_retired", forKey: .kind)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encodeIfPresent(error, forKey: .error)
        case let .audioStopped(error):
            try c.encode("audio_stopped", forKey: .kind)
            try c.encode(error, forKey: .error)
        case let .surfacesReleased(error):
            try c.encode("surfaces_released", forKey: .kind)
            try c.encode(error, forKey: .error)
        case let .backendClosed(acknowledged, error):
            try c.encode("backend_closed", forKey: .kind)
            try c.encode(acknowledged, forKey: .acknowledged)
            try c.encode(error, forKey: .error)
        }
    }
}

/// Wire-compatible `MediaStageSnapshot` delegating all Rust-schema fields and `#[serde(default)]`
/// decoding directly to `TroveGeneratedModels.MediaStageSnapshot`, while carrying the `trove-ffi`
/// `JsonMediaStageSnapshot.pending_work` directives list alongside it.
struct MediaStageSnapshot: Sendable, Codable, Equatable, Hashable {
    let paneId: String
    let openId: String
    let mediaGeneration: UInt64
    let currentTarget: MediaOpenTarget?
    let groupIndex: Int?
    let memberIndex: Int?
    let playbackState: PlaybackState
    let playbackIntent: PlaybackIntent
    let positionMs: UInt64
    let targetPositionMs: UInt64
    let restorePendingPositionMs: UInt64?
    let positionIsExplicit: Bool
    let explicitSeekEpoch: UInt64
    let firstFrameRendered: Bool
    let durationMs: UInt64?
    let volume: Float
    let userMuted: Bool
    let audioOwner: Bool
    let effectiveMuted: Bool
    let lastRenderedFrameGeneration: UInt64?
    let boundaryNotice: BoundaryNotice?
    let hasPrevPage: Bool
    let hasNextPage: Bool
    let loadingBoundary: Bool
    let boundaryRequest: JSONValue?
    let closePhase: MediaStageClosePhase
    let activeMediaGeneration: UInt64?
    let pendingWork: [PendingMediaStageWork]

    enum CodingKeys: String, CodingKey {
        case paneId = "pane_id"
        case openId = "open_id"
        case mediaGeneration = "media_generation"
        case currentTarget = "current_target"
        case groupIndex = "group_index"
        case memberIndex = "member_index"
        case playbackState = "playback_state"
        case playbackIntent = "playback_intent"
        case positionMs = "position_ms"
        case targetPositionMs = "target_position_ms"
        case restorePendingPositionMs = "restore_pending_position_ms"
        case positionIsExplicit = "position_is_explicit"
        case explicitSeekEpoch = "explicit_seek_epoch"
        case firstFrameRendered = "first_frame_rendered"
        case durationMs = "duration_ms"
        case volume
        case userMuted = "user_muted"
        case audioOwner = "audio_owner"
        case effectiveMuted = "effective_muted"
        case lastRenderedFrameGeneration = "last_rendered_frame_generation"
        case boundaryNotice = "boundary_notice"
        case hasPrevPage = "has_prev_page"
        case hasNextPage = "has_next_page"
        case loadingBoundary = "loading_boundary"
        case boundaryRequest = "boundary_request"
        case closePhase = "close_phase"
        case activeMediaGeneration = "active_media_generation"
        case pendingWork = "pending_work"
    }

    init(
        paneId: String,
        openId: String,
        mediaGeneration: UInt64 = 0,
        currentTarget: MediaOpenTarget? = nil,
        groupIndex: Int? = nil,
        memberIndex: Int? = nil,
        playbackState: PlaybackState = .paused,
        playbackIntent: PlaybackIntent = .paused,
        positionMs: UInt64 = 0,
        targetPositionMs: UInt64? = nil,
        restorePendingPositionMs: UInt64? = nil,
        positionIsExplicit: Bool = false,
        explicitSeekEpoch: UInt64 = 0,
        firstFrameRendered: Bool = false,
        durationMs: UInt64? = nil,
        volume: Float = 1.0,
        userMuted: Bool = false,
        audioOwner: Bool = true,
        effectiveMuted: Bool? = nil,
        lastRenderedFrameGeneration: UInt64? = nil,
        boundaryNotice: BoundaryNotice? = nil,
        hasPrevPage: Bool = false,
        hasNextPage: Bool = false,
        loadingBoundary: Bool = false,
        boundaryRequest: JSONValue? = nil,
        closePhase: MediaStageClosePhase = .idle,
        activeMediaGeneration: UInt64? = nil,
        pendingWork: [PendingMediaStageWork] = []
    ) {
        self.paneId = paneId
        self.openId = openId
        self.mediaGeneration = mediaGeneration
        self.currentTarget = currentTarget
        self.groupIndex = groupIndex
        self.memberIndex = memberIndex
        self.playbackState = playbackState
        self.playbackIntent = playbackIntent
        self.positionMs = positionMs
        self.targetPositionMs = targetPositionMs ?? restorePendingPositionMs ?? positionMs
        self.restorePendingPositionMs = restorePendingPositionMs
        self.positionIsExplicit = positionIsExplicit
        self.explicitSeekEpoch = explicitSeekEpoch
        self.firstFrameRendered = firstFrameRendered
        self.durationMs = durationMs
        self.volume = volume
        self.userMuted = userMuted
        self.audioOwner = audioOwner
        self.effectiveMuted = effectiveMuted ?? (userMuted || !audioOwner)
        self.lastRenderedFrameGeneration = lastRenderedFrameGeneration
        self.boundaryNotice = boundaryNotice
        self.hasPrevPage = hasPrevPage
        self.hasNextPage = hasNextPage
        self.loadingBoundary = loadingBoundary
        self.boundaryRequest = boundaryRequest
        self.closePhase = closePhase
        self.activeMediaGeneration = activeMediaGeneration
        self.pendingWork = pendingWork
    }

    init(from decoder: Decoder) throws {
        let core = try TroveGeneratedModels.MediaStageSnapshot(from: decoder)
        let c = try decoder.container(keyedBy: CodingKeys.self)
        paneId = core.paneId
        openId = core.openId
        mediaGeneration = core.mediaGeneration
        currentTarget = core.currentTarget
        groupIndex = core.groupIndex.map { Int(clamping: $0) }
        memberIndex = core.memberIndex.map { Int(clamping: $0) }
        playbackState = core.playbackState
        playbackIntent = core.playbackIntent
        positionMs = core.positionMs
        targetPositionMs = core.targetPositionMs
        restorePendingPositionMs = core.restorePendingPositionMs
        positionIsExplicit = core.positionIsExplicit
        explicitSeekEpoch = core.explicitSeekEpoch
        firstFrameRendered = core.firstFrameRendered
        durationMs = core.durationMs
        volume = core.volume
        userMuted = core.userMuted
        audioOwner = core.audioOwner
        effectiveMuted = core.effectiveMuted
        lastRenderedFrameGeneration = core.lastRenderedFrameGeneration
        boundaryNotice = core.boundaryNotice
        hasPrevPage = core.hasPrevPage
        hasNextPage = core.hasNextPage
        loadingBoundary = core.loadingBoundary
        boundaryRequest = core.boundaryRequest
        closePhase = core.closePhase
        activeMediaGeneration = core.activeMediaGeneration
        pendingWork = try c.decodeIfPresent([PendingMediaStageWork].self, forKey: .pendingWork) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(paneId, forKey: .paneId)
        try c.encode(openId, forKey: .openId)
        try U64StringCodec.encode(mediaGeneration, to: &c, forKey: .mediaGeneration)
        try c.encodeIfPresent(currentTarget, forKey: .currentTarget)
        try c.encodeIfPresent(groupIndex, forKey: .groupIndex)
        try c.encodeIfPresent(memberIndex, forKey: .memberIndex)
        try c.encode(playbackState, forKey: .playbackState)
        try c.encode(playbackIntent, forKey: .playbackIntent)
        try c.encode(positionMs, forKey: .positionMs)
        try c.encode(targetPositionMs, forKey: .targetPositionMs)
        try c.encodeIfPresent(restorePendingPositionMs, forKey: .restorePendingPositionMs)
        try c.encode(positionIsExplicit, forKey: .positionIsExplicit)
        try U64StringCodec.encode(explicitSeekEpoch, to: &c, forKey: .explicitSeekEpoch)
        try c.encode(firstFrameRendered, forKey: .firstFrameRendered)
        try c.encodeIfPresent(durationMs, forKey: .durationMs)
        try c.encode(volume, forKey: .volume)
        try c.encode(userMuted, forKey: .userMuted)
        try c.encode(audioOwner, forKey: .audioOwner)
        try c.encode(effectiveMuted, forKey: .effectiveMuted)
        try U64StringCodec.encodeIfPresent(lastRenderedFrameGeneration, to: &c, forKey: .lastRenderedFrameGeneration)
        try c.encodeIfPresent(boundaryNotice, forKey: .boundaryNotice)
        try c.encode(hasPrevPage, forKey: .hasPrevPage)
        try c.encode(hasNextPage, forKey: .hasNextPage)
        try c.encode(loadingBoundary, forKey: .loadingBoundary)
        try c.encodeIfPresent(boundaryRequest, forKey: .boundaryRequest)
        try c.encode(closePhase, forKey: .closePhase)
        try U64StringCodec.encodeIfPresent(activeMediaGeneration, to: &c, forKey: .activeMediaGeneration)
        try c.encode(pendingWork, forKey: .pendingWork)
    }
}

extension MediaStageSnapshot {
    func hasSameActiveTarget(as other: MediaStageSnapshot) -> Bool {
        closePhase == .idle && other.closePhase == .idle &&
            paneId == other.paneId && mediaGeneration == other.mediaGeneration &&
            currentTarget != nil && currentTarget == other.currentTarget
    }

    var playPauseAction: MediaStageIntent {
        .setPlaybackIntent(mediaGeneration: mediaGeneration, intent: playbackIntent == .playing ? .paused : .playing)
    }
}

enum MediaStageIntent: Sendable, Encodable, Equatable {
    case openSequence(sequence: MediaSequence, groupIndex: Int, memberIndex: Int)
    case openTarget(target: MediaOpenTarget)
    case restoreTarget(target: MediaOpenTarget, positionMs: UInt64)
    case restoreSequence(sequence: MediaSequence, groupIndex: Int, memberIndex: Int, positionMs: UInt64)
    case armRestorePosition(positionMs: UInt64)
    case restorePositionSettled(mediaGeneration: UInt64, positionMs: UInt64)
    case updateSequence(sequence: MediaSequence)
    case navigatePrevWork(expectedOpenId: String)
    case navigateNextWork(expectedOpenId: String)
    case navigatePrevItem(expectedOpenId: String)
    case navigateNextItem(expectedOpenId: String)
    case play
    case pause
    case setPlaybackIntent(mediaGeneration: UInt64, intent: PlaybackIntent)
    case seek(targetMs: UInt64)
    case setVolume(volume: Float)
    case setUserMuted(muted: Bool)
    case setAudioOwnership(isOwner: Bool, mutedByCoordinator: Bool)
    case firstFrameRendered(mediaGeneration: UInt64)
    case retryCurrent
    case observeFrame(mediaGeneration: UInt64, positionMs: UInt64)
    case observeBackendReady(mediaGeneration: UInt64, durationMs: UInt64?)
    case observeEnded(mediaGeneration: UInt64, backendGeneration: UInt64, positionMs: UInt64, durationMs: UInt64?)
    case observePosition(mediaGeneration: UInt64, positionMs: UInt64, durationMs: UInt64?)
    case observeError(mediaGeneration: UInt64, error: MediaStageError)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, sequence, target, volume, muted, error, intent
        case expectedOpenId = "expected_open_id"
        case groupIndex = "group_index"
        case memberIndex = "member_index"
        case targetMs = "target_ms"
        case backendGeneration = "backend_generation"
        case mediaGeneration = "media_generation"
        case positionMs = "position_ms"
        case durationMs = "duration_ms"
        case isOwner = "is_owner"
        case mutedByCoordinator = "muted_by_coordinator"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .openSequence(sequence, groupIndex, memberIndex):
            try c.encode("open_sequence", forKey: .kind)
            try c.encode(sequence, forKey: .sequence)
            try c.encode(groupIndex, forKey: .groupIndex)
            try c.encode(memberIndex, forKey: .memberIndex)
        case let .openTarget(target):
            try c.encode("open_target", forKey: .kind)
            try c.encode(target, forKey: .target)
        case let .restoreTarget(target, positionMs):
            try c.encode("restore_target", forKey: .kind)
            try c.encode(target, forKey: .target)
            try c.encode(positionMs, forKey: .positionMs)
        case let .restoreSequence(sequence, groupIndex, memberIndex, positionMs):
            try c.encode("restore_sequence", forKey: .kind)
            try c.encode(sequence, forKey: .sequence)
            try c.encode(groupIndex, forKey: .groupIndex)
            try c.encode(memberIndex, forKey: .memberIndex)
            try c.encode(positionMs, forKey: .positionMs)
        case let .armRestorePosition(positionMs):
            try c.encode("arm_restore_position", forKey: .kind)
            try c.encode(positionMs, forKey: .positionMs)
        case let .restorePositionSettled(mediaGeneration, positionMs):
            try c.encode("restore_position_settled", forKey: .kind)
            try U64StringCodec.encode(mediaGeneration, to: &c, forKey: .mediaGeneration)
            try c.encode(positionMs, forKey: .positionMs)
        case let .updateSequence(sequence):
            try c.encode("update_sequence", forKey: .kind)
            try c.encode(sequence, forKey: .sequence)
        case let .navigatePrevWork(expectedOpenId):
            try c.encode("navigate_prev_work", forKey: .kind)
            try c.encode(expectedOpenId, forKey: .expectedOpenId)
        case let .navigateNextWork(expectedOpenId):
            try c.encode("navigate_next_work", forKey: .kind)
            try c.encode(expectedOpenId, forKey: .expectedOpenId)
        case let .navigatePrevItem(expectedOpenId):
            try c.encode("navigate_prev_item", forKey: .kind)
            try c.encode(expectedOpenId, forKey: .expectedOpenId)
        case let .navigateNextItem(expectedOpenId):
            try c.encode("navigate_next_item", forKey: .kind)
            try c.encode(expectedOpenId, forKey: .expectedOpenId)
        case .play: try c.encode("play", forKey: .kind)
        case .pause: try c.encode("pause", forKey: .kind)
        case let .setPlaybackIntent(gen, intent):
            try c.encode("set_playback_intent", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(intent, forKey: .intent)
        case let .seek(targetMs):
            try c.encode("seek", forKey: .kind)
            try c.encode(targetMs, forKey: .targetMs)
        case let .setVolume(volume):
            try c.encode("set_volume", forKey: .kind)
            try c.encode(volume, forKey: .volume)
        case let .setUserMuted(muted):
            try c.encode("set_user_muted", forKey: .kind)
            try c.encode(muted, forKey: .muted)
        case let .setAudioOwnership(isOwner, mutedByCoordinator):
            try c.encode("set_audio_ownership", forKey: .kind)
            try c.encode(isOwner, forKey: .isOwner)
            try c.encode(mutedByCoordinator, forKey: .mutedByCoordinator)
        case let .firstFrameRendered(mediaGeneration):
            try c.encode("first_frame_rendered", forKey: .kind)
            try U64StringCodec.encode(mediaGeneration, to: &c, forKey: .mediaGeneration)
        case .retryCurrent: try c.encode("retry_current", forKey: .kind)
        case let .observeFrame(gen, pos):
            try c.encode("observe_frame", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(pos, forKey: .positionMs)
        case let .observeBackendReady(gen, dur):
            try c.encode("observe_backend_ready", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(dur, forKey: .durationMs)
        case let .observeEnded(gen, backendGen, pos, dur):
            try c.encode("observe_ended", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try U64StringCodec.encode(backendGen, to: &c, forKey: .backendGeneration)
            try c.encode(pos, forKey: .positionMs)
            try c.encode(dur, forKey: .durationMs)
        case let .observePosition(gen, pos, dur):
            try c.encode("observe_position", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(pos, forKey: .positionMs)
            try c.encode(dur, forKey: .durationMs)
        case let .observeError(gen, err):
            try c.encode("observe_error", forKey: .kind)
            try U64StringCodec.encode(gen, to: &c, forKey: .mediaGeneration)
            try c.encode(err, forKey: .error)
        case .close: try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - Thumbnail Window Models

typealias ThumbnailDerivationKind = TroveGeneratedModels.ThumbnailDerivationKind
typealias ThumbnailPixelTier = TroveGeneratedModels.ThumbnailPixelTier
typealias ThumbnailKey = TroveGeneratedModels.ThumbnailKey
typealias ThumbnailRequest = TroveGeneratedModels.ThumbnailRequest

enum ThumbnailPriority: String, Sendable, Codable, Equatable, Hashable {
    case visible
    case prefetch
}

typealias ResourceBudget = TroveGeneratedModels.ResourceBudget
typealias OutputLease = TroveGeneratedModels.OutputLease

enum ThumbnailWork: Sendable, Codable, Equatable, Hashable {
    case decodeThumbnail(viewportId: String, generation: UInt64, priority: ThumbnailPriority, request: ThumbnailRequest)
    case releaseLease(leaseId: String, key: ThumbnailKey)
    case evictCacheEntry(key: ThumbnailKey)

    enum CodingKeys: String, CodingKey {
        case kind, generation, priority, request, key
        case viewportId = "viewport_id"
        case leaseId = "lease_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "decode_thumbnail":
            self = .decodeThumbnail(
                viewportId: try c.decode(String.self, forKey: .viewportId),
                generation: try U64StringCodec.decode(from: c, forKey: .generation),
                priority: try c.decode(ThumbnailPriority.self, forKey: .priority),
                request: try c.decode(ThumbnailRequest.self, forKey: .request)
            )
        case "release_lease":
            self = .releaseLease(
                leaseId: try c.decode(String.self, forKey: .leaseId),
                key: try c.decode(ThumbnailKey.self, forKey: .key)
            )
        case "evict_cache_entry":
            self = .evictCacheEntry(key: try c.decode(ThumbnailKey.self, forKey: .key))
        default:
            throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown ThumbnailWork \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .decodeThumbnail(viewportId, generation, priority, request):
            try c.encode("decode_thumbnail", forKey: .kind)
            try c.encode(viewportId, forKey: .viewportId)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encode(priority, forKey: .priority)
            try c.encode(request, forKey: .request)
        case let .releaseLease(leaseId, key):
            try c.encode("release_lease", forKey: .kind)
            try c.encode(leaseId, forKey: .leaseId)
            try c.encode(key, forKey: .key)
        case let .evictCacheEntry(key):
            try c.encode("evict_cache_entry", forKey: .kind)
            try c.encode(key, forKey: .key)
        }
    }
}

enum ThumbnailReply: Sendable, Encodable, Equatable {
    case decoded(key: ThumbnailKey, generation: UInt64, leaseId: String, decodedBytes: UInt64, cacheBytes: UInt64)
    case decodeFailed(key: ThumbnailKey, generation: UInt64, error: UiError)
    case leaseReleased(leaseId: String)
    case cacheEvicted(key: ThumbnailKey)

    enum CodingKeys: String, CodingKey {
        case kind, key, generation, error
        case leaseId = "lease_id"
        case decodedBytes = "decoded_bytes"
        case cacheBytes = "cache_bytes"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .decoded(key, generation, leaseId, decodedBytes, cacheBytes):
            try c.encode("decoded", forKey: .kind)
            try c.encode(key, forKey: .key)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encode(leaseId, forKey: .leaseId)
            try c.encode(decodedBytes, forKey: .decodedBytes)
            try c.encode(cacheBytes, forKey: .cacheBytes)
        case let .decodeFailed(key, generation, error):
            try c.encode("decode_failed", forKey: .kind)
            try c.encode(key, forKey: .key)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encode(error, forKey: .error)
        case let .leaseReleased(leaseId):
            try c.encode("lease_released", forKey: .kind)
            try c.encode(leaseId, forKey: .leaseId)
        case let .cacheEvicted(key):
            try c.encode("cache_evicted", forKey: .kind)
            try c.encode(key, forKey: .key)
        }
    }
}

struct ThumbnailWindowSnapshot: Sendable, Codable, Equatable, Hashable {
    let viewportId: String
    let generation: UInt64
    let budget: ResourceBudget
    let activePlayers: Int
    let visibleKeys: [ThumbnailKey]
    let prefetchKeys: [ThumbnailKey]
    let activePaneIds: [String]
    let readyLeases: [OutputLease]
    let inFlightVisible: Int
    let inFlightPrefetch: Int
    let decodedPixelBytes: UInt64
    let cacheBytes: UInt64
    let cancelledObsoleteCount: UInt64
    let lateDiscardedCount: UInt64
    let closed: Bool
    let pendingWork: [PendingThumbnailWork]

    enum CodingKeys: String, CodingKey {
        case viewportId = "viewport_id"
        case generation, budget
        case activePlayers = "active_players"
        case visibleKeys = "visible_keys"
        case prefetchKeys = "prefetch_keys"
        case activePaneIds = "active_pane_ids"
        case readyLeases = "ready_leases"
        case inFlightVisible = "in_flight_visible"
        case inFlightPrefetch = "in_flight_prefetch"
        case decodedPixelBytes = "decoded_pixel_bytes"
        case cacheBytes = "cache_bytes"
        case cancelledObsoleteCount = "cancelled_obsolete_count"
        case lateDiscardedCount = "late_discarded_count"
        case closed
        case pendingWork = "pending_work"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        viewportId = try c.decode(String.self, forKey: .viewportId)
        generation = try U64StringCodec.decode(from: c, forKey: .generation)
        budget = try c.decode(ResourceBudget.self, forKey: .budget)
        activePlayers = try c.decodeIfPresent(Int.self, forKey: .activePlayers) ?? 0
        visibleKeys = try c.decodeIfPresent([ThumbnailKey].self, forKey: .visibleKeys) ?? []
        prefetchKeys = try c.decodeIfPresent([ThumbnailKey].self, forKey: .prefetchKeys) ?? []
        activePaneIds = try c.decodeIfPresent([String].self, forKey: .activePaneIds) ?? []
        readyLeases = try c.decodeIfPresent([OutputLease].self, forKey: .readyLeases) ?? []
        inFlightVisible = try c.decodeIfPresent(Int.self, forKey: .inFlightVisible) ?? 0
        inFlightPrefetch = try c.decodeIfPresent(Int.self, forKey: .inFlightPrefetch) ?? 0
        decodedPixelBytes = try c.decodeIfPresent(UInt64.self, forKey: .decodedPixelBytes) ?? 0
        cacheBytes = try c.decodeIfPresent(UInt64.self, forKey: .cacheBytes) ?? 0
        cancelledObsoleteCount = try c.decodeIfPresent(UInt64.self, forKey: .cancelledObsoleteCount) ?? 0
        lateDiscardedCount = try c.decodeIfPresent(UInt64.self, forKey: .lateDiscardedCount) ?? 0
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
        pendingWork = try c.decodeIfPresent([PendingThumbnailWork].self, forKey: .pendingWork) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(viewportId, forKey: .viewportId)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try c.encode(budget, forKey: .budget)
        try c.encode(activePlayers, forKey: .activePlayers)
        try c.encode(visibleKeys, forKey: .visibleKeys)
        try c.encode(prefetchKeys, forKey: .prefetchKeys)
        try c.encode(activePaneIds, forKey: .activePaneIds)
        try c.encode(readyLeases, forKey: .readyLeases)
        try c.encode(inFlightVisible, forKey: .inFlightVisible)
        try c.encode(inFlightPrefetch, forKey: .inFlightPrefetch)
        try c.encode(decodedPixelBytes, forKey: .decodedPixelBytes)
        try c.encode(cacheBytes, forKey: .cacheBytes)
        try c.encode(cancelledObsoleteCount, forKey: .cancelledObsoleteCount)
        try c.encode(lateDiscardedCount, forKey: .lateDiscardedCount)
        try c.encode(closed, forKey: .closed)
        try c.encode(pendingWork, forKey: .pendingWork)
    }
}

enum ThumbnailIntent: Sendable, Encodable, Equatable {
    case setViewport(viewportId: String, generation: UInt64, visible: [ThumbnailRequest], prefetch: [ThumbnailRequest])
    case setPaneViewport(paneId: String, generation: UInt64, visible: [ThumbnailRequest], prefetch: [ThumbnailRequest])
    case removePaneViewport(paneId: String)
    case setActivePlayers(activePlayers: Int)
    case applyBudgetPressure
    case invalidateHashes(fileHashes: [String])
    case retryFailed
    case close

    enum CodingKeys: String, CodingKey {
        case kind, generation, visible, prefetch
        case viewportId = "viewport_id"
        case paneId = "pane_id"
        case activePlayers = "active_players"
        case fileHashes = "file_hashes"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setViewport(viewportId, generation, visible, prefetch):
            try c.encode("set_viewport", forKey: .kind)
            try c.encode(viewportId, forKey: .viewportId)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encode(visible, forKey: .visible)
            try c.encode(prefetch, forKey: .prefetch)
        case let .setPaneViewport(paneId, generation, visible, prefetch):
            try c.encode("set_pane_viewport", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try U64StringCodec.encode(generation, to: &c, forKey: .generation)
            try c.encode(visible, forKey: .visible)
            try c.encode(prefetch, forKey: .prefetch)
        case let .removePaneViewport(paneId):
            try c.encode("remove_pane_viewport", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
        case let .setActivePlayers(activePlayers):
            try c.encode("set_active_players", forKey: .kind)
            try c.encode(activePlayers, forKey: .activePlayers)
        case .applyBudgetPressure:
            try c.encode("apply_budget_pressure", forKey: .kind)
        case let .invalidateHashes(fileHashes):
            try c.encode("invalidate_hashes", forKey: .kind)
            try c.encode(fileHashes, forKey: .fileHashes)
        case .retryFailed:
            try c.encode("retry_failed", forKey: .kind)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - Connection & Sync Models

typealias ConnectionPhase = TroveGeneratedModels.ConnectionPhase
typealias Capabilities = TroveGeneratedModels.Capabilities
typealias SyncCommitState = TroveGeneratedModels.SyncCommitState
typealias SyncCommitRecord = TroveGeneratedModels.SyncCommitRecord
typealias ConnectionSnapshot = TroveGeneratedModels.ConnectionSnapshot
typealias ConnectionIntent = TroveGeneratedModels.ConnectionIntent

extension Capabilities {
    static let none = Capabilities(
        localLibrary: false,
        localManagement: false,
        remoteMedia: false,
        remoteManagement: false,
        searchReady: false
    )

    static let all = Capabilities(
        localLibrary: true,
        localManagement: true,
        remoteMedia: true,
        remoteManagement: true,
        searchReady: true
    )
}

extension ConnectionSnapshot {
    init(
        nodeId: String = "local",
        workspaceId: String = "default",
        routeGeneration: UInt64 = 1,
        phase: ConnectionPhase = .connected,
        capabilities: Capabilities = .init(localLibrary: true, localManagement: false, remoteMedia: false, remoteManagement: false, searchReady: true),
        remoteConfirmedWatermark: String? = nil,
        syncCommits: [String: SyncCommitRecord] = [:],
        reconcilingCommands: [String] = [],
        lastError: UiError? = nil,
        closed: Bool = false
    ) {
        self.init(
            nodeId: nodeId,
            workspaceId: workspaceId,
            routeGeneration: routeGeneration,
            phase: phase,
            capabilities: capabilities,
            capabilityCeiling: .all,
            remoteConfirmedWatermark: remoteConfirmedWatermark,
            syncCommits: syncCommits,
            reconcilingCommands: reconcilingCommands,
            lastError: lastError,
            closed: closed
        )
    }

    var pendingSyncCount: Int {
        syncCommits.values.filter {
            if case .pendingSync = $0.state { return true }
            return false
        }.count
    }

    var remoteConfirmedCount: Int {
        syncCommits.values.filter {
            if case .remoteConfirmed = $0.state { return true }
            return false
        }.count
    }

    var localSavedCount: Int {
        syncCommits.values.filter {
            if case .localSaved = $0.state { return true }
            return false
        }.count
    }

    var badgeText: String {
        switch phase {
        case .unauthorized: return "Unauthorized"
        case .offline:
            if pendingSyncCount > 0 {
                return "Offline · Pending Sync (\(pendingSyncCount))"
            }
            if localSavedCount > 0 {
                return "Offline · Local Saved (\(localSavedCount))"
            }
            return "Offline"
        case .daemonUnavailable: return "Daemon Offline"
        case .connecting: return "Connecting"
        case .reconnecting: return "Reconnecting"
        case .connected:
            let states = syncCommits.values.map(\.state)
            if states.contains(where: { if case .conflict = $0 { return true }; return false }) {
                return "Sync Conflict"
            }
            if states.contains(where: { if case .pendingSync = $0 { return true }; return false }) {
                return "Pending Sync"
            }
            if states.contains(where: { if case .remoteConfirmed = $0 { return true }; return false }) {
                return "Remote Confirmed"
            }
            if states.contains(where: { if case .localSaved = $0 { return true }; return false }) {
                return "Local Saved"
            }
            return "Connected"
        }
    }
}

// MARK: - P3 View Editor Models (Exact Rust Serde Schema: trove_ui::view_editor)

struct EditorPermissions: Sendable, Codable, Equatable, Hashable {
    let canWriteViews: Bool
    let canPublishMounts: Bool
    let grantedActionPermissions: [String]
    let deniedFieldKeys: [String]

    enum CodingKeys: String, CodingKey {
        case canWriteViews = "can_write_views"
        case canPublishMounts = "can_publish_mounts"
        case grantedActionPermissions = "granted_action_permissions"
        case deniedFieldKeys = "denied_field_keys"
    }

    init(
        canWriteViews: Bool = true,
        canPublishMounts: Bool = false,
        grantedActionPermissions: [String] = ["library.read", "library.write", "view.write", "management.read", "management.write"],
        deniedFieldKeys: [String] = []
    ) {
        self.canWriteViews = canWriteViews
        self.canPublishMounts = canPublishMounts
        self.grantedActionPermissions = grantedActionPermissions
        self.deniedFieldKeys = deniedFieldKeys
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        canWriteViews = try c.decodeIfPresent(Bool.self, forKey: .canWriteViews) ?? true
        canPublishMounts = try c.decodeIfPresent(Bool.self, forKey: .canPublishMounts) ?? false
        grantedActionPermissions = try c.decodeIfPresent([String].self, forKey: .grantedActionPermissions) ?? []
        deniedFieldKeys = try c.decodeIfPresent([String].self, forKey: .deniedFieldKeys) ?? []
    }
}

struct SourceChangeImpact: Sendable, Codable, Equatable, Hashable {
    let invalidPredicateFields: [String]
    let invalidGroups: [String]
    let invalidOrderIndices: [Int]
    let invalidPresentationFields: [String]
    let invalidInspectorFields: [String]
    let invalidActions: [String]

    enum CodingKeys: String, CodingKey {
        case invalidPredicateFields = "invalid_predicate_fields"
        case invalidGroups = "invalid_groups"
        case invalidOrderIndices = "invalid_order_indices"
        case invalidPresentationFields = "invalid_presentation_fields"
        case invalidInspectorFields = "invalid_inspector_fields"
        case invalidActions = "invalid_actions"
    }

    init(
        invalidPredicateFields: [String] = [],
        invalidGroups: [String] = [],
        invalidOrderIndices: [Int] = [],
        invalidPresentationFields: [String] = [],
        invalidInspectorFields: [String] = [],
        invalidActions: [String] = []
    ) {
        self.invalidPredicateFields = invalidPredicateFields
        self.invalidGroups = invalidGroups
        self.invalidOrderIndices = invalidOrderIndices
        self.invalidPresentationFields = invalidPresentationFields
        self.invalidInspectorFields = invalidInspectorFields
        self.invalidActions = invalidActions
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        invalidPredicateFields = try c.decodeIfPresent([String].self, forKey: .invalidPredicateFields) ?? []
        invalidGroups = try c.decodeIfPresent([String].self, forKey: .invalidGroups) ?? []
        invalidOrderIndices = try c.decodeIfPresent([Int].self, forKey: .invalidOrderIndices) ?? []
        invalidPresentationFields = try c.decodeIfPresent([String].self, forKey: .invalidPresentationFields) ?? []
        invalidInspectorFields = try c.decodeIfPresent([String].self, forKey: .invalidInspectorFields) ?? []
        invalidActions = try c.decodeIfPresent([String].self, forKey: .invalidActions) ?? []
    }

    var isEmpty: Bool {
        invalidPredicateFields.isEmpty
            && invalidGroups.isEmpty
            && invalidOrderIndices.isEmpty
            && invalidPresentationFields.isEmpty
            && invalidInspectorFields.isEmpty
            && invalidActions.isEmpty
    }

    var summaryLines: [String] {
        var lines: [String] = []
        if !invalidPredicateFields.isEmpty {
            lines.append("Invalid filters: \(invalidPredicateFields.joined(separator: ", "))")
        }
        if !invalidGroups.isEmpty {
            lines.append("Invalid groups: \(invalidGroups.joined(separator: ", "))")
        }
        if !invalidOrderIndices.isEmpty {
            let indices = invalidOrderIndices.map { "#\($0 + 1)" }.joined(separator: ", ")
            lines.append("Invalid order rules: \(indices)")
        }
        if !invalidPresentationFields.isEmpty {
            lines.append("Invalid visible fields: \(invalidPresentationFields.joined(separator: ", "))")
        }
        if !invalidInspectorFields.isEmpty {
            lines.append("Invalid inspector fields: \(invalidInspectorFields.joined(separator: ", "))")
        }
        if !invalidActions.isEmpty {
            lines.append("Invalid actions: \(invalidActions.joined(separator: ", "))")
        }
        return lines
    }
}

struct OrderTargetDescription: Sendable, Codable, Equatable, Hashable {
    let orderIndex: Int
    let scope: [String]
    let sortsGroupField: String?
    let scopeValid: Bool

    enum CodingKeys: String, CodingKey {
        case orderIndex = "order_index"
        case scope
        case sortsGroupField = "sorts_group_field"
        case scopeValid = "scope_valid"
    }

    init(orderIndex: Int, scope: [String] = [], sortsGroupField: String? = nil, scopeValid: Bool = true) {
        self.orderIndex = orderIndex
        self.scope = scope
        self.sortsGroupField = sortsGroupField
        self.scopeValid = scopeValid
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        orderIndex = try c.decode(Int.self, forKey: .orderIndex)
        scope = try c.decodeIfPresent([String].self, forKey: .scope) ?? []
        sortsGroupField = try c.decodeIfPresent(String.self, forKey: .sortsGroupField)
        scopeValid = try c.decode(Bool.self, forKey: .scopeValid)
    }

    var humanLabel: String {
        let scopeDesc = scope.isEmpty ? "Root []" : "[\(scope.joined(separator: " › "))]"
        if !scopeValid {
            return "\(scopeDesc) — Invalid scope (must match group prefix)"
        }
        if let groupField = sortsGroupField {
            return "\(scopeDesc) → sorts `\(groupField)` groups"
        }
        return "\(scopeDesc) → sorts items"
    }
}

/// Wire tuple `(String, String)` serialized by Rust as a 2-element JSON array `["old", "new"]`.
struct RenamedPathPair: Sendable, Codable, Equatable, Hashable {
    let fromPath: String
    let toPath: String

    init(fromPath: String, toPath: String) {
        self.fromPath = fromPath
        self.toPath = toPath
    }

    init(from decoder: Decoder) throws {
        var c = try decoder.unkeyedContainer()
        fromPath = try c.decode(String.self)
        toPath = try c.decode(String.self)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.unkeyedContainer()
        try c.encode(fromPath)
        try c.encode(toPath)
    }
}

struct MountDiffPreview: Sendable, Codable, Equatable, Hashable {
    let currentDigest: String?
    let proposedDigest: String?
    let mountChanged: Bool
    let publishChanged: Bool
    let addedPaths: [String]
    let removedPaths: [String]
    let renamedPaths: [RenamedPathPair]
    let conflicts: [String]
    let truncated: Bool
    let requiresConfirmation: Bool

    enum CodingKeys: String, CodingKey {
        case currentDigest = "current_digest"
        case proposedDigest = "proposed_digest"
        case mountChanged = "mount_changed"
        case publishChanged = "publish_changed"
        case addedPaths = "added_paths"
        case removedPaths = "removed_paths"
        case renamedPaths = "renamed_paths"
        case conflicts, truncated
        case requiresConfirmation = "requires_confirmation"
    }

    init(
        currentDigest: String? = nil,
        proposedDigest: String? = nil,
        mountChanged: Bool = false,
        publishChanged: Bool = false,
        addedPaths: [String] = [],
        removedPaths: [String] = [],
        renamedPaths: [RenamedPathPair] = [],
        conflicts: [String] = [],
        truncated: Bool = false,
        requiresConfirmation: Bool = false
    ) {
        self.currentDigest = currentDigest
        self.proposedDigest = proposedDigest
        self.mountChanged = mountChanged
        self.publishChanged = publishChanged
        self.addedPaths = addedPaths
        self.removedPaths = removedPaths
        self.renamedPaths = renamedPaths
        self.conflicts = conflicts
        self.truncated = truncated
        self.requiresConfirmation = requiresConfirmation
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        currentDigest = try c.decodeIfPresent(String.self, forKey: .currentDigest)
        proposedDigest = try c.decodeIfPresent(String.self, forKey: .proposedDigest)
        mountChanged = try c.decodeIfPresent(Bool.self, forKey: .mountChanged) ?? false
        publishChanged = try c.decodeIfPresent(Bool.self, forKey: .publishChanged) ?? false
        addedPaths = try c.decodeIfPresent([String].self, forKey: .addedPaths) ?? []
        removedPaths = try c.decodeIfPresent([String].self, forKey: .removedPaths) ?? []
        renamedPaths = try c.decodeIfPresent([RenamedPathPair].self, forKey: .renamedPaths) ?? []
        conflicts = try c.decodeIfPresent([String].self, forKey: .conflicts) ?? []
        truncated = try c.decodeIfPresent(Bool.self, forKey: .truncated) ?? false
        requiresConfirmation = try c.decodeIfPresent(Bool.self, forKey: .requiresConfirmation) ?? false
    }
}

typealias MountDiffPreviewState = MountDiffPreview

struct ViewPreviewResult: Sendable, Codable, Equatable, Hashable {
    let sections: [SectionSnapshot]
    let rows: [ViewRow]
    let totalRows: UInt64
    let mountDiff: MountDiffPreview?

    enum CodingKeys: String, CodingKey {
        case sections, rows
        case totalRows = "total_rows"
        case mountDiff = "mount_diff"
    }

    init(
        sections: [SectionSnapshot] = [],
        rows: [ViewRow] = [],
        totalRows: UInt64 = 0,
        mountDiff: MountDiffPreview? = nil
    ) {
        self.sections = sections
        self.rows = rows
        self.totalRows = totalRows
        self.mountDiff = mountDiff
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sections = try c.decodeIfPresent([SectionSnapshot].self, forKey: .sections) ?? []
        rows = try c.decodeIfPresent([ViewRow].self, forKey: .rows) ?? []
        totalRows = try c.decodeIfPresent(UInt64.self, forKey: .totalRows) ?? 0
        mountDiff = try c.decodeIfPresent(MountDiffPreview.self, forKey: .mountDiff)
    }
}

struct ConflictResolution: Sendable, Codable, Equatable, Hashable {
    let currentRemote: ViewRecord
    let remoteVersion: ItemVersion
    let localDraft: ViewSpec

    enum CodingKeys: String, CodingKey {
        case currentRemote = "current_remote"
        case remoteVersion = "remote_version"
        case localDraft = "local_draft"
    }
}

typealias ViewConflictState = ConflictResolution

enum ViewEditorPhase: Sendable, Codable, Equatable, Hashable {
    case editing
    case previewing
    case saving
    case conflict(resolution: ConflictResolution)
    case saved
    case cancelled
    case error(error: UiError)

    enum CodingKeys: String, CodingKey {
        case phase, resolution, error
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let phase = try c.decode(String.self, forKey: .phase)
        switch phase {
        case "editing": self = .editing
        case "previewing": self = .previewing
        case "saving": self = .saving
        case "conflict": self = .conflict(resolution: try c.decode(ConflictResolution.self, forKey: .resolution))
        case "saved": self = .saved
        case "cancelled": self = .cancelled
        case "error": self = .error(error: try c.decode(UiError.self, forKey: .error))
        default:
            throw DecodingError.dataCorruptedError(forKey: .phase, in: c, debugDescription: "Unknown ViewEditorPhase \(phase)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .editing: try c.encode("editing", forKey: .phase)
        case .previewing: try c.encode("previewing", forKey: .phase)
        case .saving: try c.encode("saving", forKey: .phase)
        case let .conflict(resolution):
            try c.encode("conflict", forKey: .phase)
            try c.encode(resolution, forKey: .resolution)
        case .saved: try c.encode("saved", forKey: .phase)
        case .cancelled: try c.encode("cancelled", forKey: .phase)
        case let .error(error):
            try c.encode("error", forKey: .phase)
            try c.encode(error, forKey: .error)
        }
    }
}

/// Retained uncertain Save-As command preserved across timeouts, cancel/close, and reopen (F03).
struct PendingSaveAsCommand: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let sourceItemId: String?
    let newName: String
    let spec: ViewSpec
    let awaitingReconcile: Bool
    let reason: String?

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case sourceItemId = "source_item_id"
        case newName = "new_name"
        case spec
        case awaitingReconcile = "awaiting_reconcile"
        case reason
    }

    init(
        commandId: String,
        sourceItemId: String? = nil,
        newName: String,
        spec: ViewSpec,
        awaitingReconcile: Bool = true,
        reason: String? = nil
    ) {
        self.commandId = commandId
        self.sourceItemId = sourceItemId
        self.newName = newName
        self.spec = spec
        self.awaitingReconcile = awaitingReconcile
        self.reason = reason
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        commandId = try c.decode(String.self, forKey: .commandId)
        sourceItemId = try c.decodeIfPresent(String.self, forKey: .sourceItemId)
        newName = try c.decode(String.self, forKey: .newName)
        spec = try c.decode(ViewSpec.self, forKey: .spec)
        awaitingReconcile = try c.decodeIfPresent(Bool.self, forKey: .awaitingReconcile) ?? false
        reason = try c.decodeIfPresent(String.self, forKey: .reason)
    }
}

struct SavedAsReceipt: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let record: ViewRecord

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case record
    }
}

struct ViewEditorSnapshot: Sendable, Codable, Equatable, Hashable {
    let originalItemId: String?
    let phase: ViewEditorPhase
    let draft: ViewSpec
    let dirty: Bool
    let permissions: EditorPermissions
    let validationErrors: [String]
    let sourceChangeImpact: SourceChangeImpact
    let invalidatedOrderIndices: [Int]
    let orderTargets: [OrderTargetDescription]
    let mountPlanChanged: Bool
    let mountConfirmationRequired: Bool
    let mountChangesConfirmed: Bool
    let baseVersionDigest: String?
    let previewProposedMountDigest: String?
    let preview: ViewPreviewResult?
    let lastRerandomizedScope: [String]?
    let pendingSaveAs: PendingSaveAsCommand?
    let savedAsReceipt: SavedAsReceipt?

    enum CodingKeys: String, CodingKey {
        case originalItemId = "original_item_id"
        case phase, draft, dirty, permissions
        case validationErrors = "validation_errors"
        case sourceChangeImpact = "source_change_impact"
        case invalidatedOrderIndices = "invalidated_order_indices"
        case orderTargets = "order_targets"
        case mountPlanChanged = "mount_plan_changed"
        case mountConfirmationRequired = "mount_confirmation_required"
        case mountChangesConfirmed = "mount_changes_confirmed"
        case baseVersionDigest = "base_version_digest"
        case previewProposedMountDigest = "preview_proposed_mount_digest"
        case preview
        case lastRerandomizedScope = "last_rerandomized_scope"
        case pendingSaveAs = "pending_save_as"
        case savedAsReceipt = "saved_as_receipt"
    }

    init(
        originalItemId: String? = nil,
        phase: ViewEditorPhase = .editing,
        draft: ViewSpec,
        dirty: Bool = false,
        permissions: EditorPermissions = .init(),
        validationErrors: [String] = [],
        sourceChangeImpact: SourceChangeImpact = .init(),
        invalidatedOrderIndices: [Int] = [],
        orderTargets: [OrderTargetDescription] = [],
        mountPlanChanged: Bool = false,
        mountConfirmationRequired: Bool = false,
        mountChangesConfirmed: Bool = false,
        baseVersionDigest: String? = nil,
        previewProposedMountDigest: String? = nil,
        preview: ViewPreviewResult? = nil,
        lastRerandomizedScope: [String]? = nil,
        pendingSaveAs: PendingSaveAsCommand? = nil,
        savedAsReceipt: SavedAsReceipt? = nil
    ) {
        self.originalItemId = originalItemId
        self.phase = phase
        self.draft = draft
        self.dirty = dirty
        self.permissions = permissions
        self.validationErrors = validationErrors
        self.sourceChangeImpact = sourceChangeImpact
        self.invalidatedOrderIndices = invalidatedOrderIndices
        self.orderTargets = orderTargets
        self.mountPlanChanged = mountPlanChanged
        self.mountConfirmationRequired = mountConfirmationRequired
        self.mountChangesConfirmed = mountChangesConfirmed
        self.baseVersionDigest = baseVersionDigest
        self.previewProposedMountDigest = previewProposedMountDigest
        self.preview = preview
        self.lastRerandomizedScope = lastRerandomizedScope
        self.pendingSaveAs = pendingSaveAs
        self.savedAsReceipt = savedAsReceipt
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        originalItemId = try c.decodeIfPresent(String.self, forKey: .originalItemId)
        phase = try c.decode(ViewEditorPhase.self, forKey: .phase)
        draft = try c.decode(ViewSpec.self, forKey: .draft)
        dirty = try c.decodeIfPresent(Bool.self, forKey: .dirty) ?? false
        permissions = try c.decodeIfPresent(EditorPermissions.self, forKey: .permissions) ?? .init()
        validationErrors = try c.decodeIfPresent([String].self, forKey: .validationErrors) ?? []
        sourceChangeImpact = try c.decodeIfPresent(SourceChangeImpact.self, forKey: .sourceChangeImpact) ?? .init()
        invalidatedOrderIndices = try c.decodeIfPresent([Int].self, forKey: .invalidatedOrderIndices) ?? []
        orderTargets = try c.decodeIfPresent([OrderTargetDescription].self, forKey: .orderTargets) ?? []
        mountPlanChanged = try c.decodeIfPresent(Bool.self, forKey: .mountPlanChanged) ?? false
        mountConfirmationRequired = try c.decodeIfPresent(Bool.self, forKey: .mountConfirmationRequired) ?? false
        mountChangesConfirmed = try c.decodeIfPresent(Bool.self, forKey: .mountChangesConfirmed) ?? false
        baseVersionDigest = try c.decodeIfPresent(String.self, forKey: .baseVersionDigest)
        previewProposedMountDigest = try c.decodeIfPresent(String.self, forKey: .previewProposedMountDigest)
        preview = try c.decodeIfPresent(ViewPreviewResult.self, forKey: .preview)
        lastRerandomizedScope = try c.decodeIfPresent([String].self, forKey: .lastRerandomizedScope)
        pendingSaveAs = try c.decodeIfPresent(PendingSaveAsCommand.self, forKey: .pendingSaveAs)
        savedAsReceipt = try c.decodeIfPresent(SavedAsReceipt.self, forKey: .savedAsReceipt)
    }
}

/// Typed intents driving Rust `ViewEditorSession` (`#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]`).
enum ViewEditorIntent: Sendable, Encodable, Equatable {
    case setName(name: String)
    case changeSource(source: ViewSource)
    case stripInvalidForSource
    case setPredicate(predicate: AppPredicate?)
    case addMinStarsFilter(minStars: UInt8)
    case addUnratedFilter
    case addMediaPresenceFilter(field: String, required: Bool)
    case addTimeRangeFilter(range: TimeRangePredicate)
    case setGroups(groups: [String])
    case reorderGroup(fromIndex: Int, toIndex: Int)
    case addOrder(order: ScopedOrder)
    case addRandomOrder(scope: [String], seed: String?)
    case removeOrder(index: Int)
    case reorderOrder(fromIndex: Int, toIndex: Int)
    case setOrderDirection(index: Int, direction: OrderDirection)
    case setOrderScope(index: Int, scope: [String])
    case reRandomize(orderIndex: Int, newSeed: String?)
    case setLayout(layout: ViewLayout)
    case setPresentation(presentation: ViewPresentation)
    case reorderPresentationField(fromIndex: Int, toIndex: Int)
    case setActions(actions: [ViewActionSpec])
    case addAction(action: ViewActionSpec)
    case setMount(mount: ViewMountSpec?)
    case requestPreview
    case confirmMountChanges(proposedDigest: String? = nil, baseVersionDigest: String? = nil)
    case save(commandId: String)
    case resolveConflictRebaseRetry(commandId: String, resolvedSpec: ViewSpec)
    case saveAs(newName: String)
    case reconcilePendingSaveAs
    case retryPendingSaveAs
    case cancel

    enum CodingKeys: String, CodingKey {
        case kind, name, source, predicate, field, required, range, groups, order, scope, seed, index, direction
        case layout, presentation, actions, action, mount
        case minStars = "min_stars"
        case fromIndex = "from_index"
        case toIndex = "to_index"
        case orderIndex = "order_index"
        case newSeed = "new_seed"
        case proposedDigest = "proposed_digest"
        case baseVersionDigest = "base_version_digest"
        case commandId = "command_id"
        case resolvedSpec = "resolved_spec"
        case newName = "new_name"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setName(name):
            try c.encode("set_name", forKey: .kind)
            try c.encode(name, forKey: .name)
        case let .changeSource(source):
            try c.encode("change_source", forKey: .kind)
            try c.encode(source, forKey: .source)
        case .stripInvalidForSource:
            try c.encode("strip_invalid_for_source", forKey: .kind)
        case let .setPredicate(predicate):
            try c.encode("set_predicate", forKey: .kind)
            try c.encode(predicate, forKey: .predicate)
        case let .addMinStarsFilter(minStars):
            try c.encode("add_min_stars_filter", forKey: .kind)
            try c.encode(minStars, forKey: .minStars)
        case .addUnratedFilter:
            try c.encode("add_unrated_filter", forKey: .kind)
        case let .addMediaPresenceFilter(field, required):
            try c.encode("add_media_presence_filter", forKey: .kind)
            try c.encode(field, forKey: .field)
            try c.encode(required, forKey: .required)
        case let .addTimeRangeFilter(range):
            try c.encode("add_time_range_filter", forKey: .kind)
            try c.encode(range, forKey: .range)
        case let .setGroups(groups):
            try c.encode("set_groups", forKey: .kind)
            try c.encode(groups, forKey: .groups)
        case let .reorderGroup(fromIndex, toIndex):
            try c.encode("reorder_group", forKey: .kind)
            try c.encode(fromIndex, forKey: .fromIndex)
            try c.encode(toIndex, forKey: .toIndex)
        case let .addOrder(order):
            try c.encode("add_order", forKey: .kind)
            try c.encode(order, forKey: .order)
        case let .addRandomOrder(scope, seed):
            try c.encode("add_random_order", forKey: .kind)
            try c.encode(scope, forKey: .scope)
            try c.encode(seed, forKey: .seed)
        case let .removeOrder(index):
            try c.encode("remove_order", forKey: .kind)
            try c.encode(index, forKey: .index)
        case let .reorderOrder(fromIndex, toIndex):
            try c.encode("reorder_order", forKey: .kind)
            try c.encode(fromIndex, forKey: .fromIndex)
            try c.encode(toIndex, forKey: .toIndex)
        case let .setOrderDirection(index, direction):
            try c.encode("set_order_direction", forKey: .kind)
            try c.encode(index, forKey: .index)
            try c.encode(direction, forKey: .direction)
        case let .setOrderScope(index, scope):
            try c.encode("set_order_scope", forKey: .kind)
            try c.encode(index, forKey: .index)
            try c.encode(scope, forKey: .scope)
        case let .reRandomize(orderIndex, newSeed):
            try c.encode("re_randomize", forKey: .kind)
            try c.encode(orderIndex, forKey: .orderIndex)
            try c.encode(newSeed, forKey: .newSeed)
        case let .setLayout(layout):
            try c.encode("set_layout", forKey: .kind)
            try c.encode(layout, forKey: .layout)
        case let .setPresentation(presentation):
            try c.encode("set_presentation", forKey: .kind)
            try c.encode(presentation, forKey: .presentation)
        case let .reorderPresentationField(fromIndex, toIndex):
            try c.encode("reorder_presentation_field", forKey: .kind)
            try c.encode(fromIndex, forKey: .fromIndex)
            try c.encode(toIndex, forKey: .toIndex)
        case let .setActions(actions):
            try c.encode("set_actions", forKey: .kind)
            try c.encode(actions, forKey: .actions)
        case let .addAction(action):
            try c.encode("add_action", forKey: .kind)
            try c.encode(action, forKey: .action)
        case let .setMount(mount):
            try c.encode("set_mount", forKey: .kind)
            try c.encode(mount, forKey: .mount)
        case .requestPreview:
            try c.encode("request_preview", forKey: .kind)
        case let .confirmMountChanges(proposedDigest, baseVersionDigest):
            try c.encode("confirm_mount_changes", forKey: .kind)
            try c.encodeIfPresent(proposedDigest, forKey: .proposedDigest)
            try c.encodeIfPresent(baseVersionDigest, forKey: .baseVersionDigest)
        case let .save(commandId):
            try c.encode("save", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
        case let .resolveConflictRebaseRetry(commandId, resolvedSpec):
            try c.encode("resolve_conflict_rebase_retry", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(resolvedSpec, forKey: .resolvedSpec)
        case let .saveAs(newName):
            try c.encode("save_as", forKey: .kind)
            try c.encode(newName, forKey: .newName)
        case .reconcilePendingSaveAs:
            try c.encode("reconcile_pending_save_as", forKey: .kind)
        case .retryPendingSaveAs:
            try c.encode("retry_pending_save_as", forKey: .kind)
        case .cancel:
            try c.encode("cancel", forKey: .kind)
        }
    }
}

enum ViewEditorFactEvent: Sendable, Decodable, Equatable {
    case savedInPlace(itemId: String, spec: ViewSpec, newVersion: ItemVersion)
    case savedAsNewView(commandId: String, itemId: String, record: ViewRecord, openUnpinnedTab: Bool)
    case mountConfirmationRequired(currentDigest: String?, proposedDigest: String?)
    case validationBlocked(errors: [String])
    case cancelled
    case unknown(kind: String)

    enum CodingKeys: String, CodingKey {
        case kind, spec, record, errors
        case commandId = "command_id"
        case itemId = "item_id"
        case newVersion = "new_version"
        case openUnpinnedTab = "open_unpinned_tab"
        case currentDigest = "current_digest"
        case proposedDigest = "proposed_digest"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "saved_in_place":
            self = .savedInPlace(
                itemId: try c.decode(String.self, forKey: .itemId),
                spec: try c.decode(ViewSpec.self, forKey: .spec),
                newVersion: try c.decode(ItemVersion.self, forKey: .newVersion)
            )
        case "saved_as_new_view":
            self = .savedAsNewView(
                commandId: try c.decode(String.self, forKey: .commandId),
                itemId: try c.decode(String.self, forKey: .itemId),
                record: try c.decode(ViewRecord.self, forKey: .record),
                openUnpinnedTab: try c.decodeIfPresent(Bool.self, forKey: .openUnpinnedTab) ?? true
            )
        case "mount_confirmation_required":
            self = .mountConfirmationRequired(
                currentDigest: try c.decodeIfPresent(String.self, forKey: .currentDigest),
                proposedDigest: try c.decodeIfPresent(String.self, forKey: .proposedDigest)
            )
        case "validation_blocked":
            self = .validationBlocked(errors: try c.decodeIfPresent([String].self, forKey: .errors) ?? [])
        case "cancelled":
            self = .cancelled
        default:
            self = .unknown(kind: kind)
        }
    }
}

/// Static UI option catalog mirroring `trove_core::library::views::registry` for editor dropdowns.
/// Authoritative validation always runs in Rust `ViewEditorSession`.
struct ViewEditorFieldOption: Sendable, Equatable, Hashable {
    let key: String
    let label: String
    let defaultFormat: FieldFormat
    let filterable: Bool
    let groupable: Bool
    let sortable: Bool
    let isLive: Bool
}

struct ViewEditorActionOption: Sendable, Equatable, Hashable {
    let key: String
    let label: String
    let defaultScope: ActionScope
    let defaultInput: String?
}

enum ViewEditorCatalog {
    static func fields(for source: ViewSourceKind) -> [ViewEditorFieldOption] {
        switch source {
        case .works:
            return [
                .init(key: "work.title", label: "Title", defaultFormat: .text, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.rating100", label: "Rating", defaultFormat: .rating, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.hasVideo", label: "Has Video", defaultFormat: .toggle, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.hasImage", label: "Has Image", defaultFormat: .toggle, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.latestImport", label: "Latest Import", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "work.importDay", label: "Import Day", defaultFormat: .date, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.source", label: "Source", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.sourceProvider", label: "Source Provider", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.mediaCount", label: "Media Count", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "work.durationMs", label: "Duration", defaultFormat: .duration, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "work.authors", label: "Authors", defaultFormat: .text, filterable: true, groupable: true, sortable: false, isLive: false),
                .init(key: "work.tags", label: "Tags", defaultFormat: .badge, filterable: true, groupable: true, sortable: false, isLive: false),
                .init(key: "work.collection", label: "Collection", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.members", label: "Members", defaultFormat: .text, filterable: false, groupable: false, sortable: false, isLive: false),
            ]
        case .similar:
            return [
                .init(key: "similarity", label: "Similarity Tier", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "tierOrder", label: "Tier Order", defaultFormat: .number, filterable: false, groupable: false, sortable: true, isLive: false),
                .init(key: "savingsBand", label: "Savings Band", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "savingsBandOrder", label: "Savings Band Order", defaultFormat: .number, filterable: false, groupable: false, sortable: true, isLive: false),
                .init(key: "cluster", label: "Cluster", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "clarityRank", label: "Clarity Rank", defaultFormat: .number, filterable: false, groupable: false, sortable: true, isLive: false),
                .init(key: "clarityScore", label: "Clarity Score", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "reclaimableBytes", label: "Reclaimable Bytes", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "fileSize", label: "File Size", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "file.latestImport", label: "File Latest Import", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "file.title", label: "File Title", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "work.title", label: "Work Title", defaultFormat: .text, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "work.rating100", label: "Work Rating", defaultFormat: .rating, filterable: true, groupable: true, sortable: true, isLive: false),
            ]
        case .directory:
            return [
                .init(key: "dir.name", label: "Name", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "dir.kind", label: "Kind", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "dir.path", label: "Path", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "dir.mtime", label: "Modified Time", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "dir.fileSize", label: "File Size", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "dir.mediaKind", label: "Media Kind", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "dir.workTitle", label: "Work Title", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "dir.rating100", label: "Rating", defaultFormat: .rating, filterable: true, groupable: false, sortable: true, isLive: false),
            ]
        case .items:
            return [
                .init(key: "item.title", label: "Title", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "item.kind", label: "Kind", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "item.sourceProvider", label: "Source Provider", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "item.fileSize", label: "File Size", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "item.recordModified", label: "Record Modified", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
            ]
        case .subscriptions:
            return [
                .init(key: "subscription.provider", label: "Provider", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "subscription.name", label: "Name", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "subscription.enabled", label: "Enabled", defaultFormat: .toggle, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "subscription.interval", label: "Interval", defaultFormat: .duration, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "schedule.nextRun", label: "Next Run", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "route.effective", label: "Effective Route", defaultFormat: .badge, filterable: true, groupable: false, sortable: false, isLive: false),
                .init(key: "history.lastImported", label: "Last Imported", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "run.progress", label: "Live Progress", defaultFormat: .progress, filterable: false, groupable: false, sortable: false, isLive: true),
                .init(key: "run.rate", label: "Live Rate (Unsortable)", defaultFormat: .number, filterable: false, groupable: false, sortable: false, isLive: true),
            ]
        case .jobs:
            return [
                .init(key: "job.name", label: "Job Name", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "job.status", label: "Status", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "job.createdAt", label: "Created At", defaultFormat: .date, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "job.importedCount", label: "Imported Count", defaultFormat: .number, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "run.progress", label: "Live Progress", defaultFormat: .progress, filterable: false, groupable: false, sortable: false, isLive: true),
                .init(key: "run.rate", label: "Live Rate (Unsortable)", defaultFormat: .number, filterable: false, groupable: false, sortable: false, isLive: true),
            ]
        case .jobTargets:
            return [
                .init(key: "target.name", label: "Target Name", defaultFormat: .text, filterable: true, groupable: false, sortable: true, isLive: false),
                .init(key: "target.status", label: "Status", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "target.mediaKind", label: "Media Kind", defaultFormat: .badge, filterable: true, groupable: true, sortable: true, isLive: false),
                .init(key: "run.progress", label: "Live Progress", defaultFormat: .progress, filterable: false, groupable: false, sortable: false, isLive: true),
            ]
        case .search:
            return [
                .init(key: "search.title", label: "Title", defaultFormat: .text, filterable: false, groupable: false, sortable: false, isLive: false),
                .init(key: "search.relevance", label: "Relevance", defaultFormat: .number, filterable: false, groupable: false, sortable: true, isLive: false),
                .init(key: "search.rating100", label: "Rating", defaultFormat: .rating, filterable: true, groupable: false, sortable: false, isLive: false),
                .init(key: "search.mediaKind", label: "Media Kind", defaultFormat: .badge, filterable: true, groupable: false, sortable: false, isLive: false),
            ]
        }
    }

    static func actions(for source: ViewSourceKind) -> [ViewEditorActionOption] {
        switch source {
        case .works, .similar, .directory, .search:
            var list: [ViewEditorActionOption] = [
                .init(key: "item.open", label: "Open Media", defaultScope: .row, defaultInput: nil),
                .init(key: "item.preview", label: "Quick Preview", defaultScope: .row, defaultInput: nil),
                .init(key: "item.inspect", label: "Inspect", defaultScope: .row, defaultInput: nil),
                .init(key: "work.rate", label: "Rate Work (Stars)", defaultScope: .row, defaultInput: "stars"),
                .init(key: "work.clearRating", label: "Clear Work Rating", defaultScope: .row, defaultInput: nil),
            ]
            if source == .works || source == .similar {
                list.append(.init(key: "view.rerandomize", label: "Re-randomize Order", defaultScope: .view, defaultInput: nil))
            }
            return list
        case .items:
            return [
                .init(key: "item.open", label: "Open Media", defaultScope: .row, defaultInput: nil),
                .init(key: "item.inspect", label: "Inspect", defaultScope: .row, defaultInput: nil),
                .init(key: "view.rerandomize", label: "Re-randomize Order", defaultScope: .view, defaultInput: nil),
            ]
        case .subscriptions:
            return [
                .init(key: "subscription.add", label: "Add Subscription", defaultScope: .group, defaultInput: nil),
                .init(key: "subscription.edit", label: "Edit Subscription", defaultScope: .row, defaultInput: nil),
                .init(key: "subscription.toggleEnabled", label: "Toggle Schedule", defaultScope: .row, defaultInput: nil),
                .init(key: "subscription.syncPaid", label: "Sync Paid Subscriptions", defaultScope: .group, defaultInput: nil),
                .init(key: "subscription.runNow", label: "Run Now", defaultScope: .row, defaultInput: nil),
                .init(key: "job.viewResults", label: "View Batch Results", defaultScope: .row, defaultInput: nil),
            ]
        case .jobs:
            return [
                .init(key: "job.pause", label: "Pause Job", defaultScope: .row, defaultInput: nil),
                .init(key: "job.resume", label: "Resume Job", defaultScope: .row, defaultInput: nil),
                .init(key: "job.cancel", label: "Cancel Job", defaultScope: .row, defaultInput: nil),
                .init(key: "job.retry", label: "Retry Job", defaultScope: .row, defaultInput: nil),
                .init(key: "job.viewResults", label: "View This Batch", defaultScope: .row, defaultInput: nil),
            ]
        case .jobTargets:
            return [
                .init(key: "item.open", label: "Open Target", defaultScope: .row, defaultInput: nil),
                .init(key: "job.retry", label: "Retry Target", defaultScope: .row, defaultInput: nil),
            ]
        }
    }
}

// MARK: - P4 Management Models (Routes, Subscriptions, Activity / Jobs / ViewThisBatch)

enum ManagementSection: String, Sendable, Codable, Equatable, Hashable {
    case subscriptions
    case routes
    case jobs
}

// MARK: Routes (`trove_ui::management_ops::routes`)

enum RouteChoiceValue: Sendable, Codable, Equatable, Hashable {
    case inherit
    case local
    case direct
    case node(nodeId: String)
    case pool(poolId: String)

    enum CodingKeys: String, CodingKey {
        case kind
        case nodeId = "node_id"
        case poolId = "pool_id"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "inherit": self = .inherit
        case "local": self = .local
        case "direct": self = .direct
        case "node": self = .node(nodeId: try c.decode(String.self, forKey: .nodeId))
        case "pool": self = .pool(poolId: try c.decode(String.self, forKey: .poolId))
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown RouteChoiceValue \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .inherit: try c.encode("inherit", forKey: .kind)
        case .local: try c.encode("local", forKey: .kind)
        case .direct: try c.encode("direct", forKey: .kind)
        case let .node(id): try c.encode("node", forKey: .kind); try c.encode(id, forKey: .nodeId)
        case let .pool(id): try c.encode("pool", forKey: .kind); try c.encode(id, forKey: .poolId)
        }
    }

    var displayLabel: String {
        switch self {
        case .inherit: return "Inherit"
        case .local: return "Local"
        case .direct: return "Direct"
        case let .node(id): return "Node: \(id)"
        case let .pool(id): return "Pool: \(id)"
        }
    }
}

enum EffectiveRouteSource: String, Sendable, Codable, Equatable, Hashable {
    case providerOverride = "provider_override"
    case subscriptionConfig = "subscription_config"
    case unconfigured

    var displayLabel: String {
        switch self {
        case .providerOverride: return "Provider Override"
        case .subscriptionConfig: return "Subscription Config"
        case .unconfigured: return "Unconfigured"
        }
    }
}

struct EffectiveRouteDisplay: Sendable, Codable, Equatable, Hashable {
    let source: EffectiveRouteSource
    let choice: RouteChoiceValue?
    let ready: Bool
    let unavailableReason: String?

    enum CodingKeys: String, CodingKey {
        case source, choice, ready
        case unavailableReason = "unavailable_reason"
    }

    init(
        source: EffectiveRouteSource = .unconfigured,
        choice: RouteChoiceValue? = nil,
        ready: Bool = false,
        unavailableReason: String? = nil
    ) {
        self.source = source
        self.choice = choice
        self.ready = ready
        self.unavailableReason = unavailableReason
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        source = try c.decode(EffectiveRouteSource.self, forKey: .source)
        choice = try c.decodeIfPresent(RouteChoiceValue.self, forKey: .choice)
        ready = try c.decodeIfPresent(Bool.self, forKey: .ready) ?? false
        unavailableReason = try c.decodeIfPresent(String.self, forKey: .unavailableReason)
    }

    var summaryText: String {
        let routeName = choice?.displayLabel ?? "Unconfigured"
        if let reason = unavailableReason, !ready {
            return "\(routeName) [\(source.displayLabel)] — \(reason)"
        }
        return "\(routeName) [\(source.displayLabel)]"
    }
}

struct RouteSubscriptionDisplay: Sendable, Codable, Equatable, Hashable {
    let subscriptionId: String
    let maskedLabel: String
    let nodeCount: UInt32
    let refreshPending: Bool
    let lastRefreshedAtMs: UInt64?
    let lastError: String?

    enum CodingKeys: String, CodingKey {
        case subscriptionId = "subscription_id"
        case maskedLabel = "masked_label"
        case nodeCount = "node_count"
        case refreshPending = "refresh_pending"
        case lastRefreshedAtMs = "last_refreshed_at_ms"
        case lastError = "last_error"
    }

    init(
        subscriptionId: String,
        maskedLabel: String,
        nodeCount: UInt32 = 0,
        refreshPending: Bool = false,
        lastRefreshedAtMs: UInt64? = nil,
        lastError: String? = nil
    ) {
        self.subscriptionId = subscriptionId
        self.maskedLabel = maskedLabel
        self.nodeCount = nodeCount
        self.refreshPending = refreshPending
        self.lastRefreshedAtMs = lastRefreshedAtMs
        self.lastError = lastError
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        subscriptionId = try c.decode(String.self, forKey: .subscriptionId)
        maskedLabel = try c.decode(String.self, forKey: .maskedLabel)
        nodeCount = try c.decodeIfPresent(UInt32.self, forKey: .nodeCount) ?? 0
        refreshPending = try c.decodeIfPresent(Bool.self, forKey: .refreshPending) ?? false
        lastRefreshedAtMs = try c.decodeIfPresent(UInt64.self, forKey: .lastRefreshedAtMs)
        lastError = try c.decodeIfPresent(String.self, forKey: .lastError)
    }
}

typealias RouteSubscriptionSummary = RouteSubscriptionDisplay

struct RouteNodeDisplay: Sendable, Codable, Equatable, Hashable {
    let id: String
    let name: String
    let enabled: Bool
    let subscriptionId: String

    enum CodingKeys: String, CodingKey {
        case id, name, enabled
        case subscriptionId = "subscription_id"
    }
}

typealias RouteNodeSummary = RouteNodeDisplay

struct RoutePoolDisplay: Sendable, Codable, Equatable, Hashable {
    let id: String
    let nodeIds: [String]
    let selectedNode: String

    enum CodingKeys: String, CodingKey {
        case id
        case nodeIds = "node_ids"
        case selectedNode = "selected_node"
    }

    init(id: String, nodeIds: [String] = [], selectedNode: String = "") {
        self.id = id
        self.nodeIds = nodeIds
        self.selectedNode = selectedNode
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        nodeIds = try c.decodeIfPresent([String].self, forKey: .nodeIds) ?? []
        selectedNode = try c.decodeIfPresent(String.self, forKey: .selectedNode) ?? ""
    }
}

typealias RoutePoolSummary = RoutePoolDisplay

struct RouteCatalogSnapshot: Sendable, Codable, Equatable, Hashable {
    let generation: UInt64
    let directEnabled: Bool
    let activeLeases: UInt64
    let queuedLeases: UInt64
    let closed: Bool
    let candidatePending: Bool
    let failure: String?
    let subscriptions: [RouteSubscriptionDisplay]
    let nodes: [RouteNodeDisplay]
    let pools: [RoutePoolDisplay]

    enum CodingKeys: String, CodingKey {
        case generation
        case directEnabled = "direct_enabled"
        case activeLeases = "active_leases"
        case queuedLeases = "queued_leases"
        case closed
        case candidatePending = "candidate_pending"
        case failure, subscriptions, nodes, pools
    }

    init(
        generation: UInt64 = 0,
        directEnabled: Bool = false,
        activeLeases: UInt64 = 0,
        queuedLeases: UInt64 = 0,
        closed: Bool = false,
        candidatePending: Bool = false,
        failure: String? = nil,
        subscriptions: [RouteSubscriptionDisplay] = [],
        nodes: [RouteNodeDisplay] = [],
        pools: [RoutePoolDisplay] = []
    ) {
        self.generation = generation
        self.directEnabled = directEnabled
        self.activeLeases = activeLeases
        self.queuedLeases = queuedLeases
        self.closed = closed
        self.candidatePending = candidatePending
        self.failure = failure
        self.subscriptions = subscriptions
        self.nodes = nodes
        self.pools = pools
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        generation = try U64StringCodec.decodeIfPresent(from: c, forKey: .generation) ?? 0
        directEnabled = try c.decodeIfPresent(Bool.self, forKey: .directEnabled) ?? false
        activeLeases = try c.decodeIfPresent(UInt64.self, forKey: .activeLeases) ?? 0
        queuedLeases = try c.decodeIfPresent(UInt64.self, forKey: .queuedLeases) ?? 0
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
        candidatePending = try c.decodeIfPresent(Bool.self, forKey: .candidatePending) ?? false
        failure = try c.decodeIfPresent(String.self, forKey: .failure)
        subscriptions = try c.decodeIfPresent([RouteSubscriptionDisplay].self, forKey: .subscriptions) ?? []
        nodes = try c.decodeIfPresent([RouteNodeDisplay].self, forKey: .nodes) ?? []
        pools = try c.decodeIfPresent([RoutePoolDisplay].self, forKey: .pools) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try U64StringCodec.encode(generation, to: &c, forKey: .generation)
        try c.encode(directEnabled, forKey: .directEnabled)
        try c.encode(activeLeases, forKey: .activeLeases)
        try c.encode(queuedLeases, forKey: .queuedLeases)
        try c.encode(closed, forKey: .closed)
        try c.encode(candidatePending, forKey: .candidatePending)
        try c.encodeIfPresent(failure, forKey: .failure)
        try c.encode(subscriptions, forKey: .subscriptions)
        try c.encode(nodes, forKey: .nodes)
        try c.encode(pools, forKey: .pools)
    }
}

struct RouteOpsSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let catalog: RouteCatalogSnapshot
    let providerOverrides: [String: RouteChoiceValue]
    let frozenActiveRoutes: [String: RouteChoiceValue]
    let refreshingSubscriptions: [String]
    let loading: Bool
    let lastError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case catalog
        case providerOverrides = "provider_overrides"
        case frozenActiveRoutes = "frozen_active_routes"
        case refreshingSubscriptions = "refreshing_subscriptions"
        case loading
        case lastError = "last_error"
        case closed
    }

    init(
        nodeId: String = "local",
        catalog: RouteCatalogSnapshot = .init(),
        providerOverrides: [String: RouteChoiceValue] = [:],
        frozenActiveRoutes: [String: RouteChoiceValue] = [:],
        refreshingSubscriptions: [String] = [],
        loading: Bool = false,
        lastError: UiError? = nil,
        closed: Bool = false
    ) {
        self.nodeId = nodeId
        self.catalog = catalog
        self.providerOverrides = providerOverrides
        self.frozenActiveRoutes = frozenActiveRoutes
        self.refreshingSubscriptions = refreshingSubscriptions
        self.loading = loading
        self.lastError = lastError
        self.closed = closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        catalog = try c.decodeIfPresent(RouteCatalogSnapshot.self, forKey: .catalog) ?? .init()
        providerOverrides = try c.decodeIfPresent([String: RouteChoiceValue].self, forKey: .providerOverrides) ?? [:]
        frozenActiveRoutes = try c.decode([String: RouteChoiceValue].self, forKey: .frozenActiveRoutes)
        refreshingSubscriptions = try c.decodeIfPresent([String].self, forKey: .refreshingSubscriptions) ?? []
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

enum RouteOpsIntent: Sendable, Encodable, Equatable {
    case setNodeId(nodeId: String)
    case loadRoutes
    case subscribeRouteFeed(subscriptionId: String, url: String, firstPort: UInt32, fetchRoute: RouteChoiceValue)
    case importRouteFeed(subscriptionId: String, url: String, content: [UInt8], firstPort: UInt32)
    case refreshRouteFeed(subscriptionId: String, fetchRoute: RouteChoiceValue)
    case enableRouteNode(nodeId: String, enabled: Bool)
    case putRoutePool(pool: RoutePoolDisplay)
    case setProviderOverride(providerId: String, route: RouteChoiceValue)
    case clearProviderOverride(providerId: String)
    case freezeRunRoute(runCommandId: String, route: RouteChoiceValue)
    case releaseRunRoute(runCommandId: String)
    case syncFrozenActiveRoutes(activeRoutes: [String: RouteChoiceValue])
    case close

    enum CodingKeys: String, CodingKey {
        case kind, url, content, enabled, pool, route
        case subscriptionId = "subscription_id"
        case firstPort = "first_port"
        case fetchRoute = "fetch_route"
        case nodeId = "node_id"
        case providerId = "provider_id"
        case runCommandId = "run_command_id"
        case activeRoutes = "active_routes"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setNodeId(nodeId):
            try c.encode("set_node_id", forKey: .kind)
            try c.encode(nodeId, forKey: .nodeId)
        case .loadRoutes:
            try c.encode("load_routes", forKey: .kind)
        case let .subscribeRouteFeed(subscriptionId, url, firstPort, fetchRoute):
            try c.encode("subscribe_route_feed", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(url, forKey: .url)
            try c.encode(firstPort, forKey: .firstPort)
            try c.encode(fetchRoute, forKey: .fetchRoute)
        case let .importRouteFeed(subscriptionId, url, content, firstPort):
            try c.encode("import_route_feed", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(url, forKey: .url)
            try c.encode(content, forKey: .content)
            try c.encode(firstPort, forKey: .firstPort)
        case let .refreshRouteFeed(subscriptionId, fetchRoute):
            try c.encode("refresh_route_feed", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(fetchRoute, forKey: .fetchRoute)
        case let .enableRouteNode(nodeId, enabled):
            try c.encode("enable_route_node", forKey: .kind)
            try c.encode(nodeId, forKey: .nodeId)
            try c.encode(enabled, forKey: .enabled)
        case let .putRoutePool(pool):
            try c.encode("put_route_pool", forKey: .kind)
            try c.encode(pool, forKey: .pool)
        case let .setProviderOverride(providerId, route):
            try c.encode("set_provider_override", forKey: .kind)
            try c.encode(providerId, forKey: .providerId)
            try c.encode(route, forKey: .route)
        case let .clearProviderOverride(providerId):
            try c.encode("clear_provider_override", forKey: .kind)
            try c.encode(providerId, forKey: .providerId)
        case let .freezeRunRoute(runCommandId, route):
            try c.encode("freeze_run_route", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
            try c.encode(route, forKey: .route)
        case let .releaseRunRoute(runCommandId):
            try c.encode("release_run_route", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .syncFrozenActiveRoutes(activeRoutes):
            try c.encode("sync_frozen_active_routes", forKey: .kind)
            try c.encode(activeRoutes, forKey: .activeRoutes)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: Subscriptions (`trove_ui::management_ops::subscriptions` + `trove_core::library::catalog::subscription`)

enum SubscriptionKind: String, Sendable, Codable, Equatable, Hashable {
    case publicIdentity = "public_identity"
    case collection
}

struct ExternalId: Sendable, Codable, Equatable, Hashable {
    let namespace: String
    let value: String
}

enum IncludeTagMode: String, Sendable, Codable, Equatable, Hashable {
    case all
    case any
}

enum TagMatch: String, Sendable, Codable, Equatable, Hashable {
    case exact
    case contains
    case partial
}

enum SubscriptionRating: String, Sendable, Codable, Equatable, Hashable {
    case exclude
    case include
    case only
    case r18gOnly = "r18g_only"
}

enum SubscriptionPrice: String, Sendable, Codable, Equatable, Hashable {
    case include
    case freeOnly = "free_only"
    case paidOnly = "paid_only"
}

enum SubscriptionVideoQuality: String, Sendable, Codable, Equatable, Hashable {
    case all
    case best
}

enum CatalogMediaKind: String, Sendable, Codable, Equatable, Hashable {
    case video
    case image
    case imageSet = "image_set"
    case audio
    case archive
    case document
    case file
    case unknown
}

struct SubscriptionFilters: Sendable, Codable, Equatable, Hashable {
    let includeTags: [String]
    let excludeTags: [String]
    let titleInclude: String?
    let titleExclude: String?
    let includeTagMode: IncludeTagMode?
    let tagMatch: TagMatch?
    let mediaKinds: [CatalogMediaKind]
    let r18: SubscriptionRating?
    let accessibleOnly: Bool?
    let paid: SubscriptionPrice?
    let includeAttachments: Bool?
    let videoQuality: SubscriptionVideoQuality?

    enum CodingKeys: String, CodingKey {
        case includeTags = "include_tags"
        case excludeTags = "exclude_tags"
        case titleInclude = "title_include"
        case titleExclude = "title_exclude"
        case includeTagMode = "include_tag_mode"
        case tagMatch = "tag_match"
        case mediaKinds = "media_kinds"
        case r18
        case accessibleOnly = "accessible_only"
        case paid
        case includeAttachments = "include_attachments"
        case videoQuality = "video_quality"
    }

    init(
        includeTags: [String] = [],
        excludeTags: [String] = [],
        titleInclude: String? = nil,
        titleExclude: String? = nil,
        includeTagMode: IncludeTagMode? = nil,
        tagMatch: TagMatch? = nil,
        mediaKinds: [CatalogMediaKind] = [],
        r18: SubscriptionRating? = nil,
        accessibleOnly: Bool? = nil,
        paid: SubscriptionPrice? = nil,
        includeAttachments: Bool? = nil,
        videoQuality: SubscriptionVideoQuality? = nil
    ) {
        self.includeTags = includeTags
        self.excludeTags = excludeTags
        self.titleInclude = titleInclude
        self.titleExclude = titleExclude
        self.includeTagMode = includeTagMode
        self.tagMatch = tagMatch
        self.mediaKinds = mediaKinds
        self.r18 = r18
        self.accessibleOnly = accessibleOnly
        self.paid = paid
        self.includeAttachments = includeAttachments
        self.videoQuality = videoQuality
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        includeTags = try c.decodeIfPresent([String].self, forKey: .includeTags) ?? []
        excludeTags = try c.decodeIfPresent([String].self, forKey: .excludeTags) ?? []
        titleInclude = try c.decodeIfPresent(String.self, forKey: .titleInclude)
        titleExclude = try c.decodeIfPresent(String.self, forKey: .titleExclude)
        includeTagMode = try c.decodeIfPresent(IncludeTagMode.self, forKey: .includeTagMode)
        tagMatch = try c.decodeIfPresent(TagMatch.self, forKey: .tagMatch)
        mediaKinds = try c.decodeIfPresent([CatalogMediaKind].self, forKey: .mediaKinds) ?? []
        r18 = try c.decodeIfPresent(SubscriptionRating.self, forKey: .r18)
        accessibleOnly = try c.decodeIfPresent(Bool.self, forKey: .accessibleOnly)
        paid = try c.decodeIfPresent(SubscriptionPrice.self, forKey: .paid)
        includeAttachments = try c.decodeIfPresent(Bool.self, forKey: .includeAttachments)
        videoQuality = try c.decodeIfPresent(SubscriptionVideoQuality.self, forKey: .videoQuality)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        if !includeTags.isEmpty { try c.encode(includeTags, forKey: .includeTags) }
        if !excludeTags.isEmpty { try c.encode(excludeTags, forKey: .excludeTags) }
        try c.encodeIfPresent(titleInclude, forKey: .titleInclude)
        try c.encodeIfPresent(titleExclude, forKey: .titleExclude)
        try c.encodeIfPresent(includeTagMode, forKey: .includeTagMode)
        try c.encodeIfPresent(tagMatch, forKey: .tagMatch)
        if !mediaKinds.isEmpty { try c.encode(mediaKinds, forKey: .mediaKinds) }
        try c.encodeIfPresent(r18, forKey: .r18)
        try c.encodeIfPresent(accessibleOnly, forKey: .accessibleOnly)
        try c.encodeIfPresent(paid, forKey: .paid)
        try c.encodeIfPresent(includeAttachments, forKey: .includeAttachments)
        try c.encodeIfPresent(videoQuality, forKey: .videoQuality)
    }
}

enum SubscriptionInitialWindowKind: String, Sendable, Codable, Equatable, Hashable {
    case currentMonth = "current_month"
    case currentYear = "current_year"
    case since
    case all
    case headOnly = "head_only"

    var displayLabel: String {
        switch self {
        case .currentMonth: return "Current Month"
        case .currentYear: return "Current Year"
        case .since: return "Since Date"
        case .all: return "All History"
        case .headOnly: return "Head Only"
        }
    }
}

/// Externally tagged snake_case enum mirroring `trove_core::library::catalog::SubscriptionInitialWindow`.
enum SubscriptionInitialWindow: Sendable, Codable, Equatable, Hashable {
    case currentMonth
    case currentYear
    case since(String)
    case all
    case headOnly

    enum CodingKeys: String, CodingKey { case since }

    init(from decoder: Decoder) throws {
        if let single = try? decoder.singleValueContainer(),
           let raw = try? single.decode(String.self)
        {
            switch raw {
            case "current_month": self = .currentMonth; return
            case "current_year": self = .currentYear; return
            case "all": self = .all; return
            case "head_only": self = .headOnly; return
            default:
                throw DecodingError.dataCorruptedError(in: single, debugDescription: "Unknown SubscriptionInitialWindow \(raw)")
            }
        }
        let c = try decoder.container(keyedBy: CodingKeys.self)
        self = .since(try c.decode(String.self, forKey: .since))
    }

    func encode(to encoder: Encoder) throws {
        switch self {
        case .currentMonth:
            var s = encoder.singleValueContainer()
            try s.encode("current_month")
        case .currentYear:
            var s = encoder.singleValueContainer()
            try s.encode("current_year")
        case let .since(value):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(value, forKey: .since)
        case .all:
            var s = encoder.singleValueContainer()
            try s.encode("all")
        case .headOnly:
            var s = encoder.singleValueContainer()
            try s.encode("head_only")
        }
    }

    var kind: SubscriptionInitialWindowKind {
        switch self {
        case .currentMonth: return .currentMonth
        case .currentYear: return .currentYear
        case .since: return .since
        case .all: return .all
        case .headOnly: return .headOnly
        }
    }
}

/// Externally tagged snake_case enum mirroring `trove_core::library::catalog::SubscriptionRoute`.
enum SubscriptionRoute: Sendable, Codable, Equatable, Hashable {
    case inherit
    case local
    case direct
    case node(String)
    case pool(String)

    enum CodingKeys: String, CodingKey { case node, pool }

    init(from decoder: Decoder) throws {
        if let single = try? decoder.singleValueContainer(),
           let raw = try? single.decode(String.self)
        {
            switch raw {
            case "inherit": self = .inherit; return
            case "local": self = .local; return
            case "direct": self = .direct; return
            default:
                throw DecodingError.dataCorruptedError(in: single, debugDescription: "Unknown SubscriptionRoute \(raw)")
            }
        }
        let c = try decoder.container(keyedBy: CodingKeys.self)
        if c.contains(.node) {
            self = .node(try c.decode(String.self, forKey: .node))
        } else if c.contains(.pool) {
            self = .pool(try c.decode(String.self, forKey: .pool))
        } else {
            throw DecodingError.dataCorrupted(
                DecodingError.Context(codingPath: decoder.codingPath, debugDescription: "Invalid SubscriptionRoute object")
            )
        }
    }

    func encode(to encoder: Encoder) throws {
        switch self {
        case .inherit:
            var s = encoder.singleValueContainer()
            try s.encode("inherit")
        case .local:
            var s = encoder.singleValueContainer()
            try s.encode("local")
        case .direct:
            var s = encoder.singleValueContainer()
            try s.encode("direct")
        case let .node(id):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(id, forKey: .node)
        case let .pool(id):
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(id, forKey: .pool)
        }
    }

    var asRouteChoiceValue: RouteChoiceValue {
        switch self {
        case .inherit: return .inherit
        case .local: return .local
        case .direct: return .direct
        case let .node(id): return .node(nodeId: id)
        case let .pool(id): return .pool(poolId: id)
        }
    }

    init(routeChoice: RouteChoiceValue) {
        switch routeChoice {
        case .inherit: self = .inherit
        case .local: self = .local
        case .direct: self = .direct
        case let .node(id): self = .node(id)
        case let .pool(id): self = .pool(id)
        }
    }
}

struct SubscriptionConfig: Sendable, Codable, Equatable, Hashable {
    let enabled: Bool
    let intervalSecs: UInt32
    let manualOnly: Bool
    let filters: SubscriptionFilters
    let routePolicy: SubscriptionRoute
    let executionNodeId: String
    let parentItemId: String?
    let accountRef: String?
    let initialWindow: SubscriptionInitialWindow?

    enum CodingKeys: String, CodingKey {
        case enabled
        case intervalSecs = "interval_secs"
        case manualOnly = "manual_only"
        case filters
        case routePolicy = "route_policy"
        case executionNodeId = "execution_node_id"
        case parentItemId = "parent_item_id"
        case accountRef = "account_ref"
        case initialWindow = "initial_window"
    }

    init(
        enabled: Bool = true,
        intervalSecs: UInt32 = 3600,
        manualOnly: Bool = false,
        filters: SubscriptionFilters = .init(),
        routePolicy: SubscriptionRoute = .inherit,
        executionNodeId: String = "local",
        parentItemId: String? = nil,
        accountRef: String? = nil,
        initialWindow: SubscriptionInitialWindow? = nil
    ) {
        self.enabled = enabled
        self.intervalSecs = intervalSecs
        self.manualOnly = manualOnly
        self.filters = filters
        self.routePolicy = routePolicy
        self.executionNodeId = executionNodeId
        self.parentItemId = parentItemId
        self.accountRef = accountRef
        self.initialWindow = initialWindow
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        enabled = try c.decode(Bool.self, forKey: .enabled)
        intervalSecs = try c.decode(UInt32.self, forKey: .intervalSecs)
        manualOnly = try c.decodeIfPresent(Bool.self, forKey: .manualOnly) ?? false
        filters = try c.decodeIfPresent(SubscriptionFilters.self, forKey: .filters) ?? .init()
        routePolicy = try c.decodeIfPresent(SubscriptionRoute.self, forKey: .routePolicy) ?? .inherit
        executionNodeId = try c.decode(String.self, forKey: .executionNodeId)
        parentItemId = try c.decodeIfPresent(String.self, forKey: .parentItemId)
        accountRef = try c.decodeIfPresent(String.self, forKey: .accountRef)
        initialWindow = try c.decodeIfPresent(SubscriptionInitialWindow.self, forKey: .initialWindow)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(enabled, forKey: .enabled)
        try c.encode(intervalSecs, forKey: .intervalSecs)
        if manualOnly {
            try c.encode(manualOnly, forKey: .manualOnly)
        }
        try c.encode(filters, forKey: .filters)
        if routePolicy != .inherit {
            try c.encode(routePolicy, forKey: .routePolicy)
        }
        try c.encode(executionNodeId, forKey: .executionNodeId)
        try c.encode(parentItemId, forKey: .parentItemId)
        try c.encode(accountRef, forKey: .accountRef)
        try c.encodeIfPresent(initialWindow, forKey: .initialWindow)
    }
}

struct SubscriptionDraft: Sendable, Codable, Equatable, Hashable {
    let kind: SubscriptionKind
    let title: String
    let externalId: ExternalId
    let sourceProvider: String
    let config: SubscriptionConfig

    enum CodingKeys: String, CodingKey {
        case kind, title
        case externalId = "external_id"
        case sourceProvider = "source_provider"
        case config
    }
}

struct SubscriptionTargetCapabilities: Sendable, Codable, Equatable, Hashable {
    let kind: SubscriptionKind
    let targetPrefix: String?
    let initialWindows: [SubscriptionInitialWindowKind]
    let defaultInitialWindow: SubscriptionInitialWindowKind?
    let videoQualities: [SubscriptionVideoQuality]
    let filterRebind: Bool
    let authorUsername: Bool
    let retryScan: Bool
    let continuousHistory: Bool
    let historyTarget: Bool
    let manualOnly: Bool

    enum CodingKeys: String, CodingKey {
        case kind
        case targetPrefix = "target_prefix"
        case initialWindows = "initial_windows"
        case defaultInitialWindow = "default_initial_window"
        case videoQualities = "video_qualities"
        case filterRebind = "filter_rebind"
        case authorUsername = "author_username"
        case retryScan = "retry_scan"
        case continuousHistory = "continuous_history"
        case historyTarget = "history_target"
        case manualOnly = "manual_only"
    }

    init(
        kind: SubscriptionKind = .publicIdentity,
        targetPrefix: String? = nil,
        initialWindows: [SubscriptionInitialWindowKind] = [],
        defaultInitialWindow: SubscriptionInitialWindowKind? = nil,
        videoQualities: [SubscriptionVideoQuality] = [],
        filterRebind: Bool = false,
        authorUsername: Bool = false,
        retryScan: Bool = false,
        continuousHistory: Bool = false,
        historyTarget: Bool = false,
        manualOnly: Bool = false
    ) {
        self.kind = kind
        self.targetPrefix = targetPrefix
        self.initialWindows = initialWindows
        self.defaultInitialWindow = defaultInitialWindow
        self.videoQualities = videoQualities
        self.filterRebind = filterRebind
        self.authorUsername = authorUsername
        self.retryScan = retryScan
        self.continuousHistory = continuousHistory
        self.historyTarget = historyTarget
        self.manualOnly = manualOnly
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        kind = try c.decode(SubscriptionKind.self, forKey: .kind)
        targetPrefix = try c.decodeIfPresent(String.self, forKey: .targetPrefix)
        initialWindows = try c.decodeIfPresent([SubscriptionInitialWindowKind].self, forKey: .initialWindows) ?? []
        defaultInitialWindow = try c.decodeIfPresent(SubscriptionInitialWindowKind.self, forKey: .defaultInitialWindow)
        videoQualities = try c.decodeIfPresent([SubscriptionVideoQuality].self, forKey: .videoQualities) ?? []
        filterRebind = try c.decodeIfPresent(Bool.self, forKey: .filterRebind) ?? false
        authorUsername = try c.decodeIfPresent(Bool.self, forKey: .authorUsername) ?? false
        retryScan = try c.decodeIfPresent(Bool.self, forKey: .retryScan) ?? false
        continuousHistory = try c.decodeIfPresent(Bool.self, forKey: .continuousHistory) ?? false
        historyTarget = try c.decodeIfPresent(Bool.self, forKey: .historyTarget) ?? false
        manualOnly = try c.decodeIfPresent(Bool.self, forKey: .manualOnly) ?? false
    }
}

struct ProviderSubscriptionCapabilities: Sendable, Codable, Equatable, Hashable {
    let targets: [SubscriptionTargetCapabilities]

    init(targets: [SubscriptionTargetCapabilities] = []) {
        self.targets = targets
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        targets = try c.decodeIfPresent([SubscriptionTargetCapabilities].self, forKey: .targets) ?? []
    }

    func forTarget(kind: SubscriptionKind, target: String) -> SubscriptionTargetCapabilities? {
        targets
            .filter { rule in
                rule.kind == kind && (rule.targetPrefix.map { target.hasPrefix($0) } ?? true)
            }
            .max(by: { ($0.targetPrefix?.count ?? 0) < ($1.targetPrefix?.count ?? 0) })
    }
}

struct ProviderManifestMetadata: Sendable, Codable, Equatable, Hashable {
    let view: JSONValue?
    let diagnostics: [JSONValue]
    let subscriptions: ProviderSubscriptionCapabilities?
    let discoveryStats: Bool

    enum CodingKeys: String, CodingKey {
        case view, diagnostics, subscriptions
        case discoveryStats = "discovery_stats"
    }

    init(
        view: JSONValue? = nil,
        diagnostics: [JSONValue] = [],
        subscriptions: ProviderSubscriptionCapabilities? = nil,
        discoveryStats: Bool = false
    ) {
        self.view = view
        self.diagnostics = diagnostics
        self.subscriptions = subscriptions
        self.discoveryStats = discoveryStats
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        view = try c.decodeIfPresent(JSONValue.self, forKey: .view)
        diagnostics = try c.decodeIfPresent([JSONValue].self, forKey: .diagnostics) ?? []
        subscriptions = try c.decodeIfPresent(ProviderSubscriptionCapabilities.self, forKey: .subscriptions)
        discoveryStats = try c.decodeIfPresent(Bool.self, forKey: .discoveryStats) ?? false
    }
}

struct ProviderAccountOption: Sendable, Codable, Equatable, Hashable {
    let accountId: String
    let provider: String
    let label: String
    let enabled: Bool
    let credentialReady: Bool

    enum CodingKeys: String, CodingKey {
        case accountId = "account_id"
        case provider, label, enabled
        case credentialReady = "credential_ready"
    }
}

struct SettledRunSummary: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let startedAtMs: Int64
    let finishedAtMs: Int64?
    let state: String
    let published: UInt64
    let failed: UInt64
    let skipped: UInt64
    let projectionQuarantined: UInt64
    let diagnosticLabel: String?

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case startedAtMs = "started_at_ms"
        case finishedAtMs = "finished_at_ms"
        case state, published, failed, skipped
        case projectionQuarantined = "projection_quarantined"
        case diagnosticLabel = "diagnostic_label"
    }

    init(
        commandId: String,
        startedAtMs: Int64,
        finishedAtMs: Int64? = nil,
        state: String,
        published: UInt64 = 0,
        failed: UInt64 = 0,
        skipped: UInt64 = 0,
        projectionQuarantined: UInt64 = 0,
        diagnosticLabel: String? = nil
    ) {
        self.commandId = commandId
        self.startedAtMs = startedAtMs
        self.finishedAtMs = finishedAtMs
        self.state = state
        self.published = published
        self.failed = failed
        self.skipped = skipped
        self.projectionQuarantined = projectionQuarantined
        self.diagnosticLabel = diagnosticLabel
    }
}

struct SubscriptionLiveProgress: Sendable, Codable, Equatable {
    let runCommandId: String
    let phase: String
    let percent: UInt32?
    let ratePerSec: Double?
    let etaSeconds: UInt64?
    let stale: Bool

    enum CodingKeys: String, CodingKey {
        case runCommandId = "run_command_id"
        case phase, percent
        case ratePerSec = "rate_per_sec"
        case etaSeconds = "eta_seconds"
        case stale
    }
}

/// Mirrors `trove_ui::management_ops::subscriptions::RunNowState` (`#[serde(tag = "status", rename_all = "snake_case")]`).
enum RunNowState: Sendable, Codable, Equatable, Hashable {
    case pending(requestId: String)
    case accepted(requestId: String, runCommandId: String)
    case reused(requestId: String, runCommandId: String)
    case deferred(requestId: String, reason: String, blockingRunId: String?, earliestAtMs: Int64?, pendingWakeup: Bool)
    case rejected(requestId: String, reason: String)
    case cancelled(requestId: String)
    case unknownAwaitingReconcile(requestId: String)

    enum CodingKeys: String, CodingKey {
        case status, reason
        case requestId = "request_id"
        case runCommandId = "run_command_id"
        case blockingRunId = "blocking_run_id"
        case earliestAtMs = "earliest_at_ms"
        case pendingWakeup = "pending_wakeup"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let status = try c.decode(String.self, forKey: .status)
        let requestId = try c.decode(String.self, forKey: .requestId)
        switch status {
        case "pending":
            self = .pending(requestId: requestId)
        case "accepted":
            self = .accepted(requestId: requestId, runCommandId: try c.decode(String.self, forKey: .runCommandId))
        case "reused":
            self = .reused(requestId: requestId, runCommandId: try c.decode(String.self, forKey: .runCommandId))
        case "deferred":
            self = .deferred(
                requestId: requestId,
                reason: try c.decode(String.self, forKey: .reason),
                blockingRunId: try c.decodeIfPresent(String.self, forKey: .blockingRunId),
                earliestAtMs: try c.decodeIfPresent(Int64.self, forKey: .earliestAtMs),
                pendingWakeup: try c.decodeIfPresent(Bool.self, forKey: .pendingWakeup) ?? false
            )
        case "rejected":
            self = .rejected(requestId: requestId, reason: try c.decode(String.self, forKey: .reason))
        case "cancelled":
            self = .cancelled(requestId: requestId)
        case "unknown_awaiting_reconcile":
            self = .unknownAwaitingReconcile(requestId: requestId)
        default:
            throw DecodingError.dataCorruptedError(forKey: .status, in: c, debugDescription: "Unknown RunNowState \(status)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .pending(requestId):
            try c.encode("pending", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
        case let .accepted(requestId, runCommandId):
            try c.encode("accepted", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .reused(requestId, runCommandId):
            try c.encode("reused", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .deferred(requestId, reason, blockingRunId, earliestAtMs, pendingWakeup):
            try c.encode("deferred", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
            try c.encode(reason, forKey: .reason)
            try c.encodeIfPresent(blockingRunId, forKey: .blockingRunId)
            try c.encodeIfPresent(earliestAtMs, forKey: .earliestAtMs)
            try c.encode(pendingWakeup, forKey: .pendingWakeup)
        case let .rejected(requestId, reason):
            try c.encode("rejected", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
            try c.encode(reason, forKey: .reason)
        case let .cancelled(requestId):
            try c.encode("cancelled", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
        case let .unknownAwaitingReconcile(requestId):
            try c.encode("unknown_awaiting_reconcile", forKey: .status)
            try c.encode(requestId, forKey: .requestId)
        }
    }

    var requestId: String {
        switch self {
        case let .pending(id),
             let .accepted(id, _),
             let .reused(id, _),
             let .deferred(id, _, _, _, _),
             let .rejected(id, _),
             let .cancelled(id),
             let .unknownAwaitingReconcile(id):
            return id
        }
    }

    var canWithdrawPending: Bool {
        switch self {
        case .pending: return true
        case let .deferred(_, _, _, _, pendingWakeup): return pendingWakeup
        default: return false
        }
    }

    var runCommandId: String? {
        switch self {
        case let .accepted(_, runId), let .reused(_, runId): return runId
        default: return nil
        }
    }

    var displayLabel: String {
        switch self {
        case let .pending(req):
            return "Pending (req: \(req))"
        case let .accepted(req, run):
            return "Accepted (req: \(req) → job: \(run))"
        case let .reused(req, run):
            return "Reused (req: \(req) → job: \(run))"
        case let .deferred(req, reason, blocking, earliest, wakeup):
            var parts = ["Deferred: \(reason) (req: \(req))"]
            if let blocking { parts.append("blocking: \(blocking)") }
            if let earliest { parts.append("earliest: \(earliest)ms") }
            if wakeup { parts.append("wakeup queued") }
            return parts.joined(separator: " · ")
        case let .rejected(req, reason):
            return "Rejected: \(reason) (req: \(req))"
        case let .cancelled(req):
            return "Withdrawn (req: \(req))"
        case let .unknownAwaitingReconcile(req):
            return "Awaiting Reconcile (req: \(req))"
        }
    }
}

struct SubscriptionRowState: Sendable, Codable, Equatable {
    let subscriptionId: String
    let revision: UInt64
    let draft: SubscriptionDraft
    let draftDirty: Bool
    let draftBaseRevision: UInt64?
    let draftConflict: Bool
    let serverRevision: UInt64?
    let nextCheckAtMs: Int64?
    let nextRunAtMs: Int64?
    let blockedReason: String?
    let effectiveRoute: EffectiveRouteDisplay
    let activeRunCommandId: String?
    let activeRouteChoice: RouteChoiceValue?
    let liveProgress: SubscriptionLiveProgress?
    let runNow: RunNowState?
    /// Authoritative Rust-computed eligibility flags & canonical `"trove"` observation key (Wave 3B P0 #5).
    let canWithdrawPending: Bool
    let canCancelActiveJob: Bool
    let observationKey: JobObservationKey?
    let lastSettledRun: SettledRunSummary?
    let settledQuarantineCount: UInt64
    let runHistory: [SettledRunSummary]

    var effectiveNextRunAtMs: Int64? {
        nextRunAtMs ?? nextCheckAtMs
    }

    enum CodingKeys: String, CodingKey {
        case subscriptionId = "subscription_id"
        case revision, draft
        case draftDirty = "draft_dirty"
        case draftBaseRevision = "draft_base_revision"
        case draftConflict = "draft_conflict"
        case serverRevision = "server_revision"
        case nextCheckAtMs = "next_check_at_ms"
        case nextRunAtMs = "next_run_at_ms"
        case blockedReason = "blocked_reason"
        case effectiveRoute = "effective_route"
        case activeRunCommandId = "active_run_command_id"
        case activeRouteChoice = "active_route_choice"
        case liveProgress = "live_progress"
        case runNow = "run_now"
        case canWithdrawPending = "can_withdraw_pending"
        case canCancelActiveJob = "can_cancel_active_job"
        case observationKey = "observation_key"
        case lastSettledRun = "last_settled_run"
        case settledQuarantineCount = "settled_quarantine_count"
        case runHistory = "run_history"
    }

    init(
        subscriptionId: String,
        revision: UInt64 = 1,
        draft: SubscriptionDraft,
        draftDirty: Bool = false,
        draftBaseRevision: UInt64? = nil,
        draftConflict: Bool = false,
        serverRevision: UInt64? = nil,
        nextCheckAtMs: Int64? = nil,
        nextRunAtMs: Int64? = nil,
        blockedReason: String? = nil,
        effectiveRoute: EffectiveRouteDisplay = .init(),
        activeRunCommandId: String? = nil,
        activeRouteChoice: RouteChoiceValue? = nil,
        liveProgress: SubscriptionLiveProgress? = nil,
        runNow: RunNowState? = nil,
        canWithdrawPending: Bool? = nil,
        canCancelActiveJob: Bool? = nil,
        observationKey: JobObservationKey? = nil,
        lastSettledRun: SettledRunSummary? = nil,
        settledQuarantineCount: UInt64 = 0,
        runHistory: [SettledRunSummary] = []
    ) {
        self.subscriptionId = subscriptionId
        self.revision = revision
        self.draft = draft
        self.draftDirty = draftDirty
        self.draftBaseRevision = draftBaseRevision
        self.draftConflict = draftConflict
        self.serverRevision = serverRevision
        self.nextCheckAtMs = nextCheckAtMs ?? nextRunAtMs
        self.nextRunAtMs = nextRunAtMs ?? nextCheckAtMs
        self.blockedReason = blockedReason
        self.effectiveRoute = effectiveRoute
        self.activeRunCommandId = activeRunCommandId
        self.activeRouteChoice = activeRouteChoice
        self.liveProgress = liveProgress
        self.runNow = runNow
        self.canWithdrawPending = canWithdrawPending ?? (runNow?.canWithdrawPending ?? false)
        let activeCmd = activeRunCommandId ?? runNow?.runCommandId
        self.canCancelActiveJob = canCancelActiveJob ?? (activeCmd != nil)
        self.observationKey = observationKey ?? activeCmd.map {
            JobObservationKey(
                nodeId: draft.config.executionNodeId,
                workspaceId: "default",
                namespace: "trove",
                runCommandId: $0
            )
        }
        self.lastSettledRun = lastSettledRun
        self.settledQuarantineCount = settledQuarantineCount
        self.runHistory = runHistory
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        subscriptionId = try c.decode(String.self, forKey: .subscriptionId)
        revision = try U64StringCodec.decode(from: c, forKey: .revision)
        draft = try c.decode(SubscriptionDraft.self, forKey: .draft)
        draftDirty = try c.decodeIfPresent(Bool.self, forKey: .draftDirty) ?? false
        draftBaseRevision = try U64StringCodec.decodeIfPresent(from: c, forKey: .draftBaseRevision)
        draftConflict = try c.decodeIfPresent(Bool.self, forKey: .draftConflict) ?? false
        serverRevision = try U64StringCodec.decodeIfPresent(from: c, forKey: .serverRevision)
        let decodedCheck = try c.decodeIfPresent(Int64.self, forKey: .nextCheckAtMs)
        let decodedRun = try c.decodeIfPresent(Int64.self, forKey: .nextRunAtMs)
        nextCheckAtMs = decodedCheck ?? decodedRun
        nextRunAtMs = decodedRun ?? decodedCheck
        blockedReason = try c.decodeIfPresent(String.self, forKey: .blockedReason)
        effectiveRoute = try c.decodeIfPresent(EffectiveRouteDisplay.self, forKey: .effectiveRoute) ?? .init()
        activeRunCommandId = try c.decodeIfPresent(String.self, forKey: .activeRunCommandId)
        activeRouteChoice = try c.decodeIfPresent(RouteChoiceValue.self, forKey: .activeRouteChoice)
        liveProgress = try c.decodeIfPresent(SubscriptionLiveProgress.self, forKey: .liveProgress)
        runNow = try c.decodeIfPresent(RunNowState.self, forKey: .runNow)
        canWithdrawPending = try c.decodeIfPresent(Bool.self, forKey: .canWithdrawPending) ?? false
        canCancelActiveJob = try c.decodeIfPresent(Bool.self, forKey: .canCancelActiveJob) ?? false
        observationKey = try c.decodeIfPresent(JobObservationKey.self, forKey: .observationKey)
        lastSettledRun = try c.decodeIfPresent(SettledRunSummary.self, forKey: .lastSettledRun)
        settledQuarantineCount = try c.decodeIfPresent(UInt64.self, forKey: .settledQuarantineCount) ?? 0
        runHistory = try c.decodeIfPresent([SettledRunSummary].self, forKey: .runHistory) ?? []
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(subscriptionId, forKey: .subscriptionId)
        try U64StringCodec.encode(revision, to: &c, forKey: .revision)
        try c.encode(draft, forKey: .draft)
        try c.encode(draftDirty, forKey: .draftDirty)
        try U64StringCodec.encodeIfPresent(draftBaseRevision, to: &c, forKey: .draftBaseRevision)
        try c.encode(draftConflict, forKey: .draftConflict)
        try U64StringCodec.encodeIfPresent(serverRevision, to: &c, forKey: .serverRevision)
        try c.encodeIfPresent(nextCheckAtMs, forKey: .nextCheckAtMs)
        try c.encodeIfPresent(nextRunAtMs, forKey: .nextRunAtMs)
        try c.encodeIfPresent(blockedReason, forKey: .blockedReason)
        try c.encode(effectiveRoute, forKey: .effectiveRoute)
        try c.encodeIfPresent(activeRunCommandId, forKey: .activeRunCommandId)
        try c.encodeIfPresent(activeRouteChoice, forKey: .activeRouteChoice)
        try c.encodeIfPresent(liveProgress, forKey: .liveProgress)
        try c.encodeIfPresent(runNow, forKey: .runNow)
        try c.encode(canWithdrawPending, forKey: .canWithdrawPending)
        try c.encode(canCancelActiveJob, forKey: .canCancelActiveJob)
        try c.encodeIfPresent(observationKey, forKey: .observationKey)
        try c.encodeIfPresent(lastSettledRun, forKey: .lastSettledRun)
        try c.encode(settledQuarantineCount, forKey: .settledQuarantineCount)
        try c.encode(runHistory, forKey: .runHistory)
    }
}

struct ProviderGroupState: Sendable, Codable, Equatable {
    let providerId: String
    let label: String
    let pluginAvailable: Bool
    let authorized: Bool
    let unavailableReason: String?
    let totalSubscriptionCount: UInt64
    let supportsPaidSync: Bool
    let providerRouteOverride: RouteChoiceValue?
    let routeReady: Bool
    let routeUnavailableReason: String?
    let accounts: [ProviderAccountOption]
    let manifestMetadata: ProviderManifestMetadata?
    let entries: [SubscriptionRowState]
    let nextCursor: String?
    let hasMore: Bool
    let loadingPage: Bool

    enum CodingKeys: String, CodingKey {
        case providerId = "provider_id"
        case label
        case pluginAvailable = "plugin_available"
        case authorized
        case unavailableReason = "unavailable_reason"
        case totalSubscriptionCount = "total_subscription_count"
        case supportsPaidSync = "supports_paid_sync"
        case providerRouteOverride = "provider_route_override"
        case routeReady = "route_ready"
        case routeUnavailableReason = "route_unavailable_reason"
        case accounts
        case manifestMetadata = "manifest_metadata"
        case entries
        case nextCursor = "next_cursor"
        case hasMore = "has_more"
        case loadingPage = "loading_page"
    }

    init(
        providerId: String,
        label: String,
        pluginAvailable: Bool = true,
        authorized: Bool = true,
        unavailableReason: String? = nil,
        totalSubscriptionCount: UInt64 = 0,
        supportsPaidSync: Bool = false,
        providerRouteOverride: RouteChoiceValue? = nil,
        routeReady: Bool = true,
        routeUnavailableReason: String? = nil,
        accounts: [ProviderAccountOption] = [],
        manifestMetadata: ProviderManifestMetadata? = nil,
        entries: [SubscriptionRowState] = [],
        nextCursor: String? = nil,
        hasMore: Bool = false,
        loadingPage: Bool = false
    ) {
        self.providerId = providerId
        self.label = label
        self.pluginAvailable = pluginAvailable
        self.authorized = authorized
        self.unavailableReason = unavailableReason
        self.totalSubscriptionCount = totalSubscriptionCount
        self.supportsPaidSync = supportsPaidSync
        self.providerRouteOverride = providerRouteOverride
        self.routeReady = routeReady
        self.routeUnavailableReason = routeUnavailableReason
        self.accounts = accounts
        self.manifestMetadata = manifestMetadata
        self.entries = entries
        self.nextCursor = nextCursor
        self.hasMore = hasMore
        self.loadingPage = loadingPage
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        providerId = try c.decode(String.self, forKey: .providerId)
        label = try c.decode(String.self, forKey: .label)
        pluginAvailable = try c.decodeIfPresent(Bool.self, forKey: .pluginAvailable) ?? true
        authorized = try c.decodeIfPresent(Bool.self, forKey: .authorized) ?? true
        unavailableReason = try c.decodeIfPresent(String.self, forKey: .unavailableReason)
        totalSubscriptionCount = try c.decodeIfPresent(UInt64.self, forKey: .totalSubscriptionCount) ?? 0
        supportsPaidSync = try c.decodeIfPresent(Bool.self, forKey: .supportsPaidSync) ?? false
        providerRouteOverride = try c.decodeIfPresent(RouteChoiceValue.self, forKey: .providerRouteOverride)
        routeReady = try c.decodeIfPresent(Bool.self, forKey: .routeReady) ?? false
        routeUnavailableReason = try c.decodeIfPresent(String.self, forKey: .routeUnavailableReason)
        accounts = try c.decodeIfPresent([ProviderAccountOption].self, forKey: .accounts) ?? []
        manifestMetadata = try c.decodeIfPresent(ProviderManifestMetadata.self, forKey: .manifestMetadata)
        entries = try c.decodeIfPresent([SubscriptionRowState].self, forKey: .entries) ?? []
        nextCursor = try c.decodeIfPresent(String.self, forKey: .nextCursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
        loadingPage = try c.decodeIfPresent(Bool.self, forKey: .loadingPage) ?? false
    }

    var canAddSubscription: Bool {
        pluginAvailable && authorized
    }

    /// Accounts strictly scoped to this provider group (enforcing zero cross-provider leakage).
    var scopedAccounts: [ProviderAccountOption] {
        accounts.filter { $0.provider == providerId }
    }
}

enum PaidSyncItemStatus: String, Sendable, Codable, Equatable, Hashable {
    case added
    case existing
    case conflict
    case mayPause = "may_pause"

    var displayLabel: String {
        switch self {
        case .added: return "Added"
        case .existing: return "Existing"
        case .conflict: return "Conflict"
        case .mayPause: return "May Pause"
        }
    }
}

struct PaidSyncPreviewItemState: Sendable, Codable, Equatable, Hashable {
    let targetKey: String
    let displayName: String
    let status: PaidSyncItemStatus
    let existingSubscriptionId: String?
    let conflictReason: String?
    let expiresAtMs: Int64?
    let paid: Bool
    let planLabel: String?

    enum CodingKeys: String, CodingKey {
        case targetKey = "target_key"
        case displayName = "display_name"
        case status
        case existingSubscriptionId = "existing_subscription_id"
        case conflictReason = "conflict_reason"
        case expiresAtMs = "expires_at_ms"
        case paid
        case planLabel = "plan_label"
    }

    init(
        targetKey: String,
        displayName: String,
        status: PaidSyncItemStatus,
        existingSubscriptionId: String? = nil,
        conflictReason: String? = nil,
        expiresAtMs: Int64? = nil,
        paid: Bool = true,
        planLabel: String? = nil
    ) {
        self.targetKey = targetKey
        self.displayName = displayName
        self.status = status
        self.existingSubscriptionId = existingSubscriptionId
        self.conflictReason = conflictReason
        self.expiresAtMs = expiresAtMs
        self.paid = paid
        self.planLabel = planLabel
    }
}

typealias PaidSyncItemPreview = PaidSyncPreviewItemState

enum PaidSyncReconcileOutcome: String, Sendable, Codable, Equatable, Hashable {
    case created
    case reused
    case paused
    case conflict
    case skippedIncomplete = "skipped_incomplete"
    case skippedPolicy = "skipped_policy"
}

struct PaidSyncReconcileItemState: Sendable, Codable, Equatable, Hashable {
    let targetKey: String
    let outcome: PaidSyncReconcileOutcome
    let subscriptionId: String?
    let reason: String?

    enum CodingKeys: String, CodingKey {
        case targetKey = "target_key"
        case outcome
        case subscriptionId = "subscription_id"
        case reason
    }
}

struct PaidSyncApplyReceiptState: Sendable, Codable, Equatable, Hashable {
    let commandId: String
    let previewId: String
    let complete: Bool
    let pauseMissing: Bool
    let duplicate: Bool
    let createdCount: UInt64
    let reusedCount: UInt64
    let pausedCount: UInt64
    let conflictCount: UInt64
    let items: [PaidSyncReconcileItemState]

    enum CodingKeys: String, CodingKey {
        case commandId = "command_id"
        case previewId = "preview_id"
        case complete
        case pauseMissing = "pause_missing"
        case duplicate
        case createdCount = "created_count"
        case reusedCount = "reused_count"
        case pausedCount = "paused_count"
        case conflictCount = "conflict_count"
        case items
    }

    init(
        commandId: String,
        previewId: String,
        complete: Bool,
        pauseMissing: Bool,
        duplicate: Bool = false,
        createdCount: UInt64 = 0,
        reusedCount: UInt64 = 0,
        pausedCount: UInt64 = 0,
        conflictCount: UInt64 = 0,
        items: [PaidSyncReconcileItemState] = []
    ) {
        self.commandId = commandId
        self.previewId = previewId
        self.complete = complete
        self.pauseMissing = pauseMissing
        self.duplicate = duplicate
        self.createdCount = createdCount
        self.reusedCount = reusedCount
        self.pausedCount = pausedCount
        self.conflictCount = conflictCount
        self.items = items
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        commandId = try c.decode(String.self, forKey: .commandId)
        previewId = try c.decode(String.self, forKey: .previewId)
        complete = try c.decode(Bool.self, forKey: .complete)
        pauseMissing = try c.decode(Bool.self, forKey: .pauseMissing)
        duplicate = try c.decodeIfPresent(Bool.self, forKey: .duplicate) ?? false
        createdCount = try c.decodeIfPresent(UInt64.self, forKey: .createdCount) ?? 0
        reusedCount = try c.decodeIfPresent(UInt64.self, forKey: .reusedCount) ?? 0
        pausedCount = try c.decodeIfPresent(UInt64.self, forKey: .pausedCount) ?? 0
        conflictCount = try c.decodeIfPresent(UInt64.self, forKey: .conflictCount) ?? 0
        items = try c.decodeIfPresent([PaidSyncReconcileItemState].self, forKey: .items) ?? []
    }
}

struct PaidSyncPreviewState: Sendable, Codable, Equatable, Hashable {
    let previewId: String
    let nodeId: String
    let workspaceId: String
    let provider: String
    let accountId: String
    let batchId: String
    let ruleVersion: UInt64
    let createdAtMs: UInt64
    let expiresAtMs: UInt64
    let complete: Bool
    /// Authoritative Rust-computed expiry & pause-missing eligibility (Wave 3B P0 #5 / C03).
    let isExpired: Bool
    let canApplyPauseMissing: Bool
    let incompleteReason: String?
    let indeterminateCount: UInt64
    let warnings: [String]
    let items: [PaidSyncPreviewItemState]
    let addedCount: UInt64
    let existingCount: UInt64
    let conflictCount: UInt64
    let mayPauseCount: UInt64
    let lastReceipt: PaidSyncApplyReceiptState?

    enum CodingKeys: String, CodingKey {
        case previewId = "preview_id"
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case provider
        case accountId = "account_id"
        case batchId = "batch_id"
        case ruleVersion = "rule_version"
        case createdAtMs = "created_at_ms"
        case expiresAtMs = "expires_at_ms"
        case complete
        case isExpired = "is_expired"
        case canApplyPauseMissing = "can_apply_pause_missing"
        case incompleteReason = "incomplete_reason"
        case indeterminateCount = "indeterminate_count"
        case warnings
        case items
        case addedCount = "added_count"
        case existingCount = "existing_count"
        case conflictCount = "conflict_count"
        case mayPauseCount = "may_pause_count"
        case lastReceipt = "last_receipt"
    }

    init(
        previewId: String,
        nodeId: String = "local",
        workspaceId: String = "default",
        provider: String,
        accountId: String,
        batchId: String = "batch-1",
        ruleVersion: UInt64 = 1,
        createdAtMs: UInt64 = 0,
        expiresAtMs: UInt64,
        complete: Bool,
        isExpired: Bool = false,
        canApplyPauseMissing: Bool? = nil,
        incompleteReason: String? = nil,
        indeterminateCount: UInt64 = 0,
        warnings: [String] = [],
        items: [PaidSyncPreviewItemState] = [],
        addedCount: UInt64 = 0,
        existingCount: UInt64 = 0,
        conflictCount: UInt64 = 0,
        mayPauseCount: UInt64 = 0,
        lastReceipt: PaidSyncApplyReceiptState? = nil
    ) {
        self.previewId = previewId
        self.nodeId = nodeId
        self.workspaceId = workspaceId
        self.provider = provider
        self.accountId = accountId
        self.batchId = batchId
        self.ruleVersion = ruleVersion
        self.createdAtMs = createdAtMs
        self.expiresAtMs = expiresAtMs
        self.complete = complete
        self.isExpired = isExpired
        self.indeterminateCount = indeterminateCount
        self.warnings = warnings
        self.canApplyPauseMissing = canApplyPauseMissing ?? (complete && indeterminateCount == 0 && !isExpired)
        self.incompleteReason = incompleteReason
        self.items = items
        self.addedCount = addedCount
        self.existingCount = existingCount
        self.conflictCount = conflictCount
        self.mayPauseCount = mayPauseCount
        self.lastReceipt = lastReceipt
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        previewId = try c.decode(String.self, forKey: .previewId)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        provider = try c.decode(String.self, forKey: .provider)
        accountId = try c.decode(String.self, forKey: .accountId)
        batchId = try c.decode(String.self, forKey: .batchId)
        ruleVersion = try c.decodeIfPresent(UInt64.self, forKey: .ruleVersion) ?? 1
        createdAtMs = try c.decodeIfPresent(UInt64.self, forKey: .createdAtMs) ?? 0
        expiresAtMs = try c.decode(UInt64.self, forKey: .expiresAtMs)
        complete = try c.decode(Bool.self, forKey: .complete)
        isExpired = try c.decodeIfPresent(Bool.self, forKey: .isExpired) ?? false
        indeterminateCount = try c.decodeIfPresent(UInt64.self, forKey: .indeterminateCount) ?? 0
        warnings = try c.decodeIfPresent([String].self, forKey: .warnings) ?? []
        canApplyPauseMissing = try c.decodeIfPresent(Bool.self, forKey: .canApplyPauseMissing)
            ?? (complete && indeterminateCount == 0 && !isExpired)
        incompleteReason = try c.decodeIfPresent(String.self, forKey: .incompleteReason)
        items = try c.decodeIfPresent([PaidSyncPreviewItemState].self, forKey: .items) ?? []
        addedCount = try c.decodeIfPresent(UInt64.self, forKey: .addedCount) ?? 0
        existingCount = try c.decodeIfPresent(UInt64.self, forKey: .existingCount) ?? 0
        conflictCount = try c.decodeIfPresent(UInt64.self, forKey: .conflictCount) ?? 0
        mayPauseCount = try c.decodeIfPresent(UInt64.self, forKey: .mayPauseCount) ?? 0
        lastReceipt = try c.decodeIfPresent(PaidSyncApplyReceiptState.self, forKey: .lastReceipt)
    }
}

struct SubscriptionOpsSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    let groups: [ProviderGroupState]
    let paidSyncPreview: PaidSyncPreviewState?
    let lastPaidSyncReceipt: PaidSyncApplyReceiptState?
    let inFlightPaidSyncApplies: [String]
    let loadingGroups: Bool
    let lastError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case groups
        case paidSyncPreview = "paid_sync_preview"
        case lastPaidSyncReceipt = "last_paid_sync_receipt"
        case inFlightPaidSyncApplies = "in_flight_paid_sync_applies"
        case loadingGroups = "loading_groups"
        case lastError = "last_error"
        case closed
    }

    init(
        nodeId: String = "local",
        workspaceId: String = "default",
        groups: [ProviderGroupState] = [],
        paidSyncPreview: PaidSyncPreviewState? = nil,
        lastPaidSyncReceipt: PaidSyncApplyReceiptState? = nil,
        inFlightPaidSyncApplies: [String] = [],
        loadingGroups: Bool = false,
        lastError: UiError? = nil,
        closed: Bool = false
    ) {
        self.nodeId = nodeId
        self.workspaceId = workspaceId
        self.groups = groups
        self.paidSyncPreview = paidSyncPreview
        self.lastPaidSyncReceipt = lastPaidSyncReceipt
        self.inFlightPaidSyncApplies = inFlightPaidSyncApplies
        self.loadingGroups = loadingGroups
        self.lastError = lastError
        self.closed = closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        groups = try c.decodeIfPresent([ProviderGroupState].self, forKey: .groups) ?? []
        paidSyncPreview = try c.decodeIfPresent(PaidSyncPreviewState.self, forKey: .paidSyncPreview)
        lastPaidSyncReceipt = try c.decodeIfPresent(PaidSyncApplyReceiptState.self, forKey: .lastPaidSyncReceipt)
        inFlightPaidSyncApplies = try c.decodeIfPresent([String].self, forKey: .inFlightPaidSyncApplies) ?? []
        loadingGroups = try c.decodeIfPresent(Bool.self, forKey: .loadingGroups) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

enum SubscriptionOpsIntent: Sendable, Encodable, Equatable {
    case setNodeId(nodeId: String)
    case loadProviderGroups
    case loadGroupPage(providerId: String, reset: Bool)
    case createSubscription(commandId: String, providerId: String, draft: SubscriptionDraft)
    case updateSubscription(commandId: String, providerId: String, subscriptionId: String, expectedRevision: UInt64, config: SubscriptionConfig)
    case toggleEnabled(commandId: String, subscriptionId: String, enabled: Bool, clearCredentialPause: Bool)
    case runNow(requestId: String, subscriptionId: String, expectedRevision: UInt64, deferExecution: Bool)
    case withdrawPendingRunNow(subscriptionId: String, requestId: String, expectedRevision: UInt64)
    case connectionInterrupted(reason: String)
    case reconcileRunNow
    case syncLiveProgress(subscriptionId: String, progress: SubscriptionLiveProgress?, settled: Bool = false)
    case requestPaidSyncPreview(providerId: String, accountId: String, route: RouteChoiceValue)
    case confirmApplyPaidSync(commandId: String, previewId: String, accountId: String, pauseMissing: Bool)
    case cancelPaidSyncPreview
    case loadSubscriptionRuns(subscriptionId: String)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, reset, draft, config, enabled, reason, progress, settled, route
        case nodeId = "node_id"
        case providerId = "provider_id"
        case commandId = "command_id"
        case subscriptionId = "subscription_id"
        case expectedRevision = "expected_revision"
        case clearCredentialPause = "clear_credential_pause"
        case requestId = "request_id"
        case deferExecution = "defer"
        case accountId = "account_id"
        case previewId = "preview_id"
        case pauseMissing = "pause_missing"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setNodeId(nodeId):
            try c.encode("set_node_id", forKey: .kind)
            try c.encode(nodeId, forKey: .nodeId)
        case .loadProviderGroups:
            try c.encode("load_provider_groups", forKey: .kind)
        case let .loadGroupPage(providerId, reset):
            try c.encode("load_group_page", forKey: .kind)
            try c.encode(providerId, forKey: .providerId)
            try c.encode(reset, forKey: .reset)
        case let .createSubscription(commandId, providerId, draft):
            try c.encode("create_subscription", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(providerId, forKey: .providerId)
            try c.encode(draft, forKey: .draft)
        case let .updateSubscription(commandId, providerId, subscriptionId, expectedRevision, config):
            try c.encode("update_subscription", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(providerId, forKey: .providerId)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try U64StringCodec.encode(expectedRevision, to: &c, forKey: .expectedRevision)
            try c.encode(config, forKey: .config)
        case let .toggleEnabled(commandId, subscriptionId, enabled, clearCredentialPause):
            try c.encode("toggle_enabled", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(enabled, forKey: .enabled)
            try c.encode(clearCredentialPause, forKey: .clearCredentialPause)
        case let .runNow(requestId, subscriptionId, expectedRevision, deferExecution):
            try c.encode("run_now", forKey: .kind)
            try c.encode(requestId, forKey: .requestId)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try U64StringCodec.encode(expectedRevision, to: &c, forKey: .expectedRevision)
            try c.encode(deferExecution, forKey: .deferExecution)
        case let .withdrawPendingRunNow(subscriptionId, requestId, expectedRevision):
            try c.encode("withdraw_pending_run_now", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(requestId, forKey: .requestId)
            try U64StringCodec.encode(expectedRevision, to: &c, forKey: .expectedRevision)
        case let .connectionInterrupted(reason):
            try c.encode("connection_interrupted", forKey: .kind)
            try c.encode(reason, forKey: .reason)
        case .reconcileRunNow:
            try c.encode("reconcile_run_now", forKey: .kind)
        case let .syncLiveProgress(subscriptionId, progress, settled):
            try c.encode("sync_live_progress", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
            try c.encode(progress, forKey: .progress)
            try c.encode(settled, forKey: .settled)
        case let .requestPaidSyncPreview(providerId, accountId, route):
            try c.encode("request_paid_sync_preview", forKey: .kind)
            try c.encode(providerId, forKey: .providerId)
            try c.encode(accountId, forKey: .accountId)
            try c.encode(route, forKey: .route)
        case let .confirmApplyPaidSync(commandId, previewId, accountId, pauseMissing):
            try c.encode("confirm_apply_paid_sync", forKey: .kind)
            try c.encode(commandId, forKey: .commandId)
            try c.encode(previewId, forKey: .previewId)
            try c.encode(accountId, forKey: .accountId)
            try c.encode(pauseMissing, forKey: .pauseMissing)
        case .cancelPaidSyncPreview:
            try c.encode("cancel_paid_sync_preview", forKey: .kind)
        case let .loadSubscriptionRuns(subscriptionId):
            try c.encode("load_subscription_runs", forKey: .kind)
            try c.encode(subscriptionId, forKey: .subscriptionId)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: Activity / Jobs / JobTargets / ViewThisBatch (`trove_ui::management_ops::activity`)

enum ObservationLifecycleStatus: String, Sendable, Codable, Equatable, Hashable {
    case live
    case completed
    case inactiveUnobserved = "inactive_unobserved"
}

struct JobObservationKey: Sendable, Codable, Equatable, Hashable {
    let nodeId: String
    let workspaceId: String
    let namespace: String
    let runCommandId: String

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case namespace
        case runCommandId = "run_command_id"
    }
}

enum WaitingReason: String, Sendable, Codable, Equatable, Hashable {
    case none
    case queued
    case paused
    case backoff
    case stalled
    case reused
    case disconnected
    case estimating

    var displayLabel: String? {
        switch self {
        case .none: return nil
        case .queued: return "Queued"
        case .paused: return "Paused"
        case .backoff: return "Backoff"
        case .stalled: return "Stalled"
        case .reused: return "Reused"
        case .disconnected: return "Disconnected"
        case .estimating: return "Estimating…"
        }
    }
}

enum TotalKind: String, Sendable, Codable, Equatable, Hashable {
    case unknown
    case exact
    case estimated
}

enum ObservedJobState: String, Sendable, Codable, Equatable, Hashable {
    case unobserved
    case pending
    case running
    case draining
    case paused
    case succeeded
    case cancelled
    case failed

    var isTerminal: Bool {
        switch self {
        case .succeeded, .cancelled, .failed: return true
        default: return false
        }
    }

    var isActive: Bool {
        switch self {
        case .pending, .running, .draining: return true
        default: return false
        }
    }

    var displayLabel: String {
        rawValue.capitalized
    }
}

struct StageMeterView: Sendable, Codable, Equatable {
    let phase: String
    let unit: String
    let stageInstance: UInt64
    let completed: UInt64
    let total: UInt64?
    let totalKind: TotalKind
    let percent: Double?
    let ratePerSec: Double?
    let etaSeconds: UInt64?
    let etaBasis: String
    let waitingReason: WaitingReason
    let bytesRetried: UInt64

    enum CodingKeys: String, CodingKey {
        case phase, unit
        case stageInstance = "stage_instance"
        case completed, total
        case totalKind = "total_kind"
        case percent
        case ratePerSec = "rate_per_sec"
        case etaSeconds = "eta_seconds"
        case etaBasis = "eta_basis"
        case waitingReason = "waiting_reason"
        case bytesRetried = "bytes_retried"
    }

    init(
        phase: String,
        unit: String = "bytes",
        stageInstance: UInt64 = 1,
        completed: UInt64 = 0,
        total: UInt64? = nil,
        totalKind: TotalKind = .unknown,
        percent: Double? = nil,
        ratePerSec: Double? = nil,
        etaSeconds: UInt64? = nil,
        etaBasis: String = "",
        waitingReason: WaitingReason = .none,
        bytesRetried: UInt64 = 0
    ) {
        self.phase = phase
        self.unit = unit
        self.stageInstance = stageInstance
        self.completed = completed
        self.total = total
        self.totalKind = totalKind
        self.percent = percent
        self.ratePerSec = ratePerSec
        self.etaSeconds = etaSeconds
        self.etaBasis = etaBasis
        self.waitingReason = waitingReason
        self.bytesRetried = bytesRetried
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        phase = try c.decode(String.self, forKey: .phase)
        unit = try c.decode(String.self, forKey: .unit)
        stageInstance = try c.decodeIfPresent(UInt64.self, forKey: .stageInstance) ?? 0
        completed = try c.decodeIfPresent(UInt64.self, forKey: .completed) ?? 0
        total = try c.decodeIfPresent(UInt64.self, forKey: .total)
        totalKind = try c.decodeIfPresent(TotalKind.self, forKey: .totalKind) ?? .unknown
        percent = try c.decodeIfPresent(Double.self, forKey: .percent)
        ratePerSec = try c.decodeIfPresent(Double.self, forKey: .ratePerSec)
        etaSeconds = try c.decodeIfPresent(UInt64.self, forKey: .etaSeconds)
        etaBasis = try c.decodeIfPresent(String.self, forKey: .etaBasis) ?? ""
        waitingReason = try c.decodeIfPresent(WaitingReason.self, forKey: .waitingReason) ?? .none
        bytesRetried = try c.decodeIfPresent(UInt64.self, forKey: .bytesRetried) ?? 0
    }
}

struct ObservationWatermark: Sendable, Codable, Equatable, Hashable {
    let attempt: UInt32
    let generation: UInt64
    let sequence: UInt64
    let stageInstance: UInt64
    let observationId: String

    enum CodingKeys: String, CodingKey {
        case attempt, generation, sequence
        case stageInstance = "stage_instance"
        case observationId = "observation_id"
    }

    init(
        attempt: UInt32 = 0,
        generation: UInt64 = 0,
        sequence: UInt64 = 0,
        stageInstance: UInt64 = 0,
        observationId: String = ""
    ) {
        self.attempt = attempt
        self.generation = generation
        self.sequence = sequence
        self.stageInstance = stageInstance
        self.observationId = observationId
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        attempt = try c.decodeIfPresent(UInt32.self, forKey: .attempt) ?? 0
        generation = try c.decodeIfPresent(UInt64.self, forKey: .generation) ?? 0
        sequence = try c.decodeIfPresent(UInt64.self, forKey: .sequence) ?? 0
        stageInstance = try c.decodeIfPresent(UInt64.self, forKey: .stageInstance) ?? 0
        observationId = try c.decodeIfPresent(String.self, forKey: .observationId) ?? ""
    }
}

struct JobTargetRowState: Sendable, Codable, Equatable {
    let targetKey: String
    let name: String
    let mediaKind: String
    let directory: Bool
    let watermark: ObservationWatermark
    let phase: String
    let unit: String
    let completed: UInt64
    let total: UInt64?
    let totalKind: TotalKind
    let percent: Double?
    let ratePerSec: Double?
    let etaSeconds: UInt64?
    let etaBasis: String
    let waitingReason: WaitingReason
    let bytesRetried: UInt64
    let sealed: Bool
    let projected: Bool
    let excluded: Bool
    let observationStale: Bool
    let awaitingDurableReconcile: Bool
    let failureLabel: String?
    let stageMeters: [StageMeterView]

    enum CodingKeys: String, CodingKey {
        case targetKey = "target_key"
        case name
        case mediaKind = "media_kind"
        case directory, watermark, phase, unit, completed, total
        case totalKind = "total_kind"
        case percent
        case ratePerSec = "rate_per_sec"
        case etaSeconds = "eta_seconds"
        case etaBasis = "eta_basis"
        case waitingReason = "waiting_reason"
        case bytesRetried = "bytes_retried"
        case sealed, projected, excluded
        case observationStale = "observation_stale"
        case awaitingDurableReconcile = "awaiting_durable_reconcile"
        case failureLabel = "failure_label"
        case stageMeters = "stage_meters"
    }

    init(
        targetKey: String,
        name: String,
        mediaKind: String = "video",
        directory: Bool = false,
        watermark: ObservationWatermark = .init(),
        phase: String = "download",
        unit: String = "bytes",
        completed: UInt64 = 0,
        total: UInt64? = nil,
        totalKind: TotalKind = .exact,
        percent: Double? = nil,
        ratePerSec: Double? = nil,
        etaSeconds: UInt64? = nil,
        etaBasis: String = "",
        waitingReason: WaitingReason = .none,
        bytesRetried: UInt64 = 0,
        sealed: Bool = false,
        projected: Bool = false,
        excluded: Bool = false,
        observationStale: Bool = false,
        awaitingDurableReconcile: Bool = false,
        failureLabel: String? = nil,
        stageMeters: [StageMeterView] = []
    ) {
        self.targetKey = targetKey
        self.name = name
        self.mediaKind = mediaKind
        self.directory = directory
        self.watermark = watermark
        self.phase = phase
        self.unit = unit
        self.completed = completed
        self.total = total
        self.totalKind = totalKind
        self.percent = percent
        self.ratePerSec = ratePerSec
        self.etaSeconds = etaSeconds
        self.etaBasis = etaBasis
        self.waitingReason = waitingReason
        self.bytesRetried = bytesRetried
        self.sealed = sealed
        self.projected = projected
        self.excluded = excluded
        self.observationStale = observationStale
        self.awaitingDurableReconcile = awaitingDurableReconcile
        self.failureLabel = failureLabel
        self.stageMeters = stageMeters
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        targetKey = try c.decode(String.self, forKey: .targetKey)
        name = try c.decode(String.self, forKey: .name)
        mediaKind = try c.decodeIfPresent(String.self, forKey: .mediaKind) ?? ""
        directory = try c.decodeIfPresent(Bool.self, forKey: .directory) ?? false
        watermark = try c.decodeIfPresent(ObservationWatermark.self, forKey: .watermark) ?? .init()
        phase = try c.decodeIfPresent(String.self, forKey: .phase) ?? ""
        unit = try c.decodeIfPresent(String.self, forKey: .unit) ?? ""
        completed = try c.decodeIfPresent(UInt64.self, forKey: .completed) ?? 0
        total = try c.decodeIfPresent(UInt64.self, forKey: .total)
        totalKind = try c.decodeIfPresent(TotalKind.self, forKey: .totalKind) ?? .unknown
        percent = try c.decodeIfPresent(Double.self, forKey: .percent)
        ratePerSec = try c.decodeIfPresent(Double.self, forKey: .ratePerSec)
        etaSeconds = try c.decodeIfPresent(UInt64.self, forKey: .etaSeconds)
        etaBasis = try c.decodeIfPresent(String.self, forKey: .etaBasis) ?? ""
        waitingReason = try c.decodeIfPresent(WaitingReason.self, forKey: .waitingReason) ?? .none
        bytesRetried = try c.decodeIfPresent(UInt64.self, forKey: .bytesRetried) ?? 0
        sealed = try c.decodeIfPresent(Bool.self, forKey: .sealed) ?? false
        projected = try c.decodeIfPresent(Bool.self, forKey: .projected) ?? false
        excluded = try c.decodeIfPresent(Bool.self, forKey: .excluded) ?? false
        observationStale = try c.decodeIfPresent(Bool.self, forKey: .observationStale) ?? false
        awaitingDurableReconcile = try c.decodeIfPresent(Bool.self, forKey: .awaitingDurableReconcile) ?? false
        failureLabel = try c.decodeIfPresent(String.self, forKey: .failureLabel)
        stageMeters = try c.decodeIfPresent([StageMeterView].self, forKey: .stageMeters) ?? []
    }
}

struct JobProgressView: Sendable, Codable, Equatable {
    let watermark: ObservationWatermark
    let observationStatus: ObservationLifecycleStatus
    let state: ObservedJobState
    let phase: String
    let completed: UInt64
    let total: UInt64?
    let totalKind: TotalKind
    let exactPercent: Double?
    let displayPercent: UInt32?
    let bytesRetried: UInt64
    let ratePerSec: Double?
    let etaSeconds: UInt64?
    let etaBasis: String
    let waitingReason: WaitingReason
    let observationStale: Bool
    let targetsKnown: UInt64
    let targetsDone: UInt64
    let targetsFinal: Bool
    let lastSampleAtMs: UInt64
    let stageMeters: [StageMeterView]

    enum CodingKeys: String, CodingKey {
        case watermark
        case observationStatus = "observation_status"
        case state, phase, completed, total
        case totalKind = "total_kind"
        case exactPercent = "exact_percent"
        case displayPercent = "display_percent"
        case bytesRetried = "bytes_retried"
        case ratePerSec = "rate_per_sec"
        case etaSeconds = "eta_seconds"
        case etaBasis = "eta_basis"
        case waitingReason = "waiting_reason"
        case observationStale = "observation_stale"
        case targetsKnown = "targets_known"
        case targetsDone = "targets_done"
        case targetsFinal = "targets_final"
        case lastSampleAtMs = "last_sample_at_ms"
        case stageMeters = "stage_meters"
    }

    init(
        watermark: ObservationWatermark = .init(),
        observationStatus: ObservationLifecycleStatus = .live,
        state: ObservedJobState = .unobserved,
        phase: String = "",
        completed: UInt64 = 0,
        total: UInt64? = nil,
        totalKind: TotalKind = .unknown,
        exactPercent: Double? = nil,
        displayPercent: UInt32? = nil,
        bytesRetried: UInt64 = 0,
        ratePerSec: Double? = nil,
        etaSeconds: UInt64? = nil,
        etaBasis: String = "",
        waitingReason: WaitingReason = .none,
        observationStale: Bool = false,
        targetsKnown: UInt64 = 0,
        targetsDone: UInt64 = 0,
        targetsFinal: Bool = false,
        lastSampleAtMs: UInt64 = 0,
        stageMeters: [StageMeterView] = []
    ) {
        self.watermark = watermark
        self.observationStatus = observationStatus
        self.state = state
        self.phase = phase
        self.completed = completed
        self.total = total
        self.totalKind = totalKind
        self.exactPercent = exactPercent
        self.displayPercent = displayPercent
        self.bytesRetried = bytesRetried
        self.ratePerSec = ratePerSec
        self.etaSeconds = etaSeconds
        self.etaBasis = etaBasis
        self.waitingReason = waitingReason
        self.observationStale = observationStale
        self.targetsKnown = targetsKnown
        self.targetsDone = targetsDone
        self.targetsFinal = targetsFinal
        self.lastSampleAtMs = lastSampleAtMs
        self.stageMeters = stageMeters
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        watermark = try c.decodeIfPresent(ObservationWatermark.self, forKey: .watermark) ?? .init()
        observationStatus = try c.decodeIfPresent(ObservationLifecycleStatus.self, forKey: .observationStatus) ?? .live
        state = try c.decodeIfPresent(ObservedJobState.self, forKey: .state) ?? .unobserved
        phase = try c.decodeIfPresent(String.self, forKey: .phase) ?? ""
        completed = try c.decodeIfPresent(UInt64.self, forKey: .completed) ?? 0
        total = try c.decodeIfPresent(UInt64.self, forKey: .total)
        totalKind = try c.decodeIfPresent(TotalKind.self, forKey: .totalKind) ?? .unknown
        exactPercent = try c.decodeIfPresent(Double.self, forKey: .exactPercent)
        displayPercent = try c.decodeIfPresent(UInt32.self, forKey: .displayPercent)
        bytesRetried = try c.decodeIfPresent(UInt64.self, forKey: .bytesRetried) ?? 0
        ratePerSec = try c.decodeIfPresent(Double.self, forKey: .ratePerSec)
        etaSeconds = try c.decodeIfPresent(UInt64.self, forKey: .etaSeconds)
        etaBasis = try c.decodeIfPresent(String.self, forKey: .etaBasis) ?? ""
        waitingReason = try c.decodeIfPresent(WaitingReason.self, forKey: .waitingReason) ?? .none
        observationStale = try c.decodeIfPresent(Bool.self, forKey: .observationStale) ?? false
        targetsKnown = try c.decodeIfPresent(UInt64.self, forKey: .targetsKnown) ?? 0
        targetsDone = try c.decodeIfPresent(UInt64.self, forKey: .targetsDone) ?? 0
        targetsFinal = try c.decodeIfPresent(Bool.self, forKey: .targetsFinal) ?? false
        lastSampleAtMs = try c.decodeIfPresent(UInt64.self, forKey: .lastSampleAtMs) ?? 0
        stageMeters = try c.decodeIfPresent([StageMeterView].self, forKey: .stageMeters) ?? []
    }
}

struct JobRowState: Sendable, Codable, Equatable {
    let runCommandId: String
    let namespace: String
    let workspaceId: String
    let nodeId: String
    let name: String
    let providerId: String
    let durableRevision: UInt64?
    let progress: JobProgressView
    let expanded: Bool
    let targets: [String: JobTargetRowState]
    let nextTargetCursor: String?
    let hasMoreTargets: Bool
    let supportsPause: Bool
    let supportsResume: Bool
    let supportsCancel: Bool
    let supportsRetry: Bool
    let errorId: String?

    enum CodingKeys: String, CodingKey {
        case runCommandId = "run_command_id"
        case namespace
        case workspaceId = "workspace_id"
        case nodeId = "node_id"
        case name
        case providerId = "provider_id"
        case durableRevision = "durable_revision"
        case progress, expanded, targets
        case nextTargetCursor = "next_target_cursor"
        case hasMoreTargets = "has_more_targets"
        case supportsPause = "supports_pause"
        case supportsResume = "supports_resume"
        case supportsCancel = "supports_cancel"
        case supportsRetry = "supports_retry"
        case errorId = "error_id"
    }

    init(
        runCommandId: String,
        namespace: String = "default",
        workspaceId: String = "default",
        nodeId: String = "local",
        name: String,
        providerId: String = "provider.test",
        durableRevision: UInt64? = nil,
        progress: JobProgressView = .init(),
        expanded: Bool = false,
        targets: [String: JobTargetRowState] = [:],
        nextTargetCursor: String? = nil,
        hasMoreTargets: Bool = false,
        supportsPause: Bool = false,
        supportsResume: Bool = false,
        supportsCancel: Bool = true,
        supportsRetry: Bool = false,
        errorId: String? = nil
    ) {
        self.runCommandId = runCommandId
        self.namespace = namespace
        self.workspaceId = workspaceId
        self.nodeId = nodeId
        self.name = name
        self.providerId = providerId
        self.durableRevision = durableRevision
        self.progress = progress
        self.expanded = expanded
        self.targets = targets
        self.nextTargetCursor = nextTargetCursor
        self.hasMoreTargets = hasMoreTargets
        self.supportsPause = supportsPause
        self.supportsResume = supportsResume
        self.supportsCancel = supportsCancel
        self.supportsRetry = supportsRetry
        self.errorId = errorId
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        runCommandId = try c.decode(String.self, forKey: .runCommandId)
        namespace = try c.decode(String.self, forKey: .namespace)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        name = try c.decode(String.self, forKey: .name)
        providerId = try c.decode(String.self, forKey: .providerId)
        durableRevision = try U64StringCodec.decodeIfPresent(from: c, forKey: .durableRevision)
        progress = try c.decodeIfPresent(JobProgressView.self, forKey: .progress) ?? .init()
        expanded = try c.decodeIfPresent(Bool.self, forKey: .expanded) ?? false
        targets = try c.decodeIfPresent([String: JobTargetRowState].self, forKey: .targets) ?? [:]
        nextTargetCursor = try c.decodeIfPresent(String.self, forKey: .nextTargetCursor)
        hasMoreTargets = try c.decodeIfPresent(Bool.self, forKey: .hasMoreTargets) ?? false
        supportsPause = try c.decodeIfPresent(Bool.self, forKey: .supportsPause) ?? false
        supportsResume = try c.decodeIfPresent(Bool.self, forKey: .supportsResume) ?? false
        supportsCancel = try c.decodeIfPresent(Bool.self, forKey: .supportsCancel) ?? false
        supportsRetry = try c.decodeIfPresent(Bool.self, forKey: .supportsRetry) ?? false
        errorId = try c.decodeIfPresent(String.self, forKey: .errorId)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(runCommandId, forKey: .runCommandId)
        try c.encode(namespace, forKey: .namespace)
        try c.encode(workspaceId, forKey: .workspaceId)
        try c.encode(nodeId, forKey: .nodeId)
        try c.encode(name, forKey: .name)
        try c.encode(providerId, forKey: .providerId)
        try U64StringCodec.encodeIfPresent(durableRevision, to: &c, forKey: .durableRevision)
        try c.encode(progress, forKey: .progress)
        try c.encode(expanded, forKey: .expanded)
        try c.encode(targets, forKey: .targets)
        try c.encodeIfPresent(nextTargetCursor, forKey: .nextTargetCursor)
        try c.encode(hasMoreTargets, forKey: .hasMoreTargets)
        try c.encode(supportsPause, forKey: .supportsPause)
        try c.encode(supportsResume, forKey: .supportsResume)
        try c.encode(supportsCancel, forKey: .supportsCancel)
        try c.encode(supportsRetry, forKey: .supportsRetry)
        try c.encodeIfPresent(errorId, forKey: .errorId)
    }

    var observationKey: JobObservationKey {
        JobObservationKey(nodeId: nodeId, workspaceId: workspaceId, namespace: namespace, runCommandId: runCommandId)
    }

    var orderedTargets: [JobTargetRowState] {
        targets.keys.sorted().compactMap { targets[$0] }
    }
}

enum BatchResultOutcome: String, Sendable, Codable, Equatable, Hashable {
    case added
    case updated
    case unchanged
    case skipped
    case failed
    case directory
    case quarantined
}

struct BatchResultEntry: Sendable, Codable, Equatable, Hashable {
    let targetKey: String
    let outcome: BatchResultOutcome
    let projected: Bool
    let quarantined: Bool
    let directory: Bool
    let fileId: String?
    let workId: String?
    let workIds: [String]

    enum CodingKeys: String, CodingKey {
        case targetKey = "target_key"
        case outcome, projected, quarantined, directory
        case fileId = "file_id"
        case workId = "work_id"
        case workIds = "work_ids"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        targetKey = try c.decode(String.self, forKey: .targetKey)
        outcome = try c.decode(BatchResultOutcome.self, forKey: .outcome)
        projected = try c.decodeIfPresent(Bool.self, forKey: .projected) ?? false
        quarantined = try c.decodeIfPresent(Bool.self, forKey: .quarantined) ?? false
        directory = try c.decodeIfPresent(Bool.self, forKey: .directory) ?? false
        fileId = try c.decodeIfPresent(String.self, forKey: .fileId)
        workId = try c.decodeIfPresent(String.self, forKey: .workId)
        workIds = try c.decodeIfPresent([String].self, forKey: .workIds) ?? []
    }
}

struct BatchResultsSummary: Sendable, Codable, Equatable, Hashable {
    let processedCount: UInt64
    let addedProjectedFiles: UInt64
    let updatedProjectedFiles: UInt64
    let importedFileCount: UInt64
    let importedWorkCount: UInt64
    let unchangedCount: UInt64
    let confirmedSkipCount: UInt64
    let skippedCount: UInt64
    let failedCount: UInt64
    let quarantinedCount: UInt64
    let directoryCount: UInt64
    let missingMappingCount: UInt64
    let totalTargets: UInt64
    let resultsExpired: Bool
    let importedFileIds: [String]
    let importedWorkIds: [String]

    enum CodingKeys: String, CodingKey {
        case processedCount = "processed_count"
        case addedProjectedFiles = "added_projected_files"
        case updatedProjectedFiles = "updated_projected_files"
        case importedFileCount = "imported_file_count"
        case importedWorkCount = "imported_work_count"
        case unchangedCount = "unchanged_count"
        case confirmedSkipCount = "confirmed_skip_count"
        case skippedCount = "skipped_count"
        case failedCount = "failed_count"
        case quarantinedCount = "quarantined_count"
        case directoryCount = "directory_count"
        case missingMappingCount = "missing_mapping_count"
        case totalTargets = "total_targets"
        case resultsExpired = "results_expired"
        case importedFileIds = "imported_file_ids"
        case importedWorkIds = "imported_work_ids"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        processedCount = try c.decodeIfPresent(UInt64.self, forKey: .processedCount) ?? 0
        addedProjectedFiles = try c.decodeIfPresent(UInt64.self, forKey: .addedProjectedFiles) ?? 0
        updatedProjectedFiles = try c.decodeIfPresent(UInt64.self, forKey: .updatedProjectedFiles) ?? 0
        importedFileCount = try c.decodeIfPresent(UInt64.self, forKey: .importedFileCount) ?? 0
        importedWorkCount = try c.decodeIfPresent(UInt64.self, forKey: .importedWorkCount) ?? 0
        unchangedCount = try c.decodeIfPresent(UInt64.self, forKey: .unchangedCount) ?? 0
        confirmedSkipCount = try c.decodeIfPresent(UInt64.self, forKey: .confirmedSkipCount) ?? 0
        skippedCount = try c.decodeIfPresent(UInt64.self, forKey: .skippedCount) ?? 0
        failedCount = try c.decodeIfPresent(UInt64.self, forKey: .failedCount) ?? 0
        quarantinedCount = try c.decodeIfPresent(UInt64.self, forKey: .quarantinedCount) ?? 0
        directoryCount = try c.decodeIfPresent(UInt64.self, forKey: .directoryCount) ?? 0
        missingMappingCount = try c.decodeIfPresent(UInt64.self, forKey: .missingMappingCount) ?? 0
        totalTargets = try c.decodeIfPresent(UInt64.self, forKey: .totalTargets) ?? 0
        resultsExpired = try c.decodeIfPresent(Bool.self, forKey: .resultsExpired) ?? false
        importedFileIds = try c.decodeIfPresent([String].self, forKey: .importedFileIds) ?? []
        importedWorkIds = try c.decodeIfPresent([String].self, forKey: .importedWorkIds) ?? []
    }
}

enum ResultsCoverage: String, Sendable, Codable, Equatable, Hashable {
    case live
    case complete
    case partial
    case expired
    case evicted
    case unavailable
}

enum BatchViewStatus: String, Sendable, Codable, Equatable, Hashable {
    case loading
    case ready
    case empty
    case resultsExpired = "results_expired"
    case missingMapping = "missing_mapping"
    case unowned
    case syncLag = "sync_lag"
}

struct ViewThisBatchState: Sendable, Codable, Equatable, Hashable {
    let runCommandId: String
    let coverage: ResultsCoverage
    let status: BatchViewStatus
    let processedCount: UInt64
    let addedProjectedFiles: UInt64
    let updatedProjectedFiles: UInt64
    let unchangedCount: UInt64
    let confirmedSkipCount: UInt64
    let skippedCount: UInt64
    let failedCount: UInt64
    let quarantinedCount: UInt64
    let directoryCount: UInt64
    let totalTargets: UInt64
    let importedFileTotal: UInt64
    let importedWorkTotal: UInt64
    /// Authoritative Rust-computed distinct imported counts (Wave 3B P0 #5).
    let distinctFileCount: UInt64
    let distinctWorkCount: UInt64
    let hasAuthoritativeSummary: Bool
    let importedFileIds: [String]
    let importedWorkIds: [String]
    let missingMappingTargets: [String]
    let unownedFileIds: [String]
    let syncLagFileIds: [String]
    let nextCursor: String?
    let hasMore: Bool

    enum CodingKeys: String, CodingKey {
        case runCommandId = "run_command_id"
        case coverage, status
        case processedCount = "processed_count"
        case addedProjectedFiles = "added_projected_files"
        case updatedProjectedFiles = "updated_projected_files"
        case unchangedCount = "unchanged_count"
        case confirmedSkipCount = "confirmed_skip_count"
        case skippedCount = "skipped_count"
        case failedCount = "failed_count"
        case quarantinedCount = "quarantined_count"
        case directoryCount = "directory_count"
        case totalTargets = "total_targets"
        case importedFileTotal = "imported_file_total"
        case importedWorkTotal = "imported_work_total"
        case distinctFileCount = "distinct_file_count"
        case distinctWorkCount = "distinct_work_count"
        case hasAuthoritativeSummary = "has_authoritative_summary"
        case importedFileIds = "imported_file_ids"
        case importedWorkIds = "imported_work_ids"
        case missingMappingTargets = "missing_mapping_targets"
        case unownedFileIds = "unowned_file_ids"
        case syncLagFileIds = "sync_lag_file_ids"
        case nextCursor = "next_cursor"
        case hasMore = "has_more"
    }

    init(
        runCommandId: String,
        coverage: ResultsCoverage = .complete,
        status: BatchViewStatus = .ready,
        processedCount: UInt64 = 0,
        addedProjectedFiles: UInt64 = 0,
        updatedProjectedFiles: UInt64 = 0,
        unchangedCount: UInt64 = 0,
        confirmedSkipCount: UInt64 = 0,
        skippedCount: UInt64 = 0,
        failedCount: UInt64 = 0,
        quarantinedCount: UInt64 = 0,
        directoryCount: UInt64 = 0,
        totalTargets: UInt64 = 0,
        importedFileTotal: UInt64 = 0,
        importedWorkTotal: UInt64 = 0,
        distinctFileCount: UInt64? = nil,
        distinctWorkCount: UInt64? = nil,
        hasAuthoritativeSummary: Bool = true,
        importedFileIds: [String] = [],
        importedWorkIds: [String] = [],
        missingMappingTargets: [String] = [],
        unownedFileIds: [String] = [],
        syncLagFileIds: [String] = [],
        nextCursor: String? = nil,
        hasMore: Bool = false
    ) {
        self.runCommandId = runCommandId
        self.coverage = coverage
        self.status = status
        self.processedCount = processedCount
        self.addedProjectedFiles = addedProjectedFiles
        self.updatedProjectedFiles = updatedProjectedFiles
        self.unchangedCount = unchangedCount
        self.confirmedSkipCount = confirmedSkipCount
        self.skippedCount = skippedCount
        self.failedCount = failedCount
        self.quarantinedCount = quarantinedCount
        self.directoryCount = directoryCount
        self.totalTargets = totalTargets
        self.importedFileTotal = importedFileTotal
        self.importedWorkTotal = importedWorkTotal
        self.distinctFileCount = distinctFileCount ?? (hasAuthoritativeSummary ? max(importedFileTotal, UInt64(importedFileIds.count)) : UInt64(importedFileIds.count))
        self.distinctWorkCount = distinctWorkCount ?? (hasAuthoritativeSummary ? max(importedWorkTotal, UInt64(importedWorkIds.count)) : UInt64(importedWorkIds.count))
        self.hasAuthoritativeSummary = hasAuthoritativeSummary
        self.importedFileIds = importedFileIds
        self.importedWorkIds = importedWorkIds
        self.missingMappingTargets = missingMappingTargets
        self.unownedFileIds = unownedFileIds
        self.syncLagFileIds = syncLagFileIds
        self.nextCursor = nextCursor
        self.hasMore = hasMore
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        runCommandId = try c.decode(String.self, forKey: .runCommandId)
        coverage = try c.decodeIfPresent(ResultsCoverage.self, forKey: .coverage) ?? .live
        status = try c.decodeIfPresent(BatchViewStatus.self, forKey: .status) ?? .loading
        processedCount = try c.decodeIfPresent(UInt64.self, forKey: .processedCount) ?? 0
        addedProjectedFiles = try c.decodeIfPresent(UInt64.self, forKey: .addedProjectedFiles) ?? 0
        updatedProjectedFiles = try c.decodeIfPresent(UInt64.self, forKey: .updatedProjectedFiles) ?? 0
        unchangedCount = try c.decodeIfPresent(UInt64.self, forKey: .unchangedCount) ?? 0
        confirmedSkipCount = try c.decodeIfPresent(UInt64.self, forKey: .confirmedSkipCount) ?? 0
        skippedCount = try c.decodeIfPresent(UInt64.self, forKey: .skippedCount) ?? 0
        failedCount = try c.decodeIfPresent(UInt64.self, forKey: .failedCount) ?? 0
        quarantinedCount = try c.decodeIfPresent(UInt64.self, forKey: .quarantinedCount) ?? 0
        directoryCount = try c.decodeIfPresent(UInt64.self, forKey: .directoryCount) ?? 0
        totalTargets = try c.decodeIfPresent(UInt64.self, forKey: .totalTargets) ?? 0
        importedFileTotal = try c.decodeIfPresent(UInt64.self, forKey: .importedFileTotal) ?? 0
        importedWorkTotal = try c.decodeIfPresent(UInt64.self, forKey: .importedWorkTotal) ?? 0
        distinctFileCount = try c.decodeIfPresent(UInt64.self, forKey: .distinctFileCount) ?? 0
        distinctWorkCount = try c.decodeIfPresent(UInt64.self, forKey: .distinctWorkCount) ?? 0
        hasAuthoritativeSummary = try c.decodeIfPresent(Bool.self, forKey: .hasAuthoritativeSummary) ?? false
        importedFileIds = try c.decodeIfPresent([String].self, forKey: .importedFileIds) ?? []
        importedWorkIds = try c.decodeIfPresent([String].self, forKey: .importedWorkIds) ?? []
        missingMappingTargets = try c.decodeIfPresent([String].self, forKey: .missingMappingTargets) ?? []
        unownedFileIds = try c.decodeIfPresent([String].self, forKey: .unownedFileIds) ?? []
        syncLagFileIds = try c.decodeIfPresent([String].self, forKey: .syncLagFileIds) ?? []
        nextCursor = try c.decodeIfPresent(String.self, forKey: .nextCursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
    }

    var openContext: BatchViewOpenContext {
        BatchViewOpenContext(
            runCommandId: runCommandId,
            workIds: importedWorkIds,
            batchMemberIds: importedFileIds,
            pendingSyncFileIds: syncLagFileIds,
            hasPendingSync: !syncLagFileIds.isEmpty
        )
    }
}

struct ActivitySnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    fileprivate(set) var jobs: [JobRowState]
    let nextCursor: String?
    let hasMore: Bool
    let badge: JobsBadge
    let activeObservationCounts: [String: Int]
    let focusedRunCommandId: String?
    let viewThisBatch: ViewThisBatchState?
    let loading: Bool
    let lastError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case jobs
        case nextCursor = "next_cursor"
        case hasMore = "has_more"
        case badge
        case activeObservationCounts = "active_observation_counts"
        case focusedRunCommandId = "focused_run_command_id"
        case viewThisBatch = "view_this_batch"
        case loading
        case lastError = "last_error"
        case closed
    }

    init(
        nodeId: String = "local",
        workspaceId: String = "default",
        jobs: [JobRowState] = [],
        nextCursor: String? = nil,
        hasMore: Bool = false,
        badge: JobsBadge = .init(),
        activeObservationCounts: [String: Int] = [:],
        focusedRunCommandId: String? = nil,
        viewThisBatch: ViewThisBatchState? = nil,
        loading: Bool = false,
        lastError: UiError? = nil,
        closed: Bool = false
    ) {
        self.nodeId = nodeId
        self.workspaceId = workspaceId
        self.jobs = jobs
        self.nextCursor = nextCursor
        self.hasMore = hasMore
        self.badge = badge
        self.activeObservationCounts = activeObservationCounts
        self.focusedRunCommandId = focusedRunCommandId
        self.viewThisBatch = viewThisBatch
        self.loading = loading
        self.lastError = lastError
        self.closed = closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        jobs = try c.decodeIfPresent([JobRowState].self, forKey: .jobs) ?? []
        nextCursor = try c.decodeIfPresent(String.self, forKey: .nextCursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
        badge = try c.decodeIfPresent(JobsBadge.self, forKey: .badge) ?? .init()
        activeObservationCounts = try c.decodeIfPresent([String: Int].self, forKey: .activeObservationCounts) ?? [:]
        focusedRunCommandId = try c.decodeIfPresent(String.self, forKey: .focusedRunCommandId)
        viewThisBatch = try c.decodeIfPresent(ViewThisBatchState.self, forKey: .viewThisBatch)
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

enum ActivityIntent: Sendable, Encodable, Equatable {
    case setNodeId(nodeId: String)
    case loadJobs(statusFilter: String?, providerFilter: String?, reset: Bool)
    case acquireObservation(key: JobObservationKey, observerId: String)
    case releaseObservation(key: JobObservationKey, observerId: String)
    case receiveProgressFrame(key: JobObservationKey, progress: JobProgressView, activeTargets: [JobTargetRowState])
    case streamDisconnected(key: JobObservationKey)
    case streamCompleted(key: JobObservationKey, status: ObservationLifecycleStatus)
    case tickStaleness
    case setJobExpanded(runCommandId: String, expanded: Bool)
    case focusOrLoadJob(runCommandId: String)
    case loadMoreTargets(runCommandId: String)
    case pauseJob(runCommandId: String)
    case resumeJob(runCommandId: String)
    case cancelJob(runCommandId: String)
    case openViewThisBatch(runCommandId: String)
    case loadNextBatchResultsPage
    case recheckBatchLocalVisibility
    case closeViewThisBatch
    case close

    enum CodingKeys: String, CodingKey {
        case kind, reset, key, progress, status, expanded
        case nodeId = "node_id"
        case statusFilter = "status_filter"
        case providerFilter = "provider_filter"
        case observerId = "observer_id"
        case activeTargets = "active_targets"
        case runCommandId = "run_command_id"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setNodeId(nodeId):
            try c.encode("set_node_id", forKey: .kind)
            try c.encode(nodeId, forKey: .nodeId)
        case let .loadJobs(statusFilter, providerFilter, reset):
            try c.encode("load_jobs", forKey: .kind)
            try c.encode(statusFilter, forKey: .statusFilter)
            try c.encode(providerFilter, forKey: .providerFilter)
            try c.encode(reset, forKey: .reset)
        case let .acquireObservation(key, observerId):
            try c.encode("acquire_observation", forKey: .kind)
            try c.encode(key, forKey: .key)
            try c.encode(observerId, forKey: .observerId)
        case let .releaseObservation(key, observerId):
            try c.encode("release_observation", forKey: .kind)
            try c.encode(key, forKey: .key)
            try c.encode(observerId, forKey: .observerId)
        case let .receiveProgressFrame(key, progress, activeTargets):
            try c.encode("receive_progress_frame", forKey: .kind)
            try c.encode(key, forKey: .key)
            try c.encode(progress, forKey: .progress)
            try c.encode(activeTargets, forKey: .activeTargets)
        case let .streamDisconnected(key):
            try c.encode("stream_disconnected", forKey: .kind)
            try c.encode(key, forKey: .key)
        case let .streamCompleted(key, status):
            try c.encode("stream_completed", forKey: .kind)
            try c.encode(key, forKey: .key)
            try c.encode(status, forKey: .status)
        case .tickStaleness:
            try c.encode("tick_staleness", forKey: .kind)
        case let .setJobExpanded(runCommandId, expanded):
            try c.encode("set_job_expanded", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
            try c.encode(expanded, forKey: .expanded)
        case let .focusOrLoadJob(runCommandId):
            try c.encode("focus_or_load_job", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .loadMoreTargets(runCommandId):
            try c.encode("load_more_targets", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .pauseJob(runCommandId):
            try c.encode("pause_job", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .resumeJob(runCommandId):
            try c.encode("resume_job", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .cancelJob(runCommandId):
            try c.encode("cancel_job", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case let .openViewThisBatch(runCommandId):
            try c.encode("open_view_this_batch", forKey: .kind)
            try c.encode(runCommandId, forKey: .runCommandId)
        case .loadNextBatchResultsPage:
            try c.encode("load_next_batch_results_page", forKey: .kind)
        case .recheckBatchLocalVisibility:
            try c.encode("recheck_batch_local_visibility", forKey: .kind)
        case .closeViewThisBatch:
            try c.encode("close_view_this_batch", forKey: .kind)
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

struct ManagementSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    let subscriptions: SubscriptionOpsSnapshot
    let routes: RouteOpsSnapshot
    fileprivate(set) var activity: ActivitySnapshot
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case subscriptions, routes, activity, closed
    }

    init(
        nodeId: String = "local",
        workspaceId: String = "default",
        subscriptions: SubscriptionOpsSnapshot = .init(),
        routes: RouteOpsSnapshot = .init(),
        activity: ActivitySnapshot = .init(),
        closed: Bool = false
    ) {
        self.nodeId = nodeId
        self.workspaceId = workspaceId
        self.subscriptions = subscriptions
        self.routes = routes
        self.activity = activity
        self.closed = closed
    }
}

// List zero is the root. Subsequent lists follow the navigator's array order,
// independent of the business column index displayed to the user.
protocol UiRowModel: Decodable {
    associatedtype Row: Decodable
    var rowLists: [[Row]] { get }
    func canApplyRows(from previous: Self) -> Bool
    mutating func installRowLists(_ lists: [[Row]])
}

extension ViewSnapshot: UiRowModel {
    var rowLists: [[ViewRow]] { [rows] + (columnNavigator?.columns.map(\.rows) ?? []) }

    func canApplyRows(from previous: Self) -> Bool {
        guard sessionId == previous.sessionId, viewId == previous.viewId,
              generation == previous.generation else { return false }
        let next = columnNavigator?.columns ?? []
        let old = previous.columnNavigator?.columns ?? []
        return next.count == old.count && zip(next, old).allSatisfy { a, b in
            a.columnIndex == b.columnIndex && a.path == b.path &&
                a.directoryKey == b.directoryKey && a.generation == b.generation
        }
    }

    mutating func installRowLists(_ lists: [[ViewRow]]) {
        rows = lists[0]
        for index in lists.indices.dropFirst() {
            columnNavigator?.columns[index - 1].rows = lists[index]
        }
    }
}

extension ManagementSnapshot: UiRowModel {
    var rowLists: [[JobRowState]] { [activity.jobs] }

    func canApplyRows(from previous: Self) -> Bool {
        nodeId == previous.nodeId && workspaceId == previous.workspaceId &&
            activity.nodeId == previous.activity.nodeId && activity.workspaceId == previous.activity.workspaceId
    }

    mutating func installRowLists(_ lists: [[JobRowState]]) {
        activity.jobs = lists[0]
    }
}

// MARK: - Rust Presentation Wire DTOs (`trove_ui::presentation`)

extension FieldOp {
    /// Natural-language operator label matching Rust `trove_ui::presentation::humanize_operator_label`.
    var naturalLanguageLabel: String {
        switch self {
        case .eq: return "is"
        case .ne: return "is not"
        case .gt: return "is greater than"
        case .gte: return "is at least"
        case .lt: return "is less than"
        case .lte: return "is at most"
        case .in: return "is one of"
        case .contains: return "contains"
        case .missing: return "is empty"
        case .present: return "is set"
        }
    }
}

extension MediaItemKind {
    /// Consistent SF Symbol name for uncached placeholders and badges.
    var sfSymbolName: String {
        switch self {
        case .video: return "film"
        case .audio: return "waveform"
        case .image: return "photo"
        case .comic: return "book.pages"
        case .other: return "doc"
        }
    }

    var displayLabel: String {
        switch self {
        case .video: return "Video"
        case .audio: return "Audio"
        case .image: return "Image"
        case .comic: return "Comic"
        case .other: return "File"
        }
    }
}

extension ViewRow {
    /// Resolves the primary rating field value attached to this row, if present.
    var ratingFieldValue: RowFieldValue? {
        fieldValue(for: "work.rating100")
            ?? fieldValue(for: "dir.rating100")
            ?? fieldValue(for: "search.rating100")
            ?? fieldValue(for: "work.rating")
            ?? fieldValue(for: "rating100")
            ?? fieldValue(for: "rating")
    }

    /// Resolves the authoritative rating100 score (`0...100`) from `currentRating100` or the rating field.
    var effectiveRating100: Int64? {
        if let direct = currentRating100 {
            return direct
        }
        if case let .rating100(score)? = ratingFieldValue?.value {
            return score
        }
        return nil
    }

    /// Resolves video/audio duration in milliseconds from `mediaRef` or duration metadata fields.
    var durationMs: Int64? {
        if let ms = mediaRef?.durationMs, ms > 0 {
            return ms
        }
        for key in ["work.durationMs", "file.durationMs", "durationMs"] {
            if case let .durationMs(ms)? = fieldValue(for: key)?.value, ms > 0 {
                return ms
            }
            if case let .integer(ms)? = fieldValue(for: key)?.value, ms > 0 {
                return ms
            }
        }
        return nil
    }

    /// Resolves multi-member count for gallery cards and inspector headers.
    var memberCount: Int64? {
        for key in ["work.mediaCount", "memberCount", "work.memberCount"] {
            if case let .integer(count)? = fieldValue(for: key)?.value, count > 0 {
                return count
            }
        }
        return nil
    }

    /// Formats duration milliseconds with tabular numerals (`m:ss` or `h:mm:ss`).
    static func formatDurationMs(_ ms: Int64) -> String {
        let total = max(0, ms / 1000)
        let hours = total / 3600
        let minutes = (total % 3600) / 60
        let seconds = total % 60
        if hours > 0 {
            return String(format: "%d:%02d:%02d", hours, minutes, seconds)
        }
        return String(format: "%d:%02d", minutes, seconds)
    }
}

struct PresentationActionLabel: Sendable, Codable, Equatable {
    let label: String
    let shortLabel: String
    let iconToken: String
    let destructive: Bool

    enum CodingKeys: String, CodingKey {
        case label
        case shortLabel = "short_label"
        case iconToken = "icon_token"
        case destructive
    }
}

enum PresentationFieldFormatHint: String, Sendable, Codable, Equatable {
    case text
    case number
    case bytes
    case rating
    case date
    case duration
    case toggle
    case progress
    case badge
    case path
    case stringList = "string_list"
}

struct PresentationFieldPresentation: Sendable, Codable, Equatable {
    let label: String
    let hiddenWhenRedundant: Bool
    let formatHint: PresentationFieldFormatHint

    enum CodingKeys: String, CodingKey {
        case label
        case hiddenWhenRedundant = "hidden_when_redundant"
        case formatHint = "format_hint"
    }
}

struct UndoToastPresentation: Sendable, Codable, Equatable {
    let message: String
    let targetLabel: String
    let undoButtonLabel: String
    let ratingBadge: String?
    let autoDismissMs: UInt32

    enum CodingKeys: String, CodingKey {
        case message
        case targetLabel = "target_label"
        case undoButtonLabel = "undo_button_label"
        case ratingBadge = "rating_badge"
        case autoDismissMs = "auto_dismiss_ms"
    }
}

struct ConflictBannerPresentation: Sendable, Codable, Equatable {
    let title: String
    let message: String
    let targetLabel: String
    let reloadActionLabel: String
    let technicalDetail: String?

    enum CodingKeys: String, CodingKey {
        case title
        case message
        case targetLabel = "target_label"
        case reloadActionLabel = "reload_action_label"
        case technicalDetail = "technical_detail"
    }
}

enum QuickFilterPredicateKind: String, Sendable, Codable, Equatable, Hashable {
    case unrated
    case rated4Plus = "rated4_plus"
    case rated5 = "rated5"
    case videosOnly = "videos_only"
    case imagesOnly = "images_only"
    case comicsOnly = "comics_only"
    case recent7Days = "recent7_days"
}

struct QuickFilterChip: Sendable, Codable, Equatable, Hashable {
    let id: String
    let label: String
    let predicateKind: QuickFilterPredicateKind

    enum CodingKeys: String, CodingKey {
        case id
        case label
        case predicateKind = "predicate_kind"
    }
}

enum StillZoomAction: String, Sendable, Codable, Equatable, Hashable {
    case fitToWindow = "fit_to_window"
    case actualSize100 = "actual_size100"
    case zoomIn = "zoom_in"
    case zoomOut = "zoom_out"
    case resetZoom = "reset_zoom"
}

enum ComicControlAction: String, Sendable, Codable, Equatable, Hashable {
    case previousPage = "previous_page"
    case nextPage = "next_page"
    case toggleSpreadMode = "toggle_spread_mode"
    case toggleReadingDirection = "toggle_reading_direction"
}

struct MediaStageControlsSpec: Sendable, Codable, Equatable {
    let mediaKind: MediaItemKind
    let isFullscreen: Bool
    let showPlaybackTransport: Bool
    let showTimelineScrubber: Bool
    let showAudioControls: Bool
    let showStillZoomControls: Bool
    let showComicPageControls: Bool
    let showTopRatingStars: Bool
    let hudAutoHideMs: UInt32?
    let stillZoomActions: [StillZoomAction]
    let comicActions: [ComicControlAction]
    let supportsDoubleClickMaximize: Bool

    enum CodingKeys: String, CodingKey {
        case mediaKind = "media_kind"
        case isFullscreen = "is_fullscreen"
        case showPlaybackTransport = "show_playback_transport"
        case showTimelineScrubber = "show_timeline_scrubber"
        case showAudioControls = "show_audio_controls"
        case showStillZoomControls = "show_still_zoom_controls"
        case showComicPageControls = "show_comic_page_controls"
        case showTopRatingStars = "show_top_rating_stars"
        case hudAutoHideMs = "hud_auto_hide_ms"
        case stillZoomActions = "still_zoom_actions"
        case comicActions = "comic_actions"
        case supportsDoubleClickMaximize = "supports_double_click_maximize"
    }

    init(
        mediaKind: MediaItemKind,
        isFullscreen: Bool,
        showPlaybackTransport: Bool,
        showTimelineScrubber: Bool,
        showAudioControls: Bool,
        showStillZoomControls: Bool,
        showComicPageControls: Bool,
        showTopRatingStars: Bool,
        hudAutoHideMs: UInt32?,
        stillZoomActions: [StillZoomAction] = [],
        comicActions: [ComicControlAction] = [],
        supportsDoubleClickMaximize: Bool = true
    ) {
        self.mediaKind = mediaKind
        self.isFullscreen = isFullscreen
        self.showPlaybackTransport = showPlaybackTransport
        self.showTimelineScrubber = showTimelineScrubber
        self.showAudioControls = showAudioControls
        self.showStillZoomControls = showStillZoomControls
        self.showComicPageControls = showComicPageControls
        self.showTopRatingStars = showTopRatingStars
        self.hudAutoHideMs = hudAutoHideMs
        self.stillZoomActions = stillZoomActions
        self.comicActions = comicActions
        self.supportsDoubleClickMaximize = supportsDoubleClickMaximize
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        mediaKind = try c.decode(MediaItemKind.self, forKey: .mediaKind)
        isFullscreen = try c.decode(Bool.self, forKey: .isFullscreen)
        showPlaybackTransport = try c.decode(Bool.self, forKey: .showPlaybackTransport)
        showTimelineScrubber = try c.decode(Bool.self, forKey: .showTimelineScrubber)
        showAudioControls = try c.decode(Bool.self, forKey: .showAudioControls)
        showStillZoomControls = try c.decode(Bool.self, forKey: .showStillZoomControls)
        showComicPageControls = try c.decode(Bool.self, forKey: .showComicPageControls)
        showTopRatingStars = try c.decode(Bool.self, forKey: .showTopRatingStars)
        hudAutoHideMs = try c.decodeIfPresent(UInt32.self, forKey: .hudAutoHideMs)
        stillZoomActions = try c.decodeIfPresent([StillZoomAction].self, forKey: .stillZoomActions) ?? []
        comicActions = try c.decodeIfPresent([ComicControlAction].self, forKey: .comicActions) ?? []
        supportsDoubleClickMaximize = try c.decodeIfPresent(Bool.self, forKey: .supportsDoubleClickMaximize) ?? true
    }
}

enum CommandPaletteCategory: String, Sendable, Codable, Equatable, Hashable {
    case views
    case tabs
    case quickFilters = "quick_filters"
    case layout
    case rating
    case media
    case editing
    case management

    var displayLabel: String {
        switch self {
        case .views: return "Views"
        case .tabs: return "Tabs"
        case .quickFilters: return "Quick Filters"
        case .layout: return "Layout"
        case .rating: return "Rating"
        case .media: return "Media"
        case .editing: return "View Editor"
        case .management: return "Management"
        }
    }
}

enum ManagementSurfaceKind: String, Sendable, Codable, Equatable, Hashable {
    case subscriptions
    case routes
    case jobs
    case connectionStatus = "connection_status"
}

enum CommandPaletteActionKind: Sendable, Codable, Equatable, Hashable {
    case openView(viewId: String)
    case switchTab(tabId: String)
    case toggleQuickFilter(chipId: String)
    case clearQuickFilters
    case toggleInspector
    case splitPane
    case closePane
    case closeTab
    case undoLastRating
    case rateSelectedWork(stars: UInt8)
    case clearSelectedWorkRating
    case mediaPlayPause
    case mediaToggleMute
    case mediaNextItem
    case mediaPreviousItem
    case mediaToggleFullscreen
    case openViewEditor
    case createNewView
    case saveFilteredViewAs
    case openManagementSurface(surface: ManagementSurfaceKind)

    enum CodingKeys: String, CodingKey {
        case kind
        case viewId = "view_id"
        case tabId = "tab_id"
        case chipId = "chip_id"
        case stars
        case surface
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "open_view":
            self = .openView(viewId: try c.decode(String.self, forKey: .viewId))
        case "switch_tab":
            self = .switchTab(tabId: try c.decode(String.self, forKey: .tabId))
        case "toggle_quick_filter":
            self = .toggleQuickFilter(chipId: try c.decode(String.self, forKey: .chipId))
        case "clear_quick_filters":
            self = .clearQuickFilters
        case "toggle_inspector":
            self = .toggleInspector
        case "split_pane":
            self = .splitPane
        case "close_pane":
            self = .closePane
        case "close_tab":
            self = .closeTab
        case "undo_last_rating":
            self = .undoLastRating
        case "rate_selected_work":
            self = .rateSelectedWork(stars: try c.decode(UInt8.self, forKey: .stars))
        case "clear_selected_work_rating":
            self = .clearSelectedWorkRating
        case "media_play_pause":
            self = .mediaPlayPause
        case "media_toggle_mute":
            self = .mediaToggleMute
        case "media_next_item":
            self = .mediaNextItem
        case "media_previous_item":
            self = .mediaPreviousItem
        case "media_toggle_fullscreen":
            self = .mediaToggleFullscreen
        case "open_view_editor":
            self = .openViewEditor
        case "create_new_view":
            self = .createNewView
        case "save_filtered_view_as":
            self = .saveFilteredViewAs
        case "open_management_surface":
            self = .openManagementSurface(surface: try c.decode(ManagementSurfaceKind.self, forKey: .surface))
        default:
            throw DecodingError.dataCorruptedError(
                forKey: .kind,
                in: c,
                debugDescription: "Unknown CommandPaletteActionKind: \(kind)"
            )
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .openView(viewId):
            try c.encode("open_view", forKey: .kind)
            try c.encode(viewId, forKey: .viewId)
        case let .switchTab(tabId):
            try c.encode("switch_tab", forKey: .kind)
            try c.encode(tabId, forKey: .tabId)
        case let .toggleQuickFilter(chipId):
            try c.encode("toggle_quick_filter", forKey: .kind)
            try c.encode(chipId, forKey: .chipId)
        case .clearQuickFilters:
            try c.encode("clear_quick_filters", forKey: .kind)
        case .toggleInspector:
            try c.encode("toggle_inspector", forKey: .kind)
        case .splitPane:
            try c.encode("split_pane", forKey: .kind)
        case .closePane:
            try c.encode("close_pane", forKey: .kind)
        case .closeTab:
            try c.encode("close_tab", forKey: .kind)
        case .undoLastRating:
            try c.encode("undo_last_rating", forKey: .kind)
        case let .rateSelectedWork(stars):
            try c.encode("rate_selected_work", forKey: .kind)
            try c.encode(stars, forKey: .stars)
        case .clearSelectedWorkRating:
            try c.encode("clear_selected_work_rating", forKey: .kind)
        case .mediaPlayPause:
            try c.encode("media_play_pause", forKey: .kind)
        case .mediaToggleMute:
            try c.encode("media_toggle_mute", forKey: .kind)
        case .mediaNextItem:
            try c.encode("media_next_item", forKey: .kind)
        case .mediaPreviousItem:
            try c.encode("media_previous_item", forKey: .kind)
        case .mediaToggleFullscreen:
            try c.encode("media_toggle_fullscreen", forKey: .kind)
        case .openViewEditor:
            try c.encode("open_view_editor", forKey: .kind)
        case .createNewView:
            try c.encode("create_new_view", forKey: .kind)
        case .saveFilteredViewAs:
            try c.encode("save_filtered_view_as", forKey: .kind)
        case let .openManagementSurface(surface):
            try c.encode("open_management_surface", forKey: .kind)
            try c.encode(surface, forKey: .surface)
        }
    }
}

struct CommandPaletteEntry: Sendable, Codable, Equatable, Hashable {
    let id: String
    let title: String
    let subtitle: String?
    let category: CommandPaletteCategory
    let shortcutHint: String?
    let actionKind: CommandPaletteActionKind
    let enabled: Bool
    let disabledReason: String?

    enum CodingKeys: String, CodingKey {
        case id, title, subtitle, category, enabled
        case shortcutHint = "shortcut_hint"
        case actionKind = "action_kind"
        case disabledReason = "disabled_reason"
    }
}

struct CommandPaletteViewItem: Sendable, Codable, Equatable {
    let viewId: String
    let title: String
    let subtitle: String?

    enum CodingKeys: String, CodingKey {
        case viewId = "view_id"
        case title, subtitle
    }

    init(viewId: String, title: String, subtitle: String? = nil) {
        self.viewId = viewId
        self.title = title
        self.subtitle = subtitle
    }
}

struct CommandPaletteTabItem: Sendable, Codable, Equatable {
    let tabId: String
    let title: String
    let isActive: Bool
    let isPinned: Bool

    enum CodingKeys: String, CodingKey {
        case tabId = "tab_id"
        case title
        case isActive = "is_active"
        case isPinned = "is_pinned"
    }

    init(tabId: String, title: String, isActive: Bool = false, isPinned: Bool = false) {
        self.tabId = tabId
        self.title = title
        self.isActive = isActive
        self.isPinned = isPinned
    }
}

struct CommandPaletteContext: Sendable, Codable, Equatable {
    var capabilities: Capabilities
    var readOnlyCeiling: Bool
    var views: [CommandPaletteViewItem]
    var tabs: [CommandPaletteTabItem]
    var activeQuickFilterIds: [String]
    var activeViewSource: ViewSourceKind?
    var inspectorOpen: Bool
    var canSplitPane: Bool
    var canClosePane: Bool
    var canCloseActiveTab: Bool
    var hasUndoAvailable: Bool
    var undoTargetTitle: String?
    var hasSelectedRateableWork: Bool
    var selectedWorkTitle: String?
    var ratingDisabledReason: String?
    var activeMediaKind: MediaItemKind?
    var mediaIsPlaying: Bool
    var mediaIsMuted: Bool
    var canEditActiveView: Bool

    enum CodingKeys: String, CodingKey {
        case capabilities
        case readOnlyCeiling = "read_only_ceiling"
        case views, tabs
        case activeQuickFilterIds = "active_quick_filter_ids"
        case activeViewSource = "active_view_source"
        case inspectorOpen = "inspector_open"
        case canSplitPane = "can_split_pane"
        case canClosePane = "can_close_pane"
        case canCloseActiveTab = "can_close_active_tab"
        case hasUndoAvailable = "has_undo_available"
        case undoTargetTitle = "undo_target_title"
        case hasSelectedRateableWork = "has_selected_rateable_work"
        case selectedWorkTitle = "selected_work_title"
        case ratingDisabledReason = "rating_disabled_reason"
        case activeMediaKind = "active_media_kind"
        case mediaIsPlaying = "media_is_playing"
        case mediaIsMuted = "media_is_muted"
        case canEditActiveView = "can_edit_active_view"
    }

    init(
        capabilities: Capabilities = Capabilities(
            localLibrary: true,
            localManagement: false,
            remoteMedia: false,
            remoteManagement: false,
            searchReady: true
        ),
        readOnlyCeiling: Bool = false,
        views: [CommandPaletteViewItem] = [],
        tabs: [CommandPaletteTabItem] = [],
        activeQuickFilterIds: [String] = [],
        activeViewSource: ViewSourceKind? = nil,
        inspectorOpen: Bool = false,
        canSplitPane: Bool = false,
        canClosePane: Bool = false,
        canCloseActiveTab: Bool = false,
        hasUndoAvailable: Bool = false,
        undoTargetTitle: String? = nil,
        hasSelectedRateableWork: Bool = false,
        selectedWorkTitle: String? = nil,
        ratingDisabledReason: String? = nil,
        activeMediaKind: MediaItemKind? = nil,
        mediaIsPlaying: Bool = false,
        mediaIsMuted: Bool = false,
        canEditActiveView: Bool = false
    ) {
        self.capabilities = capabilities
        self.readOnlyCeiling = readOnlyCeiling
        self.views = views
        self.tabs = tabs
        self.activeQuickFilterIds = activeQuickFilterIds
        self.activeViewSource = activeViewSource
        self.inspectorOpen = inspectorOpen
        self.canSplitPane = canSplitPane
        self.canClosePane = canClosePane
        self.canCloseActiveTab = canCloseActiveTab
        self.hasUndoAvailable = hasUndoAvailable
        self.undoTargetTitle = undoTargetTitle
        self.hasSelectedRateableWork = hasSelectedRateableWork
        self.selectedWorkTitle = selectedWorkTitle
        self.ratingDisabledReason = ratingDisabledReason
        self.activeMediaKind = activeMediaKind
        self.mediaIsPlaying = mediaIsPlaying
        self.mediaIsMuted = mediaIsMuted
        self.canEditActiveView = canEditActiveView
    }
}

struct PresentationColumnSpec: Sendable, Codable, Equatable {
    let fieldKey: String
    let label: String
    let preferredWidthPt: Double
    let minWidthPt: Double
    let maxWidthPt: Double?
    let flexWeight: Double
    let sortable: Bool
    let compactPriority: UInt8

    enum CodingKeys: String, CodingKey {
        case fieldKey = "field_key"
        case label
        case preferredWidthPt = "preferred_width_pt"
        case minWidthPt = "min_width_pt"
        case maxWidthPt = "max_width_pt"
        case flexWeight = "flex_weight"
        case sortable
        case compactPriority = "compact_priority"
    }

    init(
        fieldKey: String,
        label: String,
        preferredWidthPt: Double,
        minWidthPt: Double,
        maxWidthPt: Double? = nil,
        flexWeight: Double = 0,
        sortable: Bool = false,
        compactPriority: UInt8 = 0
    ) {
        self.fieldKey = fieldKey
        self.label = label
        self.preferredWidthPt = preferredWidthPt
        self.minWidthPt = minWidthPt
        self.maxWidthPt = maxWidthPt
        self.flexWeight = flexWeight
        self.sortable = sortable
        self.compactPriority = compactPriority
    }

    init(listColumn: ListColumnSpec) {
        self.init(
            fieldKey: listColumn.fieldKey,
            label: listColumn.label,
            preferredWidthPt: listColumn.width,
            minWidthPt: listColumn.minWidth,
            maxWidthPt: nil,
            flexWeight: 0,
            sortable: listColumn.sortable,
            compactPriority: listColumn.compactPriority
        )
    }
}

struct PresentationColumnWidthBudget: Sendable, Codable, Equatable {
    let viewportWidthPt: Double
    let leadingReservedPt: Double
    let trailingReservedPt: Double
    let columnGapPt: Double
    let compactBreakpointPt: Double

    enum CodingKeys: String, CodingKey {
        case viewportWidthPt = "viewport_width_pt"
        case leadingReservedPt = "leading_reserved_pt"
        case trailingReservedPt = "trailing_reserved_pt"
        case columnGapPt = "column_gap_pt"
        case compactBreakpointPt = "compact_breakpoint_pt"
    }

    init(
        viewportWidthPt: Double,
        leadingReservedPt: Double = 0,
        trailingReservedPt: Double = 0,
        columnGapPt: Double = 0,
        compactBreakpointPt: Double = 0
    ) {
        self.viewportWidthPt = viewportWidthPt
        self.leadingReservedPt = leadingReservedPt
        self.trailingReservedPt = trailingReservedPt
        self.columnGapPt = columnGapPt
        self.compactBreakpointPt = compactBreakpointPt
    }
}

struct PresentationFitColumnsRequest: Sendable, Codable, Equatable {
    let budget: PresentationColumnWidthBudget
    let columns: [PresentationColumnSpec]
    let savedWidths: [String: Double]

    enum CodingKeys: String, CodingKey {
        case budget
        case columns
        case savedWidths = "saved_widths"
    }

    init(
        budget: PresentationColumnWidthBudget,
        columns: [PresentationColumnSpec],
        savedWidths: [String: Double] = [:]
    ) {
        self.budget = budget
        self.columns = columns
        self.savedWidths = savedWidths
    }
}

struct FittedListColumn: Sendable, Codable, Equatable {
    let fieldKey: String
    let label: String
    let widthPt: Double
    let minWidthPt: Double
    let maxWidthPt: Double?
    let sortable: Bool
    let isTitle: Bool
    let compactPriority: UInt8

    enum CodingKeys: String, CodingKey {
        case fieldKey = "field_key"
        case label
        case widthPt = "width_pt"
        case minWidthPt = "min_width_pt"
        case maxWidthPt = "max_width_pt"
        case sortable
        case isTitle = "is_title"
        case compactPriority = "compact_priority"
    }
}

struct ColumnWidthResult: Sendable, Codable, Equatable {
    let isCompact: Bool
    let showStickyHeader: Bool
    let viewportWidthPt: Double
    let availableWidthPt: Double
    let minWideWidthPt: Double
    let totalFittedWidthPt: Double
    let visibleColumns: [FittedListColumn]
    let overflowToInspector: [String]

    enum CodingKeys: String, CodingKey {
        case isCompact = "is_compact"
        case showStickyHeader = "show_sticky_header"
        case viewportWidthPt = "viewport_width_pt"
        case availableWidthPt = "available_width_pt"
        case minWideWidthPt = "min_wide_width_pt"
        case totalFittedWidthPt = "total_fitted_width_pt"
        case visibleColumns = "visible_columns"
        case overflowToInspector = "overflow_to_inspector"
    }
}

struct RatingTargetFreezeRequest: Sendable, Codable, Equatable {
    let workId: String
    let bindingId: String?
    let expectedVersion: ItemVersion?
    let previousRating100: Int64?
    let workTitle: String?
    let input: WorkRatingInput
    let toggleClearOnSameStar: Bool
    let activeFilterMayExclude: Bool
    let canWriteRating: Bool
    let readOnlyCeiling: Bool
    let ratingLocked: Bool

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case bindingId = "binding_id"
        case expectedVersion = "expected_version"
        case previousRating100 = "previous_rating100"
        case workTitle = "work_title"
        case input
        case toggleClearOnSameStar = "toggle_clear_on_same_star"
        case activeFilterMayExclude = "active_filter_may_exclude"
        case canWriteRating = "can_write_rating"
        case readOnlyCeiling = "read_only_ceiling"
        case ratingLocked = "rating_locked"
    }

    init(
        workId: String,
        bindingId: String? = nil,
        expectedVersion: ItemVersion? = nil,
        previousRating100: Int64? = nil,
        workTitle: String? = nil,
        input: WorkRatingInput,
        toggleClearOnSameStar: Bool = false,
        activeFilterMayExclude: Bool = false,
        canWriteRating: Bool = true,
        readOnlyCeiling: Bool = false,
        ratingLocked: Bool = false
    ) {
        self.workId = workId
        self.bindingId = bindingId
        self.expectedVersion = expectedVersion
        self.previousRating100 = previousRating100
        self.workTitle = workTitle
        self.input = input
        self.toggleClearOnSameStar = toggleClearOnSameStar
        self.activeFilterMayExclude = activeFilterMayExclude
        self.canWriteRating = canWriteRating
        self.readOnlyCeiling = readOnlyCeiling
        self.ratingLocked = ratingLocked
    }
}

struct FrozenRatingTarget: Sendable, Codable, Equatable {
    let workId: String
    let bindingId: String?
    let expectedVersion: ItemVersion
    let previousRating100: Int64?
    let targetRating100: Int64?
    let workTitle: String
    let actionKey: String
    let effectiveInput: WorkRatingInput
    let activeFilterMayExclude: Bool
    let isNoop: Bool

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case bindingId = "binding_id"
        case expectedVersion = "expected_version"
        case previousRating100 = "previous_rating100"
        case targetRating100 = "target_rating100"
        case workTitle = "work_title"
        case actionKey = "action_key"
        case effectiveInput = "effective_input"
        case activeFilterMayExclude = "active_filter_may_exclude"
        case isNoop = "is_noop"
    }
}
