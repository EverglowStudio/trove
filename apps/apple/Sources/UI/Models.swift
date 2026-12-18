import Foundation

// MARK: - Generic Sendable JSON Value

/// Sendable JSON value used for dynamic Rust `serde_json::Value` payloads and opaque sub-objects.
enum JSONValue: Sendable, Codable, Equatable, Hashable {
    case null
    case bool(Bool)
    case int(Int64)
    case uint(UInt64)
    case double(Double)
    case string(String)
    case array([JSONValue])
    case object([String: JSONValue])

    init(from decoder: Decoder) throws {
        let container = try decoder.singleValueContainer()
        if container.decodeNil() {
            self = .null
        } else if let boolVal = try? container.decode(Bool.self) {
            self = .bool(boolVal)
        } else if let intVal = try? container.decode(Int64.self) {
            self = .int(intVal)
        } else if let uintVal = try? container.decode(UInt64.self) {
            self = .uint(uintVal)
        } else if let doubleVal = try? container.decode(Double.self) {
            self = .double(doubleVal)
        } else if let stringVal = try? container.decode(String.self) {
            self = .string(stringVal)
        } else if let arrayVal = try? container.decode([JSONValue].self) {
            self = .array(arrayVal)
        } else if let objVal = try? container.decode([String: JSONValue].self) {
            self = .object(objVal)
        } else {
            throw DecodingError.dataCorruptedError(in: container, debugDescription: "Unsupported JSON value")
        }
    }

    func encode(to encoder: Encoder) throws {
        var container = encoder.singleValueContainer()
        switch self {
        case .null: try container.encodeNil()
        case let .bool(v): try container.encode(v)
        case let .int(v): try container.encode(v)
        case let .uint(v): try container.encode(v)
        case let .double(v): try container.encode(v)
        case let .string(v): try container.encode(v)
        case let .array(v): try container.encode(v)
        case let .object(v): try container.encode(v)
        }
    }
}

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

// MARK: - Lossless ItemVersion & Core Errors

/// Lossless `ItemPeerVersion`: `peer_id` is serialized as a decimal JSON string matching
/// `trove_ui::item_version_serde` so 64-bit unsigned peer IDs never lose precision or overflow Int64.
struct ItemPeerVersion: Sendable, Codable, Equatable, Hashable {
    let peerId: String
    let counter: UInt32

    enum CodingKeys: String, CodingKey {
        case peerId = "peer_id"
        case counter
    }

    init(peerId: String, counter: UInt32) {
        self.peerId = peerId
        self.counter = counter
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        if let str = try? c.decode(String.self, forKey: .peerId) {
            peerId = str
        } else if let u = try? c.decode(UInt64.self, forKey: .peerId) {
            peerId = String(u)
        } else {
            let i = try c.decode(Int64.self, forKey: .peerId)
            peerId = String(i)
        }
        counter = try c.decode(UInt32.self, forKey: .counter)
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        try c.encode(peerId, forKey: .peerId)
        try c.encode(counter, forKey: .counter)
    }
}

typealias ItemVersion = [ItemPeerVersion]

struct ItemReadVersion: Sendable, Codable, Equatable, Hashable {
    let epoch: String
    let changeHead: UInt64

    enum CodingKeys: String, CodingKey {
        case epoch
        case changeHead = "change_head"
    }
}

enum MediaItemKind: String, Sendable, Codable, Equatable, Hashable {
    case image
    case video
    case audio
    case comic
    case other

    var supportsAudio: Bool {
        self == .video || self == .audio
    }
}

enum UiErrorCode: String, Sendable, Codable, Equatable, Hashable {
    case invalidArgument = "invalid_argument"
    case notFound = "not_found"
    case conflict
    case permissionDenied = "permission_denied"
    case unauthenticated
    case failedPrecondition = "failed_precondition"
    case resourceExhausted = "resource_exhausted"
    case unavailable
    case deadlineExceeded = "deadline_exceeded"
    case cancelled
    case outcomeUnknown = "outcome_unknown"
    case versionChanged = "version_changed"
    case unsupported
    case closed
    case `internal`
}

struct UiError: Sendable, Codable, Equatable, Hashable, Error {
    let code: UiErrorCode
    let message: String
    let errorId: String?
    let retryable: Bool

    enum CodingKeys: String, CodingKey {
        case code, message, retryable
        case errorId = "error_id"
    }

    init(code: UiErrorCode, message: String, errorId: String? = nil, retryable: Bool = false) {
        self.code = code
        self.message = message
        self.errorId = errorId
        self.retryable = retryable
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        code = try c.decode(UiErrorCode.self, forKey: .code)
        message = try c.decode(String.self, forKey: .message)
        errorId = try c.decodeIfPresent(String.self, forKey: .errorId)
        retryable = try c.decodeIfPresent(Bool.self, forKey: .retryable) ?? false
    }
}

// MARK: - ViewSpec, ViewRecord & Builtin Presets (Shared with Wave 3B View Editor)

enum SidebarPinState: String, Sendable, Codable, Equatable, Hashable {
    case iconOnly = "icon_only"
    case normal
    case unpinned
}

enum ViewLayout: String, Sendable, Codable, Equatable, Hashable {
    case list
    case gallery
    case column
}

enum ViewSourceKind: String, Sendable, Codable, Equatable, Hashable {
    case items
    case works
    case directory
    case search
    case similar
    case subscriptions
    case jobs
    case jobTargets = "job_targets"
}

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

struct AppViewQuery: Sendable, Codable, Equatable, Hashable {
    let predicate: JSONValue?
    let groups: [String]
    let orders: [ScopedOrder]
    let groupTz: String?

    enum CodingKeys: String, CodingKey {
        case predicate = "where"
        case groups, orders
        case groupTz = "group_tz"
    }

    init(predicate: JSONValue? = nil, groups: [String] = [], orders: [ScopedOrder] = [], groupTz: String? = nil) {
        self.predicate = predicate
        self.groups = groups
        self.orders = orders
        self.groupTz = groupTz
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        predicate = try c.decodeIfPresent(JSONValue.self, forKey: .predicate)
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
}

struct ViewSpec: Sendable, Codable, Equatable, Hashable {
    let version: UInt32
    let name: String
    let source: ViewSource
    let query: AppViewQuery
    let presentation: ViewPresentation
    let actions: [ViewActionSpec]
    let mount: JSONValue?

    enum CodingKeys: String, CodingKey { case version, name, source, query, presentation, actions, mount }

    init(
        version: UInt32 = 1,
        name: String,
        source: ViewSource,
        query: AppViewQuery = .init(),
        presentation: ViewPresentation,
        actions: [ViewActionSpec] = [],
        mount: JSONValue? = nil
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
        mount = try c.decodeIfPresent(JSONValue.self, forKey: .mount)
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

struct ViewAnchor: Sendable, Codable, Equatable, Hashable {
    let rowId: String
    let lastKnownKeys: [CursorSortKey]?

    enum CodingKeys: String, CodingKey {
        case rowId = "row_id"
        case lastKnownKeys = "last_known_keys"
    }
}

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

enum SplitAxis: String, Sendable, Codable, Equatable, Hashable {
    case horizontal
    case vertical
}

enum DropEdge: String, Sendable, Codable, Equatable, Hashable {
    case left
    case right
    case top
    case bottom
}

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

struct ViewPaneContext: Sendable, Codable, Equatable, Hashable {
    let viewId: String
    let layout: ViewLayout?
    let queryOverrideJson: String?
    let columnPath: [String]
    let selection: String?
    let anchor: ViewAnchor?
    let searchQuery: String?

    enum CodingKeys: String, CodingKey {
        case viewId = "view_id"
        case layout
        case queryOverrideJson = "query_override_json"
        case columnPath = "column_path"
        case selection, anchor
        case searchQuery = "search_query"
    }

    init(
        viewId: String,
        layout: ViewLayout? = nil,
        queryOverrideJson: String? = nil,
        columnPath: [String] = [],
        selection: String? = nil,
        anchor: ViewAnchor? = nil,
        searchQuery: String? = nil
    ) {
        self.viewId = viewId
        self.layout = layout
        self.queryOverrideJson = queryOverrideJson
        self.columnPath = columnPath
        self.selection = selection
        self.anchor = anchor
        self.searchQuery = searchQuery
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

struct MediaPaneBinding: Sendable, Codable, Equatable, Hashable {
    let title: String
    let rowId: String
    let workId: String?
    let artifactId: String?
    let bindingId: String?
    let fileId: String
    let expectedHash: String
    let expectedSize: UInt64
    let aliasOccurrence: String?
    let mediaKind: MediaItemKind

    enum CodingKeys: String, CodingKey {
        case title
        case rowId = "row_id"
        case workId = "work_id"
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
        case aliasOccurrence = "alias_occurrence"
        case mediaKind = "media_kind"
    }
}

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

struct LayoutRect: Sendable, Codable, Equatable, Hashable {
    let x: Double
    let y: Double
    let width: Double
    let height: Double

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
        case kind, entry, badge, title, layout, select, selection, context, media, pinned, volume, muted, edge, ratio, commit
        case tabId = "tab_id"
        case viewId = "view_id"
        case pinState = "pin_state"
        case targetIndex = "target_index"
        case paneId = "pane_id"
        case positionMs = "position_ms"
        case isPlaying = "is_playing"
        case mediaKind = "media_kind"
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

/// Ordered work directives mirrored onto `TroveUiWorkspace.facts()` as `work.<tag>`.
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

enum BadgeTone: String, Sendable, Codable, Equatable, Hashable {
    case neutral, accent, success, warning, error
}

struct Badge: Sendable, Codable, Equatable, Hashable {
    let key: String
    let label: String
    let tone: BadgeTone
}

struct MediaRef: Sendable, Codable, Equatable, Hashable {
    let fileId: String
    let expectedHash: String
    let expectedSize: UInt64
    let mediaType: String
    let mediaKind: MediaItemKind
    let width: Int64?
    let height: Int64?
    let durationMs: Int64?

    enum CodingKeys: String, CodingKey {
        case fileId = "file_id"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
        case mediaType = "media_type"
        case mediaKind = "media_kind"
        case width, height
        case durationMs = "duration_ms"
    }
}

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

struct SectionSnapshot: Sendable, Codable, Equatable, Hashable {
    let sectionId: String
    let level: Int
    let groupField: String
    let groupKey: String
    let label: String
    let path: [String]
    let continuedFromPrevious: Bool
    let totalItems: UInt64

    enum CodingKeys: String, CodingKey {
        case sectionId = "section_id"
        case level
        case groupField = "group_field"
        case groupKey = "group_key"
        case label, path
        case continuedFromPrevious = "continued_from_previous"
        case totalItems = "total_items"
    }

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
        self.sectionId = sectionId
        self.level = level
        self.groupField = groupField
        self.groupKey = groupKey
        self.label = label
        self.path = path
        self.continuedFromPrevious = continuedFromPrevious
        self.totalItems = totalItems
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sectionId = try c.decode(String.self, forKey: .sectionId)
        level = try c.decode(Int.self, forKey: .level)
        groupField = try c.decode(String.self, forKey: .groupField)
        groupKey = try c.decode(String.self, forKey: .groupKey)
        label = try c.decode(String.self, forKey: .label)
        path = try c.decodeIfPresent([String].self, forKey: .path) ?? []
        continuedFromPrevious = try c.decodeIfPresent(Bool.self, forKey: .continuedFromPrevious) ?? false
        totalItems = try c.decode(UInt64.self, forKey: .totalItems)
    }
}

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
        availableActions: [AvailableAction] = []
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
    }

    func fieldValue(for key: String) -> RowFieldValue? {
        fields.first { $0.key == key }
    }
}

enum SearchReadinessPhase: String, Sendable, Codable, Equatable, Hashable {
    case ready
    case preparing
    case catchingUp = "catching_up"
}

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

struct ListColumnSpec: Sendable, Codable, Equatable, Hashable {
    let fieldKey: String
    let label: String
    let width: Double
    let minWidth: Double
    let sortable: Bool
    let compactPriority: UInt8

    enum CodingKeys: String, CodingKey {
        case fieldKey = "field_key"
        case label, width
        case minWidth = "min_width"
        case sortable
        case compactPriority = "compact_priority"
    }
}

struct ListColumnsLayoutSnapshot: Sendable, Codable, Equatable, Hashable {
    let isCompact: Bool
    let showStickyHeader: Bool
    let availableWidth: Double
    let minWideWidth: Double
    let visibleColumns: [ListColumnSpec]
    let overflowToInspector: [String]

    enum CodingKeys: String, CodingKey {
        case isCompact = "is_compact"
        case showStickyHeader = "show_sticky_header"
        case availableWidth = "available_width"
        case minWideWidth = "min_wide_width"
        case visibleColumns = "visible_columns"
        case overflowToInspector = "overflow_to_inspector"
    }

    init(
        isCompact: Bool = false,
        showStickyHeader: Bool = true,
        availableWidth: Double = 800,
        minWideWidth: Double = 494,
        visibleColumns: [ListColumnSpec] = [],
        overflowToInspector: [String] = []
    ) {
        self.isCompact = isCompact
        self.showStickyHeader = showStickyHeader
        self.availableWidth = availableWidth
        self.minWideWidth = minWideWidth
        self.visibleColumns = visibleColumns
        self.overflowToInspector = overflowToInspector
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        isCompact = try c.decode(Bool.self, forKey: .isCompact)
        showStickyHeader = try c.decode(Bool.self, forKey: .showStickyHeader)
        availableWidth = try c.decode(Double.self, forKey: .availableWidth)
        minWideWidth = try c.decode(Double.self, forKey: .minWideWidth)
        visibleColumns = try c.decodeIfPresent([ListColumnSpec].self, forKey: .visibleColumns) ?? []
        overflowToInspector = try c.decodeIfPresent([String].self, forKey: .overflowToInspector) ?? []
    }
}

typealias ListColumnsLayout = ListColumnsLayoutSnapshot

struct ColumnState: Sendable, Codable, Equatable, Hashable {
    let columnIndex: Int
    let title: String
    let path: [String]
    let directoryKey: JSONValue?
    let generation: UInt64
    let rows: [ViewRow]
    let selection: String?
    let cursor: String?
    let hasMore: Bool
    let anchor: ViewAnchor?
    let loading: Bool

    enum CodingKeys: String, CodingKey {
        case columnIndex = "column_index"
        case title, path
        case directoryKey = "directory_key"
        case generation, rows, selection, cursor
        case hasMore = "has_more"
        case anchor, loading
    }

    init(
        columnIndex: Int,
        title: String,
        path: [String] = [],
        directoryKey: JSONValue? = nil,
        generation: UInt64 = 1,
        rows: [ViewRow] = [],
        selection: String? = nil,
        cursor: String? = nil,
        hasMore: Bool = false,
        anchor: ViewAnchor? = nil,
        loading: Bool = false
    ) {
        self.columnIndex = columnIndex
        self.title = title
        self.path = path
        self.directoryKey = directoryKey
        self.generation = generation
        self.rows = rows
        self.selection = selection
        self.cursor = cursor
        self.hasMore = hasMore
        self.anchor = anchor
        self.loading = loading
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        columnIndex = try c.decode(Int.self, forKey: .columnIndex)
        title = try c.decode(String.self, forKey: .title)
        path = try c.decodeIfPresent([String].self, forKey: .path) ?? []
        directoryKey = try c.decodeIfPresent(JSONValue.self, forKey: .directoryKey)
        generation = try c.decode(UInt64.self, forKey: .generation)
        rows = try c.decodeIfPresent([ViewRow].self, forKey: .rows) ?? []
        selection = try c.decodeIfPresent(String.self, forKey: .selection)
        cursor = try c.decodeIfPresent(String.self, forKey: .cursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
        anchor = try c.decodeIfPresent(ViewAnchor.self, forKey: .anchor)
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
    }
}

struct ColumnNavigatorSnapshot: Sendable, Codable, Equatable, Hashable {
    let breadcrumbCollapsedAncestors: [String]
    let visibleColumnIndices: [Int]
    let columns: [ColumnState]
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
    let phase: ViewPhase
    let capabilities: ViewCapabilities
    let layout: ViewLayout
    let sections: [SectionSnapshot]
    let rows: [ViewRow]
    let selection: String?
    let anchor: ViewAnchor?
    let hasPrevious: Bool
    let hasNext: Bool
    let residentPageCount: Int
    let totalRows: UInt64
    let pendingActions: [String]
    let refreshNotice: RefreshNotice?
    let search: SearchUiState
    let columnNavigator: ColumnNavigatorSnapshot?
    let listColumns: ListColumnsLayoutSnapshot
    let resolvedMedia: MediaOpenTarget?
    let mediaError: UiError?

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case viewId = "view_id"
        case title
        case sourceKind = "source_kind"
        case generation, revision
        case readVersion = "read_version"
        case phase, capabilities, layout, sections, rows, selection, anchor
        case hasPrevious = "has_previous"
        case hasNext = "has_next"
        case residentPageCount = "resident_page_count"
        case totalRows = "total_rows"
        case pendingActions = "pending_actions"
        case refreshNotice = "refresh_notice"
        case search
        case columnNavigator = "column_navigator"
        case listColumns = "list_columns"
        case resolvedMedia = "resolved_media"
        case mediaError = "media_error"
    }

    init(
        sessionId: String,
        viewId: String,
        title: String,
        sourceKind: ViewSourceKind = .works,
        generation: UInt64 = 1,
        revision: UInt64 = 1,
        readVersion: ItemReadVersion? = nil,
        phase: ViewPhase = .ready,
        capabilities: ViewCapabilities = .init(),
        layout: ViewLayout = .list,
        sections: [SectionSnapshot] = [],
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
        listColumns: ListColumnsLayoutSnapshot = .init(),
        resolvedMedia: MediaOpenTarget? = nil,
        mediaError: UiError? = nil
    ) {
        self.sessionId = sessionId
        self.viewId = viewId
        self.title = title
        self.sourceKind = sourceKind
        self.generation = generation
        self.revision = revision
        self.readVersion = readVersion
        self.phase = phase
        self.capabilities = capabilities
        self.layout = layout
        self.sections = sections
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
        self.listColumns = listColumns
        self.resolvedMedia = resolvedMedia
        self.mediaError = mediaError
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        sessionId = try c.decode(String.self, forKey: .sessionId)
        viewId = try c.decode(String.self, forKey: .viewId)
        title = try c.decode(String.self, forKey: .title)
        sourceKind = try c.decode(ViewSourceKind.self, forKey: .sourceKind)
        generation = try c.decode(UInt64.self, forKey: .generation)
        revision = try c.decode(UInt64.self, forKey: .revision)
        readVersion = try c.decodeIfPresent(ItemReadVersion.self, forKey: .readVersion)
        phase = try c.decode(ViewPhase.self, forKey: .phase)
        capabilities = try c.decode(ViewCapabilities.self, forKey: .capabilities)
        layout = try c.decode(ViewLayout.self, forKey: .layout)
        sections = try c.decodeIfPresent([SectionSnapshot].self, forKey: .sections) ?? []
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
        listColumns = try c.decodeIfPresent(ListColumnsLayoutSnapshot.self, forKey: .listColumns) ?? .init()
        resolvedMedia = try c.decodeIfPresent(MediaOpenTarget.self, forKey: .resolvedMedia)
        mediaError = try c.decodeIfPresent(UiError.self, forKey: .mediaError)
    }
}

enum PageRequestDirection: Sendable, Codable, Equatable {
    case initial
    case next
    case prev
    case relocate(anchor: ViewAnchor)

    enum CodingKeys: String, CodingKey { case direction, anchor }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let d = try c.decode(String.self, forKey: .direction)
        switch d {
        case "initial": self = .initial
        case "next": self = .next
        case "prev": self = .prev
        case "relocate": self = .relocate(anchor: try c.decode(ViewAnchor.self, forKey: .anchor))
        default: throw DecodingError.dataCorruptedError(forKey: .direction, in: c, debugDescription: "Unknown PageRequestDirection \(d)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .initial: try c.encode("initial", forKey: .direction)
        case .next: try c.encode("next", forKey: .direction)
        case .prev: try c.encode("prev", forKey: .direction)
        case let .relocate(anchor):
            try c.encode("relocate", forKey: .direction)
            try c.encode(anchor, forKey: .anchor)
        }
    }
}

enum ViewIntent: Sendable, Encodable, Equatable {
    case changeQuery(spec: ViewSpec, queryOverride: AppViewQuery?)
    case requestPage(direction: PageRequestDirection)
    case select(rowId: String?)
    case setVisible(firstVisibleRowId: String?, visibleRowIds: [String])
    case openMedia(rowId: String, memberIndex: Int?)
    case setLayout(layout: ViewLayout)
    case enterSearch
    case updateSearchText(text: String)
    case submitSearch
    case collapseSearchInput
    case exitSearch
    case columnSelectEntry(columnIndex: Int, rowId: String)
    case columnBack
    case columnRequestPage(columnIndex: Int)
    case setAvailableWidth(width: Double)
    case reorderListColumn(fromIndex: Int, toIndex: Int)
    case resizeListColumn(fieldKey: String, width: Double)
    case targetedWorkInvalidated(workId: String, newRating100: Int64?, removedFromFilter: Bool)
    case applyRefresh
    case runAction(actionKey: String, rowId: String?, commandId: String, payload: JSONValue)
    case actionSettled(commandId: String)
    case reconcile
    case revokeAuthorization(reason: String)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, spec, direction, layout, text, width, payload, reason
        case queryOverride = "query_override"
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
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .changeQuery(spec, queryOverride):
            try c.encode("change_query", forKey: .kind)
            try c.encode(spec, forKey: .spec)
            try c.encode(queryOverride, forKey: .queryOverride)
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
    case singleWork(workId: String, workTitle: String, rating100: Int64?)
    case ambiguousMultiWork(fileId: String, candidates: [WorkBindingCandidate], chosenWorkId: String?)
    case orphanFile(fileId: String)
    case nonMediaEntity(itemId: String)

    enum CodingKeys: String, CodingKey {
        case kind, candidates, rating100
        case workId = "work_id"
        case workTitle = "work_title"
        case fileId = "file_id"
        case chosenWorkId = "chosen_work_id"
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
                rating100: try c.decodeIfPresent(Int64.self, forKey: .rating100)
            )
        case "ambiguous_multi_work":
            self = .ambiguousMultiWork(
                fileId: try c.decode(String.self, forKey: .fileId),
                candidates: try c.decodeIfPresent([WorkBindingCandidate].self, forKey: .candidates) ?? [],
                chosenWorkId: try c.decodeIfPresent(String.self, forKey: .chosenWorkId)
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
        case let .singleWork(workId, workTitle, rating100):
            try c.encode("single_work", forKey: .kind)
            try c.encode(workId, forKey: .workId)
            try c.encode(workTitle, forKey: .workTitle)
            try c.encodeIfPresent(rating100, forKey: .rating100)
        case let .ambiguousMultiWork(fileId, candidates, chosenWorkId):
            try c.encode("ambiguous_multi_work", forKey: .kind)
            try c.encode(fileId, forKey: .fileId)
            try c.encode(candidates, forKey: .candidates)
            try c.encodeIfPresent(chosenWorkId, forKey: .chosenWorkId)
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
        case let .singleWork(workId, _, _): return workId
        case let .ambiguousMultiWork(_, _, chosenWorkId): return chosenWorkId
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

struct InspectorSnapshot: Sendable, Codable, Equatable, Hashable {
    let generation: UInt64
    let phase: InspectorPhase
    let target: InspectorTarget?
    let detail: InspectorDetail?
    let canPreview: Bool
    let canRate: Bool
    let ratingDisabledReason: String?

    enum CodingKeys: String, CodingKey {
        case generation, phase, target, detail
        case canPreview = "can_preview"
        case canRate = "can_rate"
        case ratingDisabledReason = "rating_disabled_reason"
    }

    init(
        generation: UInt64 = 0,
        phase: InspectorPhase = .empty,
        target: InspectorTarget? = nil,
        detail: InspectorDetail? = nil,
        canPreview: Bool = false,
        canRate: Bool = false,
        ratingDisabledReason: String? = "no_selection"
    ) {
        self.generation = generation
        self.phase = phase
        self.target = target
        self.detail = detail
        self.canPreview = canPreview
        self.canRate = canRate
        self.ratingDisabledReason = ratingDisabledReason
    }
}

enum InspectorIntent: Sendable, Encodable, Equatable {
    case select(target: InspectorTarget)
    case clear
    case selectDisambiguatedWork(workId: String)
    case prepareWriteAction(actionKey: String, params: JSONValue)
    case workRatingUpdated(workId: String, newRating100: Int64?, newVersion: ItemVersion?)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, target, params
        case workId = "work_id"
        case actionKey = "action_key"
        case newRating100 = "new_rating100"
        case newVersion = "new_version"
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
        case .close:
            try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - ActionCenter & Rating Models

enum ActionCategory: String, Sendable, Codable, Equatable, Hashable {
    case readNav = "read_nav"
    case workWrite = "work_write"
    case configManage = "config_manage"
    case taskControl = "task_control"
}

enum WorkRatingInput: Sendable, Codable, Equatable, Hashable {
    case stars(UInt8)
    case clear
    case exact(Int64)

    enum CodingKeys: String, CodingKey { case kind, stars, rating100 }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let kind = try c.decode(String.self, forKey: .kind)
        switch kind {
        case "stars": self = .stars(try c.decode(UInt8.self, forKey: .stars))
        case "clear": self = .clear
        case "exact": self = .exact(try c.decode(Int64.self, forKey: .rating100))
        default: throw DecodingError.dataCorruptedError(forKey: .kind, in: c, debugDescription: "Unknown WorkRatingInput \(kind)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .stars(s): try c.encode("stars", forKey: .kind); try c.encode(s, forKey: .stars)
        case .clear: try c.encode("clear", forKey: .kind)
        case let .exact(r): try c.encode("exact", forKey: .kind); try c.encode(r, forKey: .rating100)
        }
    }
}

struct UndoToken: Sendable, Codable, Equatable, Hashable {
    let workId: String
    let restoreRating100: Int64?
    let confirmedVersion: ItemVersion
    let originalCommandId: String
    let retainPlayback: Bool

    enum CodingKeys: String, CodingKey {
        case workId = "work_id"
        case restoreRating100 = "restore_rating100"
        case confirmedVersion = "confirmed_version"
        case originalCommandId = "original_command_id"
        case retainPlayback = "retain_playback"
    }
}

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

// MARK: - Media Stage Models

struct MediaOpenTarget: Sendable, Codable, Equatable, Hashable {
    let sessionId: String
    let queryGeneration: UInt64
    let rowId: String
    let title: String
    let workId: String?
    let artifactId: String?
    let bindingId: String?
    let fileId: String
    let expectedHash: String
    let expectedSize: UInt64
    let aliasOccurrence: String?
    let mediaKind: MediaItemKind

    enum CodingKeys: String, CodingKey {
        case sessionId = "session_id"
        case queryGeneration = "query_generation"
        case rowId = "row_id"
        case title
        case workId = "work_id"
        case artifactId = "artifact_id"
        case bindingId = "binding_id"
        case fileId = "file_id"
        case expectedHash = "expected_hash"
        case expectedSize = "expected_size"
        case aliasOccurrence = "alias_occurrence"
        case mediaKind = "media_kind"
    }

    var asPaneBinding: MediaPaneBinding {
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

enum MediaStageErrorKind: String, Sendable, Codable, Equatable, Hashable {
    case versionChanged = "version_changed"
    case notFound = "not_found"
    case permissionDenied = "permission_denied"
    case unavailable
    case unsupported
}

struct MediaStageError: Sendable, Codable, Equatable, Hashable {
    let kind: MediaStageErrorKind
    let message: String
    let errorId: String?
    let canRetryInPlace: Bool

    enum CodingKeys: String, CodingKey {
        case kind, message
        case errorId = "error_id"
        case canRetryInPlace = "can_retry_in_place"
    }
}

enum PlaybackIntent: String, Sendable, Codable, Equatable, Hashable {
    case paused
    case playing
}

enum PlaybackState: Sendable, Codable, Equatable, Hashable {
    case paused
    case playing
    case seeking(targetMs: UInt64)
    case error(MediaStageError)

    enum CodingKeys: String, CodingKey {
        case state, error
        case targetMs = "target_ms"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let state = try c.decode(String.self, forKey: .state)
        switch state {
        case "paused": self = .paused
        case "playing": self = .playing
        case "seeking": self = .seeking(targetMs: try c.decode(UInt64.self, forKey: .targetMs))
        case "error": self = .error(try c.decode(MediaStageError.self, forKey: .error))
        default: throw DecodingError.dataCorruptedError(forKey: .state, in: c, debugDescription: "Unknown PlaybackState \(state)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .paused: try c.encode("paused", forKey: .state)
        case .playing: try c.encode("playing", forKey: .state)
        case let .seeking(ms): try c.encode("seeking", forKey: .state); try c.encode(ms, forKey: .targetMs)
        case let .error(err): try c.encode("error", forKey: .state); try c.encode(err, forKey: .error)
        }
    }
}

enum BoundaryNotice: String, Sendable, Codable, Equatable, Hashable {
    case startOfSequence = "start_of_sequence"
    case endOfSequence = "end_of_sequence"
}

struct MediaStageCloseReport: Sendable, Codable, Equatable, Hashable {
    let paneId: String
    let readErrors: [UiError]
    let backendErrors: [UiError]
    let cleanupErrors: [UiError]
    let coalescedCloseRequests: UInt32

    enum CodingKeys: String, CodingKey {
        case paneId = "pane_id"
        case readErrors = "read_errors"
        case backendErrors = "backend_errors"
        case cleanupErrors = "cleanup_errors"
        case coalescedCloseRequests = "coalesced_close_requests"
    }

    init(
        paneId: String,
        readErrors: [UiError] = [],
        backendErrors: [UiError] = [],
        cleanupErrors: [UiError] = [],
        coalescedCloseRequests: UInt32 = 0
    ) {
        self.paneId = paneId
        self.readErrors = readErrors
        self.backendErrors = backendErrors
        self.cleanupErrors = cleanupErrors
        self.coalescedCloseRequests = coalescedCloseRequests
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        paneId = try c.decode(String.self, forKey: .paneId)
        readErrors = try c.decodeIfPresent([UiError].self, forKey: .readErrors) ?? []
        backendErrors = try c.decodeIfPresent([UiError].self, forKey: .backendErrors) ?? []
        cleanupErrors = try c.decodeIfPresent([UiError].self, forKey: .cleanupErrors) ?? []
        coalescedCloseRequests = try c.decodeIfPresent(UInt32.self, forKey: .coalescedCloseRequests) ?? 0
    }
}

enum MediaStageClosePhase: Sendable, Codable, Equatable, Hashable {
    case idle
    case drainingReads
    case stoppingAudio
    case releasingSurfaces
    case awaitingBackendAck
    case awaitingRustClose
    case closed(report: MediaStageCloseReport)

    enum CodingKeys: String, CodingKey { case phase, report }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let phase = try c.decode(String.self, forKey: .phase)
        switch phase {
        case "idle": self = .idle
        case "draining_reads": self = .drainingReads
        case "stopping_audio": self = .stoppingAudio
        case "releasing_surfaces": self = .releasingSurfaces
        case "awaiting_backend_ack": self = .awaitingBackendAck
        case "awaiting_rust_close": self = .awaitingRustClose
        case "closed": self = .closed(report: try c.decode(MediaStageCloseReport.self, forKey: .report))
        default: throw DecodingError.dataCorruptedError(forKey: .phase, in: c, debugDescription: "Unknown MediaStageClosePhase \(phase)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .idle: try c.encode("idle", forKey: .phase)
        case .drainingReads: try c.encode("draining_reads", forKey: .phase)
        case .stoppingAudio: try c.encode("stopping_audio", forKey: .phase)
        case .releasingSurfaces: try c.encode("releasing_surfaces", forKey: .phase)
        case .awaitingBackendAck: try c.encode("awaiting_backend_ack", forKey: .phase)
        case .awaitingRustClose: try c.encode("awaiting_rust_close", forKey: .phase)
        case let .closed(report): try c.encode("closed", forKey: .phase); try c.encode(report, forKey: .report)
        }
    }
}

enum MediaStageWork: Sendable, Codable, Equatable, Hashable {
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
        case kind, target, playing, volume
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
        case "stop_audio":
            self = .stopAudio(paneId: paneId, mediaGeneration: try c.decodeIfPresent(UInt64.self, forKey: .mediaGeneration))
        case "open_media":
            self = .openMedia(
                paneId: paneId,
                mediaGeneration: try c.decode(UInt64.self, forKey: .mediaGeneration),
                target: try c.decode(MediaOpenTarget.self, forKey: .target),
                autoPlay: try c.decode(Bool.self, forKey: .autoPlay)
            )
        case "set_playback":
            self = .setPlayback(
                paneId: paneId,
                mediaGeneration: try c.decode(UInt64.self, forKey: .mediaGeneration),
                playing: try c.decode(Bool.self, forKey: .playing)
            )
        case "seek_media":
            self = .seekMedia(
                paneId: paneId,
                mediaGeneration: try c.decode(UInt64.self, forKey: .mediaGeneration),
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
        case let .stopAudio(paneId, gen):
            try c.encode("stop_audio", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try c.encodeIfPresent(gen, forKey: .mediaGeneration)
        case let .openMedia(paneId, gen, target, autoPlay):
            try c.encode("open_media", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(gen, forKey: .mediaGeneration)
            try c.encode(target, forKey: .target)
            try c.encode(autoPlay, forKey: .autoPlay)
        case let .setPlayback(paneId, gen, playing):
            try c.encode("set_playback", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(gen, forKey: .mediaGeneration)
            try c.encode(playing, forKey: .playing)
        case let .seekMedia(paneId, gen, targetMs):
            try c.encode("seek_media", forKey: .kind)
            try c.encode(paneId, forKey: .paneId)
            try c.encode(gen, forKey: .mediaGeneration)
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

struct PendingMediaStageWork: Sendable, Codable, Equatable, Hashable {
    let taskId: UInt64
    let work: MediaStageWork

    enum CodingKeys: String, CodingKey {
        case taskId = "task_id"
        case work
    }
}

enum MediaStageReply: Sendable, Encodable, Equatable {
    case audioStopped(error: UiError? = nil)
    case surfacesReleased(error: UiError? = nil)
    case backendClosed(error: UiError? = nil)

    enum CodingKeys: String, CodingKey { case kind, error }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .audioStopped(error):
            try c.encode("audio_stopped", forKey: .kind)
            try c.encode(error, forKey: .error)
        case let .surfacesReleased(error):
            try c.encode("surfaces_released", forKey: .kind)
            try c.encode(error, forKey: .error)
        case let .backendClosed(error):
            try c.encode("backend_closed", forKey: .kind)
            try c.encode(error, forKey: .error)
        }
    }
}

struct MediaStageSnapshot: Sendable, Codable, Equatable, Hashable {
    let paneId: String
    let mediaGeneration: UInt64
    let currentTarget: MediaOpenTarget?
    let groupIndex: Int?
    let memberIndex: Int?
    let playbackState: PlaybackState
    let playbackIntent: PlaybackIntent
    let positionMs: UInt64
    let durationMs: UInt64?
    let volume: Float
    let userMuted: Bool
    let lastRenderedFrameGeneration: UInt64?
    let boundaryNotice: BoundaryNotice?
    let closePhase: MediaStageClosePhase
    let activeMediaGeneration: UInt64?
    let pendingWork: [PendingMediaStageWork]

    enum CodingKeys: String, CodingKey {
        case paneId = "pane_id"
        case mediaGeneration = "media_generation"
        case currentTarget = "current_target"
        case groupIndex = "group_index"
        case memberIndex = "member_index"
        case playbackState = "playback_state"
        case playbackIntent = "playback_intent"
        case positionMs = "position_ms"
        case durationMs = "duration_ms"
        case volume
        case userMuted = "user_muted"
        case lastRenderedFrameGeneration = "last_rendered_frame_generation"
        case boundaryNotice = "boundary_notice"
        case closePhase = "close_phase"
        case activeMediaGeneration = "active_media_generation"
        case pendingWork = "pending_work"
    }

    init(
        paneId: String,
        mediaGeneration: UInt64 = 0,
        currentTarget: MediaOpenTarget? = nil,
        groupIndex: Int? = nil,
        memberIndex: Int? = nil,
        playbackState: PlaybackState = .paused,
        playbackIntent: PlaybackIntent = .paused,
        positionMs: UInt64 = 0,
        durationMs: UInt64? = nil,
        volume: Float = 1.0,
        userMuted: Bool = false,
        lastRenderedFrameGeneration: UInt64? = nil,
        boundaryNotice: BoundaryNotice? = nil,
        closePhase: MediaStageClosePhase = .idle,
        activeMediaGeneration: UInt64? = nil,
        pendingWork: [PendingMediaStageWork] = []
    ) {
        self.paneId = paneId
        self.mediaGeneration = mediaGeneration
        self.currentTarget = currentTarget
        self.groupIndex = groupIndex
        self.memberIndex = memberIndex
        self.playbackState = playbackState
        self.playbackIntent = playbackIntent
        self.positionMs = positionMs
        self.durationMs = durationMs
        self.volume = volume
        self.userMuted = userMuted
        self.lastRenderedFrameGeneration = lastRenderedFrameGeneration
        self.boundaryNotice = boundaryNotice
        self.closePhase = closePhase
        self.activeMediaGeneration = activeMediaGeneration
        self.pendingWork = pendingWork
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        paneId = try c.decode(String.self, forKey: .paneId)
        mediaGeneration = try c.decode(UInt64.self, forKey: .mediaGeneration)
        currentTarget = try c.decodeIfPresent(MediaOpenTarget.self, forKey: .currentTarget)
        groupIndex = try c.decodeIfPresent(Int.self, forKey: .groupIndex)
        memberIndex = try c.decodeIfPresent(Int.self, forKey: .memberIndex)
        playbackState = try c.decode(PlaybackState.self, forKey: .playbackState)
        playbackIntent = try c.decode(PlaybackIntent.self, forKey: .playbackIntent)
        positionMs = try c.decodeIfPresent(UInt64.self, forKey: .positionMs) ?? 0
        durationMs = try c.decodeIfPresent(UInt64.self, forKey: .durationMs)
        volume = try c.decodeIfPresent(Float.self, forKey: .volume) ?? 1.0
        userMuted = try c.decodeIfPresent(Bool.self, forKey: .userMuted) ?? false
        lastRenderedFrameGeneration = try c.decodeIfPresent(UInt64.self, forKey: .lastRenderedFrameGeneration)
        boundaryNotice = try c.decodeIfPresent(BoundaryNotice.self, forKey: .boundaryNotice)
        closePhase = try c.decode(MediaStageClosePhase.self, forKey: .closePhase)
        activeMediaGeneration = try c.decodeIfPresent(UInt64.self, forKey: .activeMediaGeneration)
        pendingWork = try c.decodeIfPresent([PendingMediaStageWork].self, forKey: .pendingWork) ?? []
    }
}

enum MediaStageIntent: Sendable, Encodable, Equatable {
    case openSequence(sequence: MediaSequence, groupIndex: Int, memberIndex: Int)
    case openTarget(target: MediaOpenTarget)
    case updateSequence(sequence: MediaSequence)
    case navigatePrevWork
    case navigateNextWork
    case navigatePrevItem
    case navigateNextItem
    case play
    case pause
    case togglePlayPause
    case seek(targetMs: UInt64)
    case setVolume(volume: Float)
    case setUserMuted(muted: Bool)
    case retryCurrent
    case observeFrame(mediaGeneration: UInt64, positionMs: UInt64)
    case observePosition(mediaGeneration: UInt64, positionMs: UInt64, durationMs: UInt64?)
    case observeError(mediaGeneration: UInt64, error: MediaStageError)
    case close

    enum CodingKeys: String, CodingKey {
        case kind, sequence, target, volume, muted, error
        case groupIndex = "group_index"
        case memberIndex = "member_index"
        case targetMs = "target_ms"
        case mediaGeneration = "media_generation"
        case positionMs = "position_ms"
        case durationMs = "duration_ms"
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
        case let .updateSequence(sequence):
            try c.encode("update_sequence", forKey: .kind)
            try c.encode(sequence, forKey: .sequence)
        case .navigatePrevWork: try c.encode("navigate_prev_work", forKey: .kind)
        case .navigateNextWork: try c.encode("navigate_next_work", forKey: .kind)
        case .navigatePrevItem: try c.encode("navigate_prev_item", forKey: .kind)
        case .navigateNextItem: try c.encode("navigate_next_item", forKey: .kind)
        case .play: try c.encode("play", forKey: .kind)
        case .pause: try c.encode("pause", forKey: .kind)
        case .togglePlayPause: try c.encode("toggle_play_pause", forKey: .kind)
        case let .seek(targetMs):
            try c.encode("seek", forKey: .kind)
            try c.encode(targetMs, forKey: .targetMs)
        case let .setVolume(volume):
            try c.encode("set_volume", forKey: .kind)
            try c.encode(volume, forKey: .volume)
        case let .setUserMuted(muted):
            try c.encode("set_user_muted", forKey: .kind)
            try c.encode(muted, forKey: .muted)
        case .retryCurrent: try c.encode("retry_current", forKey: .kind)
        case let .observeFrame(gen, pos):
            try c.encode("observe_frame", forKey: .kind)
            try c.encode(gen, forKey: .mediaGeneration)
            try c.encode(pos, forKey: .positionMs)
        case let .observePosition(gen, pos, dur):
            try c.encode("observe_position", forKey: .kind)
            try c.encode(gen, forKey: .mediaGeneration)
            try c.encode(pos, forKey: .positionMs)
            try c.encode(dur, forKey: .durationMs)
        case let .observeError(gen, err):
            try c.encode("observe_error", forKey: .kind)
            try c.encode(gen, forKey: .mediaGeneration)
            try c.encode(err, forKey: .error)
        case .close: try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - Thumbnail Window Models

enum ThumbnailDerivationKind: String, Sendable, Codable, Equatable, Hashable {
    case imagePreview = "image_preview"
    case videoPoster = "video_poster"
    case comicCover = "comic_cover"
}

enum ThumbnailPixelTier: String, Sendable, Codable, Equatable, Hashable {
    case small
    case medium
    case large
}

struct ThumbnailKey: Sendable, Codable, Equatable, Hashable {
    let fileHash: String
    let derivationKind: ThumbnailDerivationKind
    let pixelTier: ThumbnailPixelTier

    enum CodingKeys: String, CodingKey {
        case fileHash = "file_hash"
        case derivationKind = "derivation_kind"
        case pixelTier = "pixel_tier"
    }
}

struct ThumbnailRequest: Sendable, Codable, Equatable, Hashable {
    let key: ThumbnailKey
    let fileId: String
    let expectedSize: UInt64

    enum CodingKeys: String, CodingKey {
        case key
        case fileId = "file_id"
        case expectedSize = "expected_size"
    }
}

enum ThumbnailPriority: String, Sendable, Codable, Equatable, Hashable {
    case visible
    case prefetch
}

struct ResourceBudget: Sendable, Codable, Equatable, Hashable {
    let maxActivePlayers: Int
    let maxConcurrentDecodes: Int
    let maxVisibleOutputLeases: Int
    let maxDecodedPixelBytes: UInt64
    let maxCacheBytes: UInt64
    let cacheLowWatermarkBytes: UInt64

    enum CodingKeys: String, CodingKey {
        case maxActivePlayers = "max_active_players"
        case maxConcurrentDecodes = "max_concurrent_decodes"
        case maxVisibleOutputLeases = "max_visible_output_leases"
        case maxDecodedPixelBytes = "max_decoded_pixel_bytes"
        case maxCacheBytes = "max_cache_bytes"
        case cacheLowWatermarkBytes = "cache_low_watermark_bytes"
    }
}

struct OutputLease: Sendable, Codable, Equatable, Hashable {
    let leaseId: String
    let key: ThumbnailKey
    let decodedBytes: UInt64
    let generation: UInt64

    enum CodingKeys: String, CodingKey {
        case leaseId = "lease_id"
        case key
        case decodedBytes = "decoded_bytes"
        case generation
    }
}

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
                generation: try c.decode(UInt64.self, forKey: .generation),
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
            try c.encode(generation, forKey: .generation)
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

struct PendingThumbnailWork: Sendable, Codable, Equatable, Hashable {
    let taskId: UInt64
    let work: ThumbnailWork

    enum CodingKeys: String, CodingKey {
        case taskId = "task_id"
        case work
    }
}

struct ThumbnailWindowSnapshot: Sendable, Codable, Equatable, Hashable {
    let viewportId: String
    let generation: UInt64
    let budget: ResourceBudget
    let activePlayers: Int
    let visibleKeys: [ThumbnailKey]
    let prefetchKeys: [ThumbnailKey]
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
        generation = try c.decode(UInt64.self, forKey: .generation)
        budget = try c.decode(ResourceBudget.self, forKey: .budget)
        activePlayers = try c.decodeIfPresent(Int.self, forKey: .activePlayers) ?? 0
        visibleKeys = try c.decodeIfPresent([ThumbnailKey].self, forKey: .visibleKeys) ?? []
        prefetchKeys = try c.decodeIfPresent([ThumbnailKey].self, forKey: .prefetchKeys) ?? []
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
}

enum ThumbnailIntent: Sendable, Encodable, Equatable {
    case setViewport(viewportId: String, generation: UInt64, visible: [ThumbnailRequest], prefetch: [ThumbnailRequest])
    case setActivePlayers(activePlayers: Int)
    case applyBudgetPressure
    case invalidateHashes(fileHashes: [String])
    case retryFailed
    case close

    enum CodingKeys: String, CodingKey {
        case kind, generation, visible, prefetch
        case viewportId = "viewport_id"
        case activePlayers = "active_players"
        case fileHashes = "file_hashes"
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .setViewport(viewportId, generation, visible, prefetch):
            try c.encode("set_viewport", forKey: .kind)
            try c.encode(viewportId, forKey: .viewportId)
            try c.encode(generation, forKey: .generation)
            try c.encode(visible, forKey: .visible)
            try c.encode(prefetch, forKey: .prefetch)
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

enum ConnectionPhase: String, Sendable, Codable, Equatable, Hashable {
    case connecting
    case connected
    case reconnecting
    case offline
    case daemonUnavailable = "daemon_unavailable"
    case unauthorized
}

struct Capabilities: Sendable, Codable, Equatable, Hashable {
    let localLibrary: Bool
    let localManagement: Bool
    let remoteMedia: Bool
    let remoteManagement: Bool
    let searchReady: Bool

    enum CodingKeys: String, CodingKey {
        case localLibrary = "local_library"
        case localManagement = "local_management"
        case remoteMedia = "remote_media"
        case remoteManagement = "remote_management"
        case searchReady = "search_ready"
    }

    static let none = Capabilities(
        localLibrary: false,
        localManagement: false,
        remoteMedia: false,
        remoteManagement: false,
        searchReady: false
    )
}

enum SyncCommitState: Sendable, Codable, Equatable, Hashable {
    case localSaved(localVersion: ItemVersion)
    case pendingSync(localVersion: ItemVersion)
    case remoteConfirmed(localVersion: ItemVersion, confirmedWatermark: String)
    case conflict(localVersion: ItemVersion, remoteVersion: ItemVersion?, reason: String)

    enum CodingKeys: String, CodingKey {
        case state, reason
        case localVersion = "local_version"
        case confirmedWatermark = "confirmed_watermark"
        case remoteVersion = "remote_version"
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let state = try c.decode(String.self, forKey: .state)
        let local = try c.decode(ItemVersion.self, forKey: .localVersion)
        switch state {
        case "local_saved": self = .localSaved(localVersion: local)
        case "pending_sync": self = .pendingSync(localVersion: local)
        case "remote_confirmed":
            self = .remoteConfirmed(
                localVersion: local,
                confirmedWatermark: try c.decode(String.self, forKey: .confirmedWatermark)
            )
        case "conflict":
            self = .conflict(
                localVersion: local,
                remoteVersion: try c.decodeIfPresent(ItemVersion.self, forKey: .remoteVersion),
                reason: try c.decode(String.self, forKey: .reason)
            )
        default: throw DecodingError.dataCorruptedError(forKey: .state, in: c, debugDescription: "Unknown SyncCommitState \(state)")
        }
    }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case let .localSaved(local):
            try c.encode("local_saved", forKey: .state)
            try c.encode(local, forKey: .localVersion)
        case let .pendingSync(local):
            try c.encode("pending_sync", forKey: .state)
            try c.encode(local, forKey: .localVersion)
        case let .remoteConfirmed(local, watermark):
            try c.encode("remote_confirmed", forKey: .state)
            try c.encode(local, forKey: .localVersion)
            try c.encode(watermark, forKey: .confirmedWatermark)
        case let .conflict(local, remote, reason):
            try c.encode("conflict", forKey: .state)
            try c.encode(local, forKey: .localVersion)
            try c.encodeIfPresent(remote, forKey: .remoteVersion)
            try c.encode(reason, forKey: .reason)
        }
    }
}

struct SyncCommitRecord: Sendable, Codable, Equatable, Hashable {
    let commitId: String
    let state: SyncCommitState
    let updatedAtMs: UInt64

    enum CodingKeys: String, CodingKey {
        case commitId = "commit_id"
        case state
        case updatedAtMs = "updated_at_ms"
    }
}

struct ConnectionSnapshot: Sendable, Codable, Equatable, Hashable {
    let nodeId: String
    let workspaceId: String
    let routeGeneration: UInt64
    let phase: ConnectionPhase
    let capabilities: Capabilities
    let remoteConfirmedWatermark: String?
    let syncCommits: [String: SyncCommitRecord]
    let reconcilingCommands: [String]
    let lastError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case routeGeneration = "route_generation"
        case phase, capabilities
        case remoteConfirmedWatermark = "remote_confirmed_watermark"
        case syncCommits = "sync_commits"
        case reconcilingCommands = "reconciling_commands"
        case lastError = "last_error"
        case closed
    }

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
        self.nodeId = nodeId
        self.workspaceId = workspaceId
        self.routeGeneration = routeGeneration
        self.phase = phase
        self.capabilities = capabilities
        self.remoteConfirmedWatermark = remoteConfirmedWatermark
        self.syncCommits = syncCommits
        self.reconcilingCommands = reconcilingCommands
        self.lastError = lastError
        self.closed = closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        routeGeneration = try c.decode(UInt64.self, forKey: .routeGeneration)
        phase = try c.decode(ConnectionPhase.self, forKey: .phase)
        capabilities = try c.decode(Capabilities.self, forKey: .capabilities)
        remoteConfirmedWatermark = try c.decodeIfPresent(String.self, forKey: .remoteConfirmedWatermark)
        syncCommits = try c.decodeIfPresent([String: SyncCommitRecord].self, forKey: .syncCommits) ?? [:]
        reconcilingCommands = try c.decodeIfPresent([String].self, forKey: .reconcilingCommands) ?? []
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }

    var badgeText: String {
        switch phase {
        case .unauthorized: return "Unauthorized"
        case .offline: return "Offline"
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

enum ConnectionIntent: Sendable, Encodable, Equatable {
    case connect
    case beginReconnect
    case disconnect(reason: String)
    case revokeAuthorization(reason: String)
    case close

    enum CodingKeys: String, CodingKey { case kind, reason }

    func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: CodingKeys.self)
        switch self {
        case .connect: try c.encode("connect", forKey: .kind)
        case .beginReconnect: try c.encode("begin_reconnect", forKey: .kind)
        case let .disconnect(reason): try c.encode("disconnect", forKey: .kind); try c.encode(reason, forKey: .reason)
        case let .revokeAuthorization(reason): try c.encode("revoke_authorization", forKey: .kind); try c.encode(reason, forKey: .reason)
        case .close: try c.encode("close", forKey: .kind)
        }
    }
}

// MARK: - Management Models (Ready for Wave 3B)

enum ManagementSection: String, Sendable, Codable, Equatable, Hashable {
    case subscriptions
    case routes
    case jobs
}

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
}

struct RouteOpsSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let catalog: JSONValue
    let providerOverrides: [String: RouteChoiceValue]
    let frozenRunRoutes: [String: RouteChoiceValue]
    let refreshingSubscriptions: [String]
    let loading: Bool
    let lastError: UiError?
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case catalog
        case providerOverrides = "provider_overrides"
        case frozenRunRoutes = "frozen_run_routes"
        case refreshingSubscriptions = "refreshing_subscriptions"
        case loading
        case lastError = "last_error"
        case closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        catalog = try c.decode(JSONValue.self, forKey: .catalog)
        providerOverrides = try c.decodeIfPresent([String: RouteChoiceValue].self, forKey: .providerOverrides) ?? [:]
        frozenRunRoutes = try c.decodeIfPresent([String: RouteChoiceValue].self, forKey: .frozenRunRoutes) ?? [:]
        refreshingSubscriptions = try c.decodeIfPresent([String].self, forKey: .refreshingSubscriptions) ?? []
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

struct SubscriptionOpsSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    let groups: [JSONValue]
    let paidSyncPreview: JSONValue?
    let lastPaidSyncReceipt: JSONValue?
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

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        groups = try c.decodeIfPresent([JSONValue].self, forKey: .groups) ?? []
        paidSyncPreview = try c.decodeIfPresent(JSONValue.self, forKey: .paidSyncPreview)
        lastPaidSyncReceipt = try c.decodeIfPresent(JSONValue.self, forKey: .lastPaidSyncReceipt)
        inFlightPaidSyncApplies = try c.decodeIfPresent([String].self, forKey: .inFlightPaidSyncApplies) ?? []
        loadingGroups = try c.decodeIfPresent(Bool.self, forKey: .loadingGroups) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

struct ActivitySnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    let jobs: [JSONValue]
    let nextCursor: String?
    let hasMore: Bool
    let badge: JobsBadge
    let activeObservationCounts: [String: Int]
    let viewThisBatch: JSONValue?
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
        case viewThisBatch = "view_this_batch"
        case loading
        case lastError = "last_error"
        case closed
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        nodeId = try c.decode(String.self, forKey: .nodeId)
        workspaceId = try c.decode(String.self, forKey: .workspaceId)
        jobs = try c.decodeIfPresent([JSONValue].self, forKey: .jobs) ?? []
        nextCursor = try c.decodeIfPresent(String.self, forKey: .nextCursor)
        hasMore = try c.decodeIfPresent(Bool.self, forKey: .hasMore) ?? false
        badge = try c.decodeIfPresent(JobsBadge.self, forKey: .badge) ?? .init()
        activeObservationCounts = try c.decodeIfPresent([String: Int].self, forKey: .activeObservationCounts) ?? [:]
        viewThisBatch = try c.decodeIfPresent(JSONValue.self, forKey: .viewThisBatch)
        loading = try c.decodeIfPresent(Bool.self, forKey: .loading) ?? false
        lastError = try c.decodeIfPresent(UiError.self, forKey: .lastError)
        closed = try c.decodeIfPresent(Bool.self, forKey: .closed) ?? false
    }
}

struct ManagementSnapshot: Sendable, Codable, Equatable {
    let nodeId: String
    let workspaceId: String
    let subscriptions: SubscriptionOpsSnapshot
    let routes: RouteOpsSnapshot
    let activity: ActivitySnapshot
    let closed: Bool

    enum CodingKeys: String, CodingKey {
        case nodeId = "node_id"
        case workspaceId = "workspace_id"
        case subscriptions, routes, activity, closed
    }
}
