//! Rust single-source UI JSON Schema IR and deterministic Swift (`Codable`) +
//! TypeScript (`@trove/panels`) code generator with live serde-parity & CI drift checks.
//!
//! Native UniFFI high-frequency and resource-boundary types (`UiRowFrame`, `UiRowBatch`,
//! `UiRowRun`, `UiDiagnostics`, `UiTaskRef`, `UiWorkState`, `UiWorkResult`,
//! `UiStoragePort`, `UiManagementTransportCallback`,
//! `TroveUiCoordinatorHandle`, `TroveUiCommandJournal`, `TroveUiPortableManagement`,
//! media byte streams) are intentionally kept as native UniFFI `Record` / `Object` /
//! foreign-callback types and are NEVER routed through JSON.

use std::fmt::Write as _;

/// High-frequency and strict resource-boundary UniFFI types excluded from JSON schemas.
pub const NATIVE_UNIFFI_BOUNDARY_TYPES: &[&str] = &[
    "UiRowFrame",
    "UiRowBatch",
    "UiRowRun",
    "UiDiagnostics",
    "UiMetric",
    "UiSnapshotEnvelope",
    "UiDispatchDecision",
    "UiFactEvent",
    "UiCloseReport",
    "UiTaskRef",
    "UiWorkDisposition",
    "UiWorkState",
    "UiWorkResult",
    "UiStoragePort",
    "UiManagementTransportCallback",
    "TroveUiCoordinatorHandle",
    "TroveUiCommandJournal",
    "TroveUiPortableManagement",
    "TroveLibraryMedia",
    "MediaReadCancellation",
];

/// Relative path (from `trove` repo root) of the generated Swift models file.
pub const SWIFT_OUTPUT_REL_PATH: &str = "apps/apple/Sources/UI/GeneratedModels.swift";
/// Relative path (from `trove` repo root) of the generated TypeScript types file.
pub const TS_OUTPUT_REL_PATH: &str = "packages/panels/src/generated-types.ts";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeRef {
    Bool,
    I32,
    I64,
    U8,
    U32,
    U64,
    F32,
    F64,
    String,
    /// Lossless decimal string encoding of a Rust `u64` peer ID.
    PeerIdString,
    /// Lossless canonical decimal string encoding of a Rust `u64` (`^(0|[1-9][0-9]*)$`, `0..=u64::MAX`).
    U64String,
    /// Opaque dynamic JSON payload (`serde_json::Value`).
    JsonValue,
    Named(&'static str),
    Option(Box<TypeRef>),
    Vec(Box<TypeRef>),
    Map(Box<TypeRef>),
}

impl TypeRef {
    fn opt(inner: TypeRef) -> Self {
        Self::Option(Box::new(inner))
    }

    fn vec(inner: TypeRef) -> Self {
        Self::Vec(Box::new(inner))
    }

    fn map(value: TypeRef) -> Self {
        Self::Map(Box::new(value))
    }

    fn uses_u64_string(&self) -> bool {
        match self {
            Self::U64String => true,
            Self::Option(inner) | Self::Vec(inner) | Self::Map(inner) => inner.uses_u64_string(),
            _ => false,
        }
    }

    fn swift(&self) -> String {
        match self {
            Self::Bool => "Bool".into(),
            Self::I32 => "Int32".into(),
            Self::I64 => "Int64".into(),
            Self::U8 => "UInt8".into(),
            Self::U32 => "UInt32".into(),
            Self::U64 | Self::U64String => "UInt64".into(),
            Self::F32 => "Float".into(),
            Self::F64 => "Double".into(),
            Self::String | Self::PeerIdString => "String".into(),
            Self::JsonValue => "JSONValue".into(),
            Self::Named(n) => (*n).into(),
            Self::Option(inner) => format!("{}?", inner.swift()),
            Self::Vec(inner) => format!("[{}]", inner.swift()),
            Self::Map(value) => format!("[String: {}]", value.swift()),
        }
    }

    fn swift_default_expr(&self) -> Option<&'static str> {
        match self {
            Self::Bool => Some("false"),
            Self::I32 | Self::I64 | Self::U8 | Self::U32 | Self::U64 | Self::U64String => Some("0"),
            Self::F32 | Self::F64 => Some("0.0"),
            Self::String | Self::PeerIdString => Some("\"\""),
            Self::Option(_) => Some("nil"),
            Self::Vec(_) => Some("[]"),
            Self::Map(_) => Some("[:]"),
            Self::JsonValue => Some(".null"),
            Self::Named(_) => None,
        }
    }

    fn ts(&self) -> String {
        match self {
            Self::Bool => "boolean".into(),
            Self::I32 | Self::I64 | Self::U8 | Self::U32 | Self::U64 | Self::F32 | Self::F64 => {
                "number".into()
            }
            Self::String => "string".into(),
            Self::PeerIdString => "PeerIdString".into(),
            Self::U64String => "U64String".into(),
            Self::JsonValue => "unknown".into(),
            Self::Named(n) => (*n).into(),
            Self::Option(inner) => format!("{} | null", inner.ts()),
            Self::Vec(inner) => format!("readonly ({})[]", inner.ts()),
            Self::Map(value) => format!("Readonly<Record<string, {}>>", value.ts()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldDef {
    pub json_name: &'static str,
    pub ty: TypeRef,
    pub optional_in_json: bool,
    pub swift_default: Option<&'static str>,
}

impl FieldDef {
    fn req(json_name: &'static str, ty: TypeRef) -> Self {
        Self {
            json_name,
            ty,
            optional_in_json: false,
            swift_default: None,
        }
    }

    fn opt(json_name: &'static str, ty: TypeRef) -> Self {
        Self {
            json_name,
            ty: TypeRef::opt(ty),
            optional_in_json: true,
            swift_default: Some("nil"),
        }
    }

    fn opt_default(json_name: &'static str, ty: TypeRef) -> Self {
        let default = ty.swift_default_expr();
        Self {
            json_name,
            ty,
            optional_in_json: true,
            swift_default: default,
        }
    }

    fn opt_default_expr(json_name: &'static str, ty: TypeRef, expr: &'static str) -> Self {
        Self {
            json_name,
            ty,
            optional_in_json: true,
            swift_default: Some(expr),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringEnumDef {
    pub name: &'static str,
    pub doc: &'static str,
    pub values: &'static [&'static str],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StructDef {
    pub name: &'static str,
    pub doc: &'static str,
    pub fields: Vec<FieldDef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaggedVariantDef {
    pub tag_value: &'static str,
    pub fields: Vec<FieldDef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaggedEnumDef {
    pub name: &'static str,
    pub doc: &'static str,
    pub tag_field: &'static str,
    pub variants: Vec<TaggedVariantDef>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AliasDef {
    pub name: &'static str,
    pub doc: &'static str,
    pub target: TypeRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaItem {
    Alias(AliasDef),
    StringEnum(StringEnumDef),
    Struct(StructDef),
    TaggedEnum(TaggedEnumDef),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaDocument {
    pub version: u32,
    pub items: Vec<SchemaItem>,
}

/// Canonical Rust single-source Schema IR for `trove-ui` & `trove-ffi` JSON contracts.
pub fn canonical_schema() -> SchemaDocument {
    use SchemaItem::*;
    use TypeRef as T;

    let items = vec![
        // ---- Core, Lossless Versioning & Errors ----
        Alias(AliasDef {
            name: "ItemVersion",
            doc: "Lossless CRDT item version frontier (`Vec<ItemPeerVersion>`).",
            target: T::vec(T::Named("ItemPeerVersion")),
        }),
        Struct(StructDef {
            name: "ItemReadVersion",
            doc: "Snapshot read epoch + monotonic change head from `trove_core::library::ItemReadVersion`.",
            fields: vec![
                FieldDef::req("epoch", T::String),
                FieldDef::req("change_head", T::U64String),
            ],
        }),
        Struct(StructDef {
            name: "UiSnapshotEnvelope",
            doc: "Authoritative ordered snapshot envelope delivered on subscription streams with lossless `U64String` counters.",
            fields: vec![
                FieldDef::req("instance_id", T::String),
                FieldDef::opt("decision_json", T::String),
                FieldDef::req("sequence", T::U64String),
                FieldDef::req("revision", T::U64String),
                FieldDef::req("view_revision", T::U64String),
                FieldDef::req("pending_revision", T::U64String),
                FieldDef::req("event_cursor", T::U64String),
                FieldDef::req("generation", T::U64String),
                FieldDef::req("json", T::String),
            ],
        }),
        Struct(StructDef {
            name: "UiDispatchDecision",
            doc: "Pure admission + cursor decision returned by `dispatch_*` methods (never embeds a renderable snapshot).",
            fields: vec![
                FieldDef::req("admission", T::String),
                FieldDef::req("instance_id", T::String),
                FieldDef::req("sequence", T::U64String),
                FieldDef::req("revision", T::U64String),
                FieldDef::req("view_revision", T::U64String),
                FieldDef::req("pending_revision", T::U64String),
                FieldDef::req("event_cursor", T::U64String),
                FieldDef::opt_default("facts_json", T::vec(T::String)),
            ],
        }),
        StringEnum(StringEnumDef {
            name: "MediaItemKind",
            doc: "Canonical media item kind.",
            values: &["image", "video", "audio", "comic", "other"],
        }),
        StringEnum(StringEnumDef {
            name: "UiErrorCode",
            doc: "Stable error classification across Rust, Swift, and TypeScript.",
            values: &[
                "invalid_argument",
                "not_found",
                "conflict",
                "permission_denied",
                "unauthenticated",
                "failed_precondition",
                "resource_exhausted",
                "unavailable",
                "deadline_exceeded",
                "cancelled",
                "outcome_unknown",
                "version_changed",
                "unsupported",
                "closed",
                "internal",
            ],
        }),
        Struct(StructDef {
            name: "UiError",
            doc: "Structured domain error envelope.",
            fields: vec![
                FieldDef::req("code", T::Named("UiErrorCode")),
                FieldDef::req("message", T::String),
                FieldDef::opt("error_id", T::String),
                FieldDef::opt_default("retryable", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "UiDebounceDeadline",
            doc: "Logical-clock trailing-edge debounce deadline from R4 `rust_state::DebounceSlot`.",
            fields: vec![
                FieldDef::req("scheduled_at_ms", T::U64),
                FieldDef::req("delay_ms", T::U64),
                FieldDef::req("deadline_ms", T::U64),
            ],
        }),
        // ---- Connection & Capabilities (Sink 4) ----
        StringEnum(StringEnumDef {
            name: "ConnectionPhase",
            doc: "Connection lifecycle phase.",
            values: &[
                "connecting",
                "connected",
                "reconnecting",
                "offline",
                "daemon_unavailable",
                "unauthorized",
            ],
        }),
        Struct(StructDef {
            name: "Capabilities",
            doc: "Clamped node capabilities enforced centrally by Rust (Sink 4).",
            fields: vec![
                FieldDef::req("local_library", T::Bool),
                FieldDef::req("local_management", T::Bool),
                FieldDef::req("remote_media", T::Bool),
                FieldDef::req("remote_management", T::Bool),
                FieldDef::req("search_ready", T::Bool),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "SyncCommitState",
            doc: "Per-commit local/remote sync watermark status.",
            tag_field: "state",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "local_saved",
                    fields: vec![FieldDef::req("local_version", T::Named("ItemVersion"))],
                },
                TaggedVariantDef {
                    tag_value: "pending_sync",
                    fields: vec![FieldDef::req("local_version", T::Named("ItemVersion"))],
                },
                TaggedVariantDef {
                    tag_value: "remote_confirmed",
                    fields: vec![
                        FieldDef::req("local_version", T::Named("ItemVersion")),
                        FieldDef::req("confirmed_watermark", T::String),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "conflict",
                    fields: vec![
                        FieldDef::req("local_version", T::Named("ItemVersion")),
                        FieldDef::opt("remote_version", T::Named("ItemVersion")),
                        FieldDef::req("reason", T::String),
                    ],
                },
            ],
        }),
        Struct(StructDef {
            name: "SyncCommitRecord",
            doc: "Tracked local write and its remote sync settlement status.",
            fields: vec![
                FieldDef::req("commit_id", T::String),
                FieldDef::req("state", T::Named("SyncCommitState")),
                FieldDef::req("updated_at_ms", T::U64),
            ],
        }),
        Struct(StructDef {
            name: "ConnectionSnapshot",
            doc: "Observable snapshot of `trove_ui::ConnectionSession`.",
            fields: vec![
                FieldDef::req("node_id", T::String),
                FieldDef::req("workspace_id", T::String),
                FieldDef::req("route_generation", T::U64String),
                FieldDef::req("phase", T::Named("ConnectionPhase")),
                FieldDef::req("capabilities", T::Named("Capabilities")),
                FieldDef::req("capability_ceiling", T::Named("Capabilities")),
                FieldDef::opt("remote_confirmed_watermark", T::String),
                FieldDef::req("sync_commits", T::map(T::Named("SyncCommitRecord"))),
                FieldDef::req("reconciling_commands", T::vec(T::String)),
                FieldDef::opt("last_error", T::Named("UiError")),
                FieldDef::req("closed", T::Bool),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "ConnectionIntent",
            doc: "Intents accepted by `ConnectionSession`.",
            tag_field: "kind",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "connect",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "switch_workspace",
                    fields: vec![
                        FieldDef::req("node_id", T::String),
                        FieldDef::req("workspace_id", T::String),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "update_capabilities",
                    fields: vec![FieldDef::req("capabilities", T::Named("Capabilities"))],
                },
                TaggedVariantDef {
                    tag_value: "set_capability_ceiling",
                    fields: vec![FieldDef::req("ceiling", T::Named("Capabilities"))],
                },
                TaggedVariantDef {
                    tag_value: "begin_reconnect",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "disconnect",
                    fields: vec![FieldDef::req("reason", T::String)],
                },
                TaggedVariantDef {
                    tag_value: "close",
                    fields: vec![],
                },
            ],
        }),
        // ---- Workspace & Layout (Sinks 1, 8, R4) ----
        StringEnum(StringEnumDef {
            name: "SidebarPinState",
            doc: "Three-state sidebar pin mode.",
            values: &["icon_only", "normal", "unpinned"],
        }),
        StringEnum(StringEnumDef {
            name: "SplitAxis",
            doc: "Pane split direction.",
            values: &["horizontal", "vertical"],
        }),
        StringEnum(StringEnumDef {
            name: "DropEdge",
            doc: "Pane drag-drop docking edge.",
            values: &["left", "right", "top", "bottom"],
        }),
        StringEnum(StringEnumDef {
            name: "WorkspaceDebounceSlot",
            doc: "R4 logical-clock debounce slot owned by `WorkspaceSession`.",
            values: &["divider", "zoom"],
        }),
        Struct(StructDef {
            name: "LayoutRect",
            doc: "Axis-aligned layout rectangle in logical points.",
            fields: vec![
                FieldDef::req("x", T::F64),
                FieldDef::req("y", T::F64),
                FieldDef::req("width", T::F64),
                FieldDef::req("height", T::F64),
            ],
        }),
        Struct(StructDef {
            name: "MediaPaneBinding",
            doc: "Immutable media pane binding serialized into `WorkspaceSnapshot`.",
            fields: vec![
                FieldDef::req("title", T::String),
                FieldDef::req("row_id", T::String),
                FieldDef::opt("work_id", T::String),
                FieldDef::opt("artifact_id", T::String),
                FieldDef::opt("binding_id", T::String),
                FieldDef::req("file_id", T::String),
                FieldDef::req("expected_hash", T::String),
                FieldDef::req("expected_size", T::U64),
                FieldDef::opt("alias_occurrence", T::String),
                FieldDef::req("media_kind", T::Named("MediaItemKind")),
            ],
        }),
        // ---- View Session, Multi-Level Group Headers & Bounded Column Restore (Sinks 6, 7, 9b, R4) ----
        StringEnum(StringEnumDef {
            name: "ViewLayout",
            doc: "View layout presentation mode.",
            values: &["list", "gallery", "column"],
        }),
        StringEnum(StringEnumDef {
            name: "ViewSourceKind",
            doc: "Canonical view data source kind.",
            values: &[
                "items",
                "works",
                "directory",
                "search",
                "similar",
                "subscriptions",
                "jobs",
                "job_targets",
            ],
        }),
        StringEnum(StringEnumDef {
            name: "BadgeTone",
            doc: "Semantic tone for row badges.",
            values: &["neutral", "accent", "success", "warning", "error"],
        }),
        StringEnum(StringEnumDef {
            name: "SearchReadinessPhase",
            doc: "Full-text search index readiness state.",
            values: &["ready", "preparing", "catching_up"],
        }),
        Struct(StructDef {
            name: "ViewAnchor",
            doc: "Stable anchor used to relocate the viewport after cursor invalidation.",
            fields: vec![
                FieldDef::req("row_id", T::String),
                FieldDef::opt("last_known_keys", T::vec(T::JsonValue)),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "PageRequestDirection",
            doc: "Pagination load direction matching `trove_ui::PageRequestDirection`.",
            tag_field: "direction",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "initial",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "next",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "prev",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "relocate",
                    fields: vec![FieldDef::req("anchor", T::Named("ViewAnchor"))],
                },
            ],
        }),
        Struct(StructDef {
            name: "Badge",
            doc: "Badge pill attached to a `ViewRow`.",
            fields: vec![
                FieldDef::req("key", T::String),
                FieldDef::req("label", T::String),
                FieldDef::req("tone", T::Named("BadgeTone")),
            ],
        }),
        Struct(StructDef {
            name: "MediaRef",
            doc: "Content-addressed media file reference attached to a `ViewRow`.",
            fields: vec![
                FieldDef::req("file_id", T::String),
                FieldDef::req("expected_hash", T::String),
                FieldDef::req("expected_size", T::U64),
                FieldDef::req("media_type", T::String),
                FieldDef::req("media_kind", T::Named("MediaItemKind")),
                FieldDef::opt("width", T::I64),
                FieldDef::opt("height", T::I64),
                FieldDef::opt("duration_ms", T::I64),
            ],
        }),
        Struct(StructDef {
            name: "SectionSnapshot",
            doc: "Section metadata emitted by Rust view queries.",
            fields: vec![
                FieldDef::req("section_id", T::String),
                FieldDef::req("level", T::U32),
                FieldDef::req("group_field", T::String),
                FieldDef::req("group_key", T::String),
                FieldDef::req("label", T::String),
                FieldDef::req("path", T::vec(T::String)),
                FieldDef::req("continued_from_previous", T::Bool),
                FieldDef::req("total_items", T::U64),
            ],
        }),
        Struct(StructDef {
            name: "RenderedRowGroup",
            doc: "Pre-computed multi-level `groupPath` ancestor header group emitted verbatim in `ViewSnapshot` (Sink 6).",
            fields: vec![
                FieldDef::req("id", T::String),
                FieldDef::opt_default("group_path", T::vec(T::String)),
                FieldDef::opt_default("ancestor_headers", T::vec(T::Named("SectionSnapshot"))),
                FieldDef::opt("header", T::Named("SectionSnapshot")),
                FieldDef::req("flat_row_offset", T::U64),
                FieldDef::req("row_count", T::U64),
            ],
        }),
        Struct(StructDef {
            name: "ColumnAnchorRestoreTarget",
            doc: "Target column anchor for bounded directory restore cascade (Sink 7).",
            fields: vec![
                FieldDef::req("directory_identity_key", T::String),
                FieldDef::opt("column_index", T::U64),
                FieldDef::opt("row_id", T::String),
                FieldDef::opt_default("pixel_offset_px", T::I64),
            ],
        }),
        Struct(StructDef {
            name: "ReadyColumnAnchor",
            doc: "Applied-ready column anchor emitted once resident rows include `row_id` (Sink 7).",
            fields: vec![
                FieldDef::req("column_index", T::U64),
                FieldDef::req("directory_identity_key", T::String),
                FieldDef::opt("row_id", T::String),
                FieldDef::opt_default("pixel_offset_px", T::I64),
                FieldDef::opt_default("fallback", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "ColumnAnchorRestoreSnapshot",
            doc: "Bounded state machine status for directory column-anchor cascade recovery (Sink 7, max 16 rounds).",
            fields: vec![
                FieldDef::req("pending_count", T::U64),
                FieldDef::req("rounds_used", T::U8),
                FieldDef::req("max_rounds", T::U8),
                FieldDef::opt_default("ready_anchors", T::vec(T::Named("ReadyColumnAnchor"))),
            ],
        }),
        Struct(StructDef {
            name: "ListColumnSpec",
            doc: "Single list column layout specification (Sink 9b).",
            fields: vec![
                FieldDef::req("field_key", T::String),
                FieldDef::req("label", T::String),
                FieldDef::req("width", T::F64),
                FieldDef::req("min_width", T::F64),
                FieldDef::req("sortable", T::Bool),
                FieldDef::req("compact_priority", T::U8),
            ],
        }),
        Struct(StructDef {
            name: "ListColumnPreferences",
            doc: "Device-local list column preferences persisted via Rust `UiStoragePort` (Sink 9b).",
            fields: vec![FieldDef::req("columns", T::vec(T::Named("ListColumnSpec")))],
        }),
        Struct(StructDef {
            name: "ListColumnsLayoutSnapshot",
            doc: "Computed list columns layout for a viewport width.",
            fields: vec![
                FieldDef::req("is_compact", T::Bool),
                FieldDef::req("show_sticky_header", T::Bool),
                FieldDef::req("available_width", T::F64),
                FieldDef::req("min_wide_width", T::F64),
                FieldDef::req("visible_columns", T::vec(T::Named("ListColumnSpec"))),
                FieldDef::req("overflow_to_inspector", T::vec(T::String)),
            ],
        }),
        // ---- Inspector & ActionCenter Rating/Undo Closed Loop (Sinks 3 & 9a) ----
        StringEnum(StringEnumDef {
            name: "ActionCategory",
            doc: "Canonical command category.",
            values: &["read_nav", "work_write", "config_manage", "task_control"],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "WorkRatingInput",
            doc: "Typed rating mutation payload.",
            tag_field: "kind",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "stars",
                    fields: vec![FieldDef::req("stars", T::U8)],
                },
                TaggedVariantDef {
                    tag_value: "exact",
                    fields: vec![FieldDef::req("rating100", T::I64)],
                },
                TaggedVariantDef {
                    tag_value: "clear",
                    fields: vec![],
                },
            ],
        }),
        Struct(StructDef {
            name: "FrozenWriteTarget",
            doc: "Authoritative frozen write target emitted by `InspectorFact::WritePrepared` (Sink 3).",
            fields: vec![
                FieldDef::opt("previous_rating100", T::I64),
                FieldDef::req("target_id", T::String),
                FieldDef::opt("binding_id", T::String),
                FieldDef::opt("expected_version", T::Named("ItemVersion")),
                FieldDef::req("action_key", T::String),
                FieldDef::req("params", T::JsonValue),
            ],
        }),
        Struct(StructDef {
            name: "FrozenActionTarget",
            doc: "Frozen OCC write target retained across retries & restart reconciliation (Sink 10a).",
            fields: vec![
                FieldDef::req("target_entity_id", T::String),
                FieldDef::opt("binding_id", T::String),
                FieldDef::opt("expected_version", T::Named("ItemVersion")),
                FieldDef::req("params", T::JsonValue),
                FieldDef::opt("previous_rating100", T::I64),
                FieldDef::opt_default("active_filter_may_exclude", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "UndoToken",
            doc: "Single-use rating undo token tracked and filtered by Rust (Sinks 3 & 9a).",
            fields: vec![
                FieldDef::req("work_id", T::String),
                FieldDef::opt("restore_rating100", T::I64),
                FieldDef::req("confirmed_version", T::Named("ItemVersion")),
                FieldDef::req("original_command_id", T::String),
                FieldDef::req("retain_playback", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "WorkRatingContext",
            doc: "Authoritative Work rating OCC context resolved inside Rust across hydrated panes (Sink 3).",
            fields: vec![
                FieldDef::req("work_id", T::String),
                FieldDef::req("expected_version", T::Named("ItemVersion")),
                FieldDef::opt("previous_rating100", T::I64),
                FieldDef::opt("binding_id", T::String),
            ],
        }),
        // ---- MediaStage, Progress Restore & Exclusive Audio Ownership (Sink 8) ----
        StringEnum(StringEnumDef {
            name: "PlaybackIntent",
            doc: "Requested playback intent.",
            values: &["paused", "playing"],
        }),
        StringEnum(StringEnumDef {
            name: "BoundaryNotice",
            doc: "Sequence boundary feedback.",
            values: &["start_of_sequence", "end_of_sequence"],
        }),
        StringEnum(StringEnumDef {
            name: "MediaStageErrorKind",
            doc: "Media stage error classification.",
            values: &[
                "version_changed",
                "not_found",
                "permission_denied",
                "unavailable",
                "unsupported",
            ],
        }),
        Struct(StructDef {
            name: "MediaStageError",
            doc: "Structured media stage failure.",
            fields: vec![
                FieldDef::req("kind", T::Named("MediaStageErrorKind")),
                FieldDef::req("message", T::String),
                FieldDef::opt("error_id", T::String),
                FieldDef::req("can_retry_in_place", T::Bool),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "PlaybackState",
            doc: "Live playback state for the active media generation.",
            tag_field: "state",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "paused",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "playing",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "ended",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "seeking",
                    fields: vec![FieldDef::req("target_ms", T::U64)],
                },
                TaggedVariantDef {
                    tag_value: "error",
                    fields: vec![FieldDef::req("error", T::Named("MediaStageError"))],
                },
            ],
        }),
        Struct(StructDef {
            name: "MediaStageCloseReport",
            doc: "Ordered close drain outcome for a media stage pane.",
            fields: vec![
                FieldDef::req("pane_id", T::String),
                FieldDef::req("read_errors", T::vec(T::Named("UiError"))),
                FieldDef::req("backend_errors", T::vec(T::Named("UiError"))),
                FieldDef::req("cleanup_errors", T::vec(T::Named("UiError"))),
                FieldDef::req("coalesced_close_requests", T::U32),
                FieldDef::opt_default("skipped_rust_reader_close", T::Bool),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "MediaStageClosePhase",
            doc: "Ordered multi-phase close drain stage for `MediaStageSession`.",
            tag_field: "phase",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "idle",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "draining_reads",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "stopping_audio",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "releasing_surfaces",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "awaiting_backend_ack",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "awaiting_rust_close",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "closed",
                    fields: vec![FieldDef::req("report", T::Named("MediaStageCloseReport"))],
                },
            ],
        }),
        Struct(StructDef {
            name: "MediaOpenTarget",
            doc: "Resolved content-addressed media target handed from `View` -> `Workspace` -> `MediaStage` (Sink 2).",
            fields: vec![
                FieldDef::req("session_id", T::String),
                FieldDef::req("query_generation", T::U64String),
                FieldDef::req("row_id", T::String),
                FieldDef::req("title", T::String),
                FieldDef::opt("work_id", T::String),
                FieldDef::opt("artifact_id", T::String),
                FieldDef::opt("binding_id", T::String),
                FieldDef::req("file_id", T::String),
                FieldDef::req("expected_hash", T::String),
                FieldDef::req("expected_size", T::U64),
                FieldDef::opt("alias_occurrence", T::String),
                FieldDef::req("media_kind", T::Named("MediaItemKind")),
            ],
        }),
        Struct(StructDef {
            name: "MediaStageSnapshot",
            doc: "Observable snapshot of `MediaStageSession` including Sink 8 progress-restore gate and audio mutex.",
            fields: vec![
                FieldDef::req("pane_id", T::String),
                FieldDef::req("open_id", T::String),
                FieldDef::req("media_generation", T::U64String),
                FieldDef::opt("active_media_generation", T::U64String),
                FieldDef::opt("current_target", T::Named("MediaOpenTarget")),
                FieldDef::opt("group_index", T::U64),
                FieldDef::opt("member_index", T::U64),
                FieldDef::req("playback_state", T::Named("PlaybackState")),
                FieldDef::req("playback_intent", T::Named("PlaybackIntent")),
                FieldDef::req("position_ms", T::U64),
                FieldDef::opt_default("target_position_ms", T::U64),
                FieldDef::opt("restore_pending_position_ms", T::U64),
                FieldDef::opt_default("position_is_explicit", T::Bool),
                FieldDef::opt_default("explicit_seek_epoch", T::U64String),
                FieldDef::opt_default("first_frame_rendered", T::Bool),
                FieldDef::opt("duration_ms", T::U64),
                FieldDef::req("volume", T::F32),
                FieldDef::req("user_muted", T::Bool),
                FieldDef::opt_default_expr("audio_owner", T::Bool, "true"),
                FieldDef::opt_default("effective_muted", T::Bool),
                FieldDef::opt("last_rendered_frame_generation", T::U64String),
                FieldDef::opt("boundary_notice", T::Named("BoundaryNotice")),
                FieldDef::opt_default("has_prev_page", T::Bool),
                FieldDef::opt_default("has_next_page", T::Bool),
                FieldDef::opt_default("loading_boundary", T::Bool),
                FieldDef::opt("boundary_request", T::JsonValue),
                FieldDef::req("close_phase", T::Named("MediaStageClosePhase")),
            ],
        }),
        // ---- Thumbnails & Multi-Pane Aggregation (Sink 5) ----
        StringEnum(StringEnumDef {
            name: "ThumbnailDerivationKind",
            doc: "Thumbnail derivation variant.",
            values: &["image_preview", "video_poster", "comic_cover"],
        }),
        StringEnum(StringEnumDef {
            name: "ThumbnailPixelTier",
            doc: "Thumbnail pixel resolution tier.",
            values: &["small", "medium", "large"],
        }),
        Struct(StructDef {
            name: "ThumbnailKey",
            doc: "Content-addressed thumbnail cache/deduplication key.",
            fields: vec![
                FieldDef::req("file_hash", T::String),
                FieldDef::req("derivation_kind", T::Named("ThumbnailDerivationKind")),
                FieldDef::req("pixel_tier", T::Named("ThumbnailPixelTier")),
            ],
        }),
        Struct(StructDef {
            name: "ThumbnailRequest",
            doc: "Single visible or prefetch thumbnail decode request.",
            fields: vec![
                FieldDef::req("key", T::Named("ThumbnailKey")),
                FieldDef::req("file_id", T::String),
                FieldDef::req("expected_size", T::U64),
            ],
        }),
        Struct(StructDef {
            name: "ResourceBudget",
            doc: "Thumbnail concurrency and memory budget.",
            fields: vec![
                FieldDef::req("max_active_players", T::U64),
                FieldDef::req("max_concurrent_decodes", T::U64),
                FieldDef::req("max_visible_output_leases", T::U64),
                FieldDef::req("max_decoded_pixel_bytes", T::U64),
                FieldDef::req("max_cache_bytes", T::U64),
                FieldDef::req("cache_low_watermark_bytes", T::U64),
            ],
        }),
        Struct(StructDef {
            name: "OutputLease",
            doc: "Native decoded thumbnail lease tracked by Rust.",
            fields: vec![
                FieldDef::req("lease_id", T::String),
                FieldDef::req("key", T::Named("ThumbnailKey")),
                FieldDef::req("decoded_bytes", T::U64),
                FieldDef::req("generation", T::U64String),
            ],
        }),
        // ---- TroveUiCoordinator (Sinks 1–5, 8, 9a) ----
        Struct(StructDef {
            name: "CoordinatorSnapshot",
            doc: "Active multi-pane topology, focus, audio ownership, and clamped capabilities published by `TroveUiCoordinator` (Sink 1).",
            fields: vec![
                FieldDef::req("active_tab_id", T::String),
                FieldDef::opt("focused_pane_id", T::String),
                FieldDef::opt("active_audio_pane_id", T::String),
                FieldDef::req("capabilities", T::Named("Capabilities")),
                FieldDef::req("active_view_pane_ids", T::vec(T::String)),
                FieldDef::req("active_media_pane_ids", T::vec(T::String)),
                FieldDef::req("active_inspector_pane_ids", T::vec(T::String)),
                FieldDef::req("closed", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "PaneReconcileSummary",
            doc: "Result of one `TroveUiCoordinator::reconcile_panes` reconciliation step (Sink 1).",
            fields: vec![
                FieldDef::req("spawned_view_panes", T::vec(T::String)),
                FieldDef::req("spawned_media_panes", T::vec(T::String)),
                FieldDef::req("spawned_inspector_panes", T::vec(T::String)),
                FieldDef::req("retired_view_panes", T::vec(T::String)),
                FieldDef::req("retired_media_panes", T::vec(T::String)),
                FieldDef::req("retired_inspector_panes", T::vec(T::String)),
                FieldDef::opt_default("retirement_errors", T::vec(T::String)),
            ],
        }),
        // ---- Dual-Class Command Journal (Sink 10a) ----
        StringEnum(StringEnumDef {
            name: "JournalCommandStatus",
            doc: "Durably persisted ordinary command lifecycle status.",
            values: &["queued", "pending", "unknown_awaiting_reconcile"],
        }),
        Struct(StructDef {
            name: "OrdinaryJournalEntry",
            doc: "Class B ordinary command journal record persisted via `UiStoragePort` (Sink 10a).",
            fields: vec![
                FieldDef::req("command_id", T::String),
                FieldDef::req("workspace_id", T::String),
                FieldDef::req("category", T::Named("ActionCategory")),
                FieldDef::req("action_key", T::String),
                FieldDef::req("target_entity_id", T::String),
                FieldDef::req("frozen", T::Named("FrozenActionTarget")),
                FieldDef::req("idempotent_reconcilable", T::Bool),
                FieldDef::req("created_at_ms", T::U64),
                FieldDef::req("status", T::Named("JournalCommandStatus")),
            ],
        }),
        Struct(StructDef {
            name: "PendingSaveAsKey",
            doc: "Class A Save-As ledger scope key.",
            fields: vec![
                FieldDef::req("workspace_id", T::String),
                FieldDef::opt("source_item_id", T::String),
            ],
        }),
        Struct(StructDef {
            name: "PendingSaveAsCommand",
            doc: "Class A unresolved Save-As command persisted via CAS checkpoint (Sink 10a).",
            fields: vec![
                FieldDef::req("command_id", T::String),
                FieldDef::opt("source_item_id", T::String),
                FieldDef::req("new_name", T::String),
                FieldDef::req("spec", T::JsonValue),
                FieldDef::req("awaiting_reconcile", T::Bool),
                FieldDef::opt("reason", T::String),
            ],
        }),
        Struct(StructDef {
            name: "SaveAsCheckpointTicket",
            doc: "Opaque single-use CAS checkpoint ticket handle guarding one in-flight Save-As commit (Sink 10a).",
            fields: vec![
                FieldDef::req("token", T::String),
                FieldDef::req("library_identity", T::String),
                FieldDef::req("key", T::Named("PendingSaveAsKey")),
                FieldDef::req("command", T::Named("PendingSaveAsCommand")),
            ],
        }),
        // ---- Portable Management Core & R3 Pending-Work Updates (Sink 10b + R3) ----
        StringEnum(StringEnumDef {
            name: "ManagementTransportKind",
            doc: "Platform transport attached to `PortableManagementCore` (Sink 10b).",
            values: &[
                "unix_uds",
                "https_connect",
                "web_worker_bridge",
                "host_claim",
            ],
        }),
        StringEnum(StringEnumDef {
            name: "PendingWorkStatus",
            doc: "Redacted R3 lifecycle status for a tracked host work item.",
            values: &["queued", "claimed", "cancel_requested"],
        }),
        StringEnum(StringEnumDef {
            name: "PendingWorkRemoval",
            doc: "Terminal reason a tracked host work item left R3 `PendingSnapshot`.",
            values: &["completed", "cancelled_unclaimed", "cancelled_acknowledged"],
        }),
        Struct(StructDef {
            name: "PendingWorkTaskRef",
            doc: "JSON wire projection of 4-tuple `UiTaskRef` inside R3 `pending_meta_json` / `pending_updates_json`.",
            fields: vec![
                FieldDef::req("instance_id", T::String),
                FieldDef::req("session_id", T::String),
                FieldDef::req("generation", T::U64String),
                FieldDef::req("task_id", T::U64String),
            ],
        }),
        Struct(StructDef {
            name: "PendingWorkMeta",
            doc: "Redacted metadata for one R3 host work item (never carries raw secrets).",
            fields: vec![
                FieldDef::req("task", T::Named("PendingWorkTaskRef")),
                FieldDef::req("status", T::Named("PendingWorkStatus")),
                FieldDef::req("sensitive", T::Bool),
                FieldDef::opt("kind", T::String),
                FieldDef::req("privileged", T::Bool),
                FieldDef::req("irreversible_once_claimed", T::Bool),
                FieldDef::req("requires_two_phase_ack", T::Bool),
            ],
        }),
        Struct(StructDef {
            name: "PendingWorkSnapshot",
            doc: "Atomic redacted R3 pending-work snapshot paired with stream cursor.",
            fields: vec![
                FieldDef::req("revision", T::U64String),
                FieldDef::req("cursor", T::U64String),
                FieldDef::req("entries", T::vec(T::Named("PendingWorkMeta"))),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "PendingWorkEvent",
            doc: "Single incremental change inside R3 `PendingWorkUpdate`.",
            tag_field: "event",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "added",
                    fields: vec![FieldDef::req("meta", T::Named("PendingWorkMeta"))],
                },
                TaggedVariantDef {
                    tag_value: "updated",
                    fields: vec![FieldDef::req("meta", T::Named("PendingWorkMeta"))],
                },
                TaggedVariantDef {
                    tag_value: "removed",
                    fields: vec![
                        FieldDef::req("task", T::Named("PendingWorkTaskRef")),
                        FieldDef::req("reason", T::Named("PendingWorkRemoval")),
                    ],
                },
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "PendingWorkUpdate",
            doc: "Incremental redacted update or delivery-gap notice emitted on R3 `pending_updates_json()`.",
            tag_field: "kind",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "update",
                    fields: vec![
                        FieldDef::req("cursor", T::U64String),
                        FieldDef::req("revision", T::U64String),
                        FieldDef::req("events", T::vec(T::Named("PendingWorkEvent"))),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "delivery_gap",
                    fields: vec![
                        FieldDef::req("after", T::U64String),
                        FieldDef::req("through", T::U64String),
                    ],
                },
            ],
        }),
        Struct(StructDef {
            name: "PortableManagementSnapshot",
            doc: "Combined read-only snapshot published by `PortableManagementCore` (Sink 10b).",
            fields: vec![
                FieldDef::req("node_id", T::String),
                FieldDef::req("workspace_id", T::String),
                FieldDef::req("transport_kind", T::Named("ManagementTransportKind")),
                FieldDef::req("route_generation", T::U64String),
                FieldDef::req("capabilities", T::Named("Capabilities")),
                FieldDef::req("subscriptions", T::JsonValue),
                FieldDef::req("routes", T::JsonValue),
                FieldDef::req("activity", T::JsonValue),
                FieldDef::req("closed", T::Bool),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "ManagementTransportRequest",
            doc: "Transport-agnostic RPC request dispatched by `PortableManagementCore` to `UiManagementTransportCallback`.",
            tag_field: "domain",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "subscription",
                    fields: vec![
                        FieldDef::req("node_id", T::String),
                        FieldDef::req("workspace_id", T::String),
                        FieldDef::req("work", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "route",
                    fields: vec![
                        FieldDef::req("node_id", T::String),
                        FieldDef::req("work", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "activity",
                    fields: vec![
                        FieldDef::req("node_id", T::String),
                        FieldDef::req("workspace_id", T::String),
                        FieldDef::req("work", T::JsonValue),
                    ],
                },
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "ManagementTransportResponse",
            doc: "Transport-agnostic RPC response returned by `UiManagementTransportCallback`.",
            tag_field: "domain",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "subscription",
                    fields: vec![FieldDef::req("reply", T::JsonValue)],
                },
                TaggedVariantDef {
                    tag_value: "route",
                    fields: vec![FieldDef::req("reply", T::JsonValue)],
                },
                TaggedVariantDef {
                    tag_value: "activity",
                    fields: vec![FieldDef::req("reply", T::JsonValue)],
                },
            ],
        }),
        Struct(StructDef {
            name: "ClaimedManagementTask",
            doc: "One R3 claimed management task pairing its full 4-tuple `PendingWorkTaskRef` with work payload (P1-10).",
            fields: vec![
                FieldDef::req("task", T::Named("PendingWorkTaskRef")),
                FieldDef::req("work", T::JsonValue),
            ],
        }),
        Struct(StructDef {
            name: "SubscriptionRowState",
            doc: "Subscription row projection with lossless `U64String` concurrency revisions (P1-12).",
            fields: vec![
                FieldDef::req("subscription_id", T::String),
                FieldDef::req("revision", T::U64String),
                FieldDef::req("draft", T::JsonValue),
                FieldDef::opt_default("draft_dirty", T::Bool),
                FieldDef::opt("draft_base_revision", T::U64String),
                FieldDef::opt_default("draft_conflict", T::Bool),
                FieldDef::opt("server_revision", T::U64String),
                FieldDef::opt("next_check_at_ms", T::I64),
                FieldDef::opt("next_run_at_ms", T::I64),
                FieldDef::opt("blocked_reason", T::String),
                FieldDef::req("effective_route", T::JsonValue),
                FieldDef::opt("active_run_command_id", T::String),
                FieldDef::opt("active_route_choice", T::JsonValue),
                FieldDef::opt("live_progress", T::JsonValue),
                FieldDef::opt("run_now", T::JsonValue),
                FieldDef::opt_default("can_withdraw_pending", T::Bool),
                FieldDef::opt_default("can_cancel_active_job", T::Bool),
                FieldDef::opt("observation_key", T::JsonValue),
                FieldDef::opt("last_settled_run", T::JsonValue),
                FieldDef::req("settled_quarantine_count", T::U64),
                FieldDef::opt("settlement_reconciliation_pending_run_id", T::String),
                FieldDef::opt_default("settlement_reconciliation_lagging", T::Bool),
                FieldDef::opt_default("run_history", T::vec(T::JsonValue)),
            ],
        }),
        TaggedEnum(TaggedEnumDef {
            name: "SubscriptionOpsIntent",
            doc: "Intents driving `SubscriptionOps` with lossless `U64String` `expected_revision` fields (P1-12).",
            tag_field: "kind",
            variants: vec![
                TaggedVariantDef {
                    tag_value: "set_node_id",
                    fields: vec![FieldDef::req("node_id", T::String)],
                },
                TaggedVariantDef {
                    tag_value: "load_provider_groups",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "load_group_page",
                    fields: vec![
                        FieldDef::req("provider_id", T::String),
                        FieldDef::req("reset", T::Bool),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "create_subscription",
                    fields: vec![
                        FieldDef::req("command_id", T::String),
                        FieldDef::req("provider_id", T::String),
                        FieldDef::req("draft", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "edit_subscription_draft",
                    fields: vec![
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::req("draft", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "discard_subscription_draft",
                    fields: vec![FieldDef::req("subscription_id", T::String)],
                },
                TaggedVariantDef {
                    tag_value: "update_subscription",
                    fields: vec![
                        FieldDef::req("command_id", T::String),
                        FieldDef::req("provider_id", T::String),
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::req("expected_revision", T::U64String),
                        FieldDef::req("config", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "toggle_enabled",
                    fields: vec![
                        FieldDef::req("command_id", T::String),
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::req("enabled", T::Bool),
                        FieldDef::req("clear_credential_pause", T::Bool),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "run_now",
                    fields: vec![
                        FieldDef::req("request_id", T::String),
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::req("expected_revision", T::U64String),
                        FieldDef::req("defer", T::Bool),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "withdraw_pending_run_now",
                    fields: vec![
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::req("request_id", T::String),
                        FieldDef::req("expected_revision", T::U64String),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "connection_interrupted",
                    fields: vec![FieldDef::req("reason", T::String)],
                },
                TaggedVariantDef {
                    tag_value: "reconcile_run_now",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "sync_live_progress",
                    fields: vec![
                        FieldDef::req("subscription_id", T::String),
                        FieldDef::opt("run_command_id", T::String),
                        FieldDef::opt("progress", T::JsonValue),
                        FieldDef::opt_default("settled", T::Bool),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "request_paid_sync_preview",
                    fields: vec![
                        FieldDef::req("provider_id", T::String),
                        FieldDef::req("account_id", T::String),
                        FieldDef::req("route", T::JsonValue),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "confirm_apply_paid_sync",
                    fields: vec![
                        FieldDef::opt("sampled_unix_ms", T::U64),
                        FieldDef::req("command_id", T::String),
                        FieldDef::req("preview_id", T::String),
                        FieldDef::req("account_id", T::String),
                        FieldDef::req("pause_missing", T::Bool),
                    ],
                },
                TaggedVariantDef {
                    tag_value: "cancel_paid_sync_preview",
                    fields: vec![],
                },
                TaggedVariantDef {
                    tag_value: "load_subscription_runs",
                    fields: vec![FieldDef::req("subscription_id", T::String)],
                },
                TaggedVariantDef {
                    tag_value: "close",
                    fields: vec![],
                },
            ],
        }),
        Struct(StructDef {
            name: "JobRowState",
            doc: "One job row in `ActivitySession` with lossless `U64String` `durable_revision` (P1-12).",
            fields: vec![
                FieldDef::req("run_command_id", T::String),
                FieldDef::req("namespace", T::String),
                FieldDef::req("workspace_id", T::String),
                FieldDef::req("node_id", T::String),
                FieldDef::req("name", T::String),
                FieldDef::req("provider_id", T::String),
                FieldDef::opt("origin", T::String),
                FieldDef::opt("durable_revision", T::U64String),
                FieldDef::req("progress", T::JsonValue),
                FieldDef::req("expanded", T::Bool),
                FieldDef::req("targets", T::map(T::JsonValue)),
                FieldDef::opt("next_target_cursor", T::String),
                FieldDef::req("has_more_targets", T::Bool),
                FieldDef::req("supports_pause", T::Bool),
                FieldDef::req("supports_resume", T::Bool),
                FieldDef::req("supports_cancel", T::Bool),
                FieldDef::req("supports_retry", T::Bool),
                FieldDef::opt("server_can_pause", T::Bool),
                FieldDef::opt("server_can_resume", T::Bool),
                FieldDef::opt("error_id", T::String),
            ],
        }),
    ];

    SchemaDocument { version: 1, items }
}

fn snake_to_camel(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut upper_next = false;
    for ch in input.chars() {
        if ch == '_' {
            upper_next = true;
        } else if upper_next {
            out.push(ch.to_ascii_uppercase());
            upper_next = false;
        } else {
            out.push(ch);
        }
    }
    out
}

fn swift_escape_ident(ident: &str) -> String {
    match ident {
        "internal" | "default" | "defer" | "switch" | "case" | "class" | "struct" | "enum"
        | "import" | "protocol" | "where" | "in" | "for" | "operator" | "repeat" | "public"
        | "private" | "static" | "self" | "Self" | "init" | "associatedtype" | "extension"
        | "func" | "let" | "var" | "return" | "throw" | "try" | "catch" | "as" | "is" | "nil"
        | "true" | "false" => {
            format!("`{ident}`")
        }
        other => other.to_owned(),
    }
}

/// Render deterministic Swift 6 `Codable` models namespaced under `enum TroveGeneratedModels`.
pub fn render_swift(doc: &SchemaDocument) -> String {
    let mut out = String::with_capacity(24 * 1024);
    writeln!(
        out,
        "// GENERATED BY trove-schema-gen (schema v{}) — DO NOT EDIT MANUALLY.",
        doc.version
    )
    .unwrap();
    writeln!(
        out,
        "// Source of truth: crates/trove-ffi/src/ui/schema.rs (Rust trove-ui / trove-ffi DTOs)."
    )
    .unwrap();
    writeln!(
        out,
        "// Native UniFFI high-frequency / resource boundaries kept OUT of JSON:"
    )
    .unwrap();
    writeln!(out, "//   {}", NATIVE_UNIFFI_BOUNDARY_TYPES.join(", ")).unwrap();
    writeln!(out).unwrap();
    writeln!(out, "import Foundation").unwrap();
    writeln!(out).unwrap();
    writeln!(
        out,
        "/// Rust single-source generated Swift Codable models."
    )
    .unwrap();
    writeln!(
        out,
        "/// Namespaced under `TroveGeneratedModels` for zero-collision incremental migration."
    )
    .unwrap();
    writeln!(out, "enum TroveGeneratedModels {{").unwrap();
    writeln!(
        out,
        r#"    /// Sendable JSON value used for dynamic Rust `serde_json::Value` fields.
    enum JSONValue: Sendable, Codable, Equatable, Hashable {{
        case null
        case bool(Bool)
        case int(Int64)
        case uint(UInt64)
        case double(Double)
        case string(String)
        case array([JSONValue])
        case object([String: JSONValue])

        init(from decoder: Decoder) throws {{
            let c = try decoder.singleValueContainer()
            if c.decodeNil() {{ self = .null }}
            else if let v = try? c.decode(Bool.self) {{ self = .bool(v) }}
            else if let v = try? c.decode(Int64.self) {{ self = .int(v) }}
            else if let v = try? c.decode(UInt64.self) {{ self = .uint(v) }}
            else if let v = try? c.decode(Double.self) {{ self = .double(v) }}
            else if let v = try? c.decode(String.self) {{ self = .string(v) }}
            else if let v = try? c.decode([JSONValue].self) {{ self = .array(v) }}
            else if let v = try? c.decode([String: JSONValue].self) {{ self = .object(v) }}
            else {{
                throw DecodingError.dataCorruptedError(in: c, debugDescription: "Unsupported JSON value")
            }}
        }}

        func encode(to encoder: Encoder) throws {{
            var c = encoder.singleValueContainer()
            switch self {{
            case .null: try c.encodeNil()
            case let .bool(v): try c.encode(v)
            case let .int(v): try c.encode(v)
            case let .uint(v): try c.encode(v)
            case let .double(v): try c.encode(v)
            case let .string(v): try c.encode(v)
            case let .array(v): try c.encode(v)
            case let .object(v): try c.encode(v)
            }}
        }}
    }}

    /// Lossless canonical decimal string encoding of a Rust `u64` (`0..=u64::MAX`).
    typealias U64String = String

    /// Strict canonical decimal `U64String` JSON wire codec matching `trove_ui::u64_decimal_serde`.
    /// Rejects leading zeros (`"01"`), signs (`"+1"`, `"-1"`), whitespace, scientific notation,
    /// floats, numeric JSON literals, and values exceeding `UInt64.max`.
    enum U64StringCodec {{
        static func parse(_ raw: String) -> UInt64? {{
            guard !raw.isEmpty, raw.utf8.allSatisfy({{ $0 >= 48 && $0 <= 57 }}) else {{ return nil }}
            if raw.utf8.count > 1, raw.utf8.first == 48 {{ return nil }}
            return UInt64(raw)
        }}

        static func format(_ value: UInt64) -> U64String {{
            String(value)
        }}

        static func decode<K: CodingKey>(
            from container: KeyedDecodingContainer<K>,
            forKey key: K
        ) throws -> UInt64 {{
            let raw = try container.decode(String.self, forKey: key)
            guard let value = parse(raw) else {{
                throw DecodingError.dataCorruptedError(
                    forKey: key,
                    in: container,
                    debugDescription: "Expected canonical decimal u64 string, got \(raw)"
                )
            }}
            return value
        }}

        static func decodeIfPresent<K: CodingKey>(
            from container: KeyedDecodingContainer<K>,
            forKey key: K
        ) throws -> UInt64? {{
            guard let raw = try container.decodeIfPresent(String.self, forKey: key) else {{
                return nil
            }}
            guard let value = parse(raw) else {{
                throw DecodingError.dataCorruptedError(
                    forKey: key,
                    in: container,
                    debugDescription: "Expected canonical decimal u64 string, got \(raw)"
                )
            }}
            return value
        }}

        static func encode<K: CodingKey>(
            _ value: UInt64,
            to container: inout KeyedEncodingContainer<K>,
            forKey key: K
        ) throws {{
            try container.encode(format(value), forKey: key)
        }}

        static func encodeIfPresent<K: CodingKey>(
            _ value: UInt64?,
            to container: inout KeyedEncodingContainer<K>,
            forKey key: K
        ) throws {{
            if let value {{
                try container.encode(format(value), forKey: key)
            }}
        }}
    }}

    /// Lossless `ItemPeerVersion` matching `trove_ui::item_version_serde` (decimal `peer_id` string).
    struct ItemPeerVersion: Sendable, Codable, Equatable, Hashable {{
        let peerId: String
        let counter: UInt32

        enum CodingKeys: String, CodingKey {{
            case peerId = "peer_id"
            case counter
        }}

        init(peerId: String, counter: UInt32) {{
            self.peerId = peerId
            self.counter = counter
        }}

        init(from decoder: Decoder) throws {{
            let c = try decoder.container(keyedBy: CodingKeys.self)
            peerId = try c.decode(String.self, forKey: .peerId)
            guard let id = UInt64(peerId), String(id) == peerId else {{
                throw DecodingError.dataCorruptedError(
                    forKey: .peerId, in: c, debugDescription: "Expected canonical decimal u64 peer_id"
                )
            }}
            counter = try c.decode(UInt32.self, forKey: .counter)
        }}

        func encode(to encoder: Encoder) throws {{
            var c = encoder.container(keyedBy: CodingKeys.self)
            try c.encode(peerId, forKey: .peerId)
            try c.encode(counter, forKey: .counter)
        }}
    }}
"#
    )
    .unwrap();

    for item in &doc.items {
        match item {
            SchemaItem::Alias(a) => {
                writeln!(out, "    /// {}", a.doc).unwrap();
                writeln!(out, "    typealias {} = {}", a.name, a.target.swift()).unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::StringEnum(e) => {
                writeln!(out, "    /// {}", e.doc).unwrap();
                writeln!(
                    out,
                    "    enum {}: String, Sendable, Codable, Equatable, Hashable {{",
                    e.name
                )
                .unwrap();
                for &val in e.values {
                    let camel = swift_escape_ident(&snake_to_camel(val));
                    if camel == val {
                        writeln!(out, "        case {camel}").unwrap();
                    } else {
                        writeln!(out, "        case {camel} = \"{val}\"").unwrap();
                    }
                }
                writeln!(out, "    }}").unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::Struct(s) => {
                writeln!(out, "    /// {}", s.doc).unwrap();
                writeln!(
                    out,
                    "    struct {}: Sendable, Codable, Equatable, Hashable {{",
                    s.name
                )
                .unwrap();
                for f in &s.fields {
                    let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                    writeln!(out, "        let {prop}: {}", f.ty.swift()).unwrap();
                }
                let has_defaulted_non_optional = s
                    .fields
                    .iter()
                    .any(|f| f.optional_in_json && !matches!(f.ty, TypeRef::Option(_)));
                let has_u64_string = s.fields.iter().any(|f| f.ty.uses_u64_string());
                if !s.fields.is_empty() {
                    writeln!(out).unwrap();
                    writeln!(out, "        enum CodingKeys: String, CodingKey {{").unwrap();
                    for f in &s.fields {
                        let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                        if prop == f.json_name {
                            writeln!(out, "            case {prop}").unwrap();
                        } else {
                            writeln!(out, "            case {prop} = \"{}\"", f.json_name).unwrap();
                        }
                    }
                    writeln!(out, "        }}").unwrap();
                }
                if has_defaulted_non_optional || has_u64_string {
                    writeln!(out).unwrap();
                    let params: Vec<String> = s
                        .fields
                        .iter()
                        .map(|f| {
                            let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                            if let Some(def) = f.swift_default {
                                format!("{prop}: {} = {def}", f.ty.swift())
                            } else {
                                format!("{prop}: {}", f.ty.swift())
                            }
                        })
                        .collect();
                    writeln!(out, "        init({}) {{", params.join(", ")).unwrap();
                    for f in &s.fields {
                        let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                        writeln!(out, "            self.{prop} = {prop}").unwrap();
                    }
                    writeln!(out, "        }}").unwrap();
                    writeln!(out).unwrap();
                    writeln!(out, "        init(from decoder: Decoder) throws {{").unwrap();
                    writeln!(
                        out,
                        "            let c = try decoder.container(keyedBy: CodingKeys.self)"
                    )
                    .unwrap();
                    for f in &s.fields {
                        let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                        match &f.ty {
                            TypeRef::Option(inner)
                                if matches!(inner.as_ref(), TypeRef::U64String) =>
                            {
                                writeln!(
                                    out,
                                    "            self.{prop} = try U64StringCodec.decodeIfPresent(from: c, forKey: .{prop})"
                                )
                                .unwrap();
                            }
                            TypeRef::Option(inner) => {
                                writeln!(
                                    out,
                                    "            self.{prop} = try c.decodeIfPresent({}.self, forKey: .{prop})",
                                    inner.swift()
                                )
                                .unwrap();
                            }
                            TypeRef::U64String if f.optional_in_json => {
                                let def = f.swift_default.unwrap_or("0");
                                writeln!(
                                    out,
                                    "            self.{prop} = try U64StringCodec.decodeIfPresent(from: c, forKey: .{prop}) ?? {def}"
                                )
                                .unwrap();
                            }
                            TypeRef::U64String => {
                                writeln!(
                                    out,
                                    "            self.{prop} = try U64StringCodec.decode(from: c, forKey: .{prop})"
                                )
                                .unwrap();
                            }
                            _ if f.optional_in_json => {
                                let def = f.swift_default.unwrap_or_else(|| {
                                    panic!(
                                        "missing swift default expression for `{}.{}`",
                                        s.name, f.json_name
                                    )
                                });
                                writeln!(
                                    out,
                                    "            self.{prop} = try c.decodeIfPresent({}.self, forKey: .{prop}) ?? {def}",
                                    f.ty.swift()
                                )
                                .unwrap();
                            }
                            _ => {
                                writeln!(
                                    out,
                                    "            self.{prop} = try c.decode({}.self, forKey: .{prop})",
                                    f.ty.swift()
                                )
                                .unwrap();
                            }
                        }
                    }
                    writeln!(out, "        }}").unwrap();
                }
                if has_u64_string {
                    writeln!(out).unwrap();
                    writeln!(out, "        func encode(to encoder: Encoder) throws {{").unwrap();
                    writeln!(
                        out,
                        "            var c = encoder.container(keyedBy: CodingKeys.self)"
                    )
                    .unwrap();
                    for f in &s.fields {
                        let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                        match &f.ty {
                            TypeRef::Option(inner)
                                if matches!(inner.as_ref(), TypeRef::U64String) =>
                            {
                                writeln!(
                                    out,
                                    "            try U64StringCodec.encodeIfPresent({prop}, to: &c, forKey: .{prop})"
                                )
                                .unwrap();
                            }
                            TypeRef::Option(_) => {
                                writeln!(
                                    out,
                                    "            try c.encodeIfPresent({prop}, forKey: .{prop})"
                                )
                                .unwrap();
                            }
                            TypeRef::U64String => {
                                writeln!(
                                    out,
                                    "            try U64StringCodec.encode({prop}, to: &c, forKey: .{prop})"
                                )
                                .unwrap();
                            }
                            _ => {
                                writeln!(out, "            try c.encode({prop}, forKey: .{prop})")
                                    .unwrap();
                            }
                        }
                    }
                    writeln!(out, "        }}").unwrap();
                }
                writeln!(out, "    }}").unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::TaggedEnum(e) => {
                writeln!(out, "    /// {}", e.doc).unwrap();
                writeln!(
                    out,
                    "    enum {}: Sendable, Codable, Equatable, Hashable {{",
                    e.name
                )
                .unwrap();
                for v in &e.variants {
                    let case_name = swift_escape_ident(&snake_to_camel(v.tag_value));
                    if v.fields.is_empty() {
                        writeln!(out, "        case {case_name}").unwrap();
                    } else {
                        let params: Vec<String> = v
                            .fields
                            .iter()
                            .map(|f| {
                                format!(
                                    "{}: {}",
                                    swift_escape_ident(&snake_to_camel(f.json_name)),
                                    f.ty.swift()
                                )
                            })
                            .collect();
                        writeln!(out, "        case {case_name}({})", params.join(", ")).unwrap();
                    }
                }
                // Collect unique coding keys (tag + all variant fields).
                let mut key_order: Vec<&'static str> = vec![e.tag_field];
                for v in &e.variants {
                    for f in &v.fields {
                        if !key_order.contains(&f.json_name) {
                            key_order.push(f.json_name);
                        }
                    }
                }
                writeln!(out).unwrap();
                writeln!(out, "        enum CodingKeys: String, CodingKey {{").unwrap();
                for k in &key_order {
                    let prop = swift_escape_ident(&snake_to_camel(k));
                    if prop == *k {
                        writeln!(out, "            case {prop}").unwrap();
                    } else {
                        writeln!(out, "            case {prop} = \"{k}\"").unwrap();
                    }
                }
                writeln!(out, "        }}").unwrap();
                let tag_key = swift_escape_ident(&snake_to_camel(e.tag_field));
                writeln!(out).unwrap();
                writeln!(out, "        init(from decoder: Decoder) throws {{").unwrap();
                writeln!(
                    out,
                    "            let c = try decoder.container(keyedBy: CodingKeys.self)"
                )
                .unwrap();
                writeln!(
                    out,
                    "            let tag = try c.decode(String.self, forKey: .{tag_key})"
                )
                .unwrap();
                writeln!(out, "            switch tag {{").unwrap();
                for v in &e.variants {
                    let case_name = swift_escape_ident(&snake_to_camel(v.tag_value));
                    writeln!(out, "            case \"{}\":", v.tag_value).unwrap();
                    if v.fields.is_empty() {
                        writeln!(out, "                self = .{case_name}").unwrap();
                    } else {
                        let mut args = Vec::new();
                        for f in &v.fields {
                            let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                            match &f.ty {
                                TypeRef::Option(inner)
                                    if matches!(inner.as_ref(), TypeRef::U64String) =>
                                {
                                    writeln!(
                                        out,
                                        "                let {prop} = try U64StringCodec.decodeIfPresent(from: c, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                                TypeRef::Option(inner) => {
                                    writeln!(
                                        out,
                                        "                let {prop} = try c.decodeIfPresent({}.self, forKey: .{prop})",
                                        inner.swift()
                                    )
                                    .unwrap();
                                }
                                TypeRef::U64String => {
                                    writeln!(
                                        out,
                                        "                let {prop} = try U64StringCodec.decode(from: c, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                                _ => {
                                    writeln!(
                                        out,
                                        "                let {prop} = try c.decode({}.self, forKey: .{prop})",
                                        f.ty.swift()
                                    )
                                    .unwrap();
                                }
                            }
                            args.push(format!("{prop}: {prop}"));
                        }
                        writeln!(
                            out,
                            "                self = .{case_name}({})",
                            args.join(", ")
                        )
                        .unwrap();
                    }
                }
                writeln!(out, "            default:").unwrap();
                writeln!(
                    out,
                    "                throw DecodingError.dataCorruptedError(forKey: .{tag_key}, in: c, debugDescription: \"Unknown {} tag \\(tag)\")",
                    e.name
                )
                .unwrap();
                writeln!(out, "            }}").unwrap();
                writeln!(out, "        }}").unwrap();
                writeln!(out).unwrap();
                writeln!(out, "        func encode(to encoder: Encoder) throws {{").unwrap();
                writeln!(
                    out,
                    "            var c = encoder.container(keyedBy: CodingKeys.self)"
                )
                .unwrap();
                writeln!(out, "            switch self {{").unwrap();
                for v in &e.variants {
                    let case_name = swift_escape_ident(&snake_to_camel(v.tag_value));
                    if v.fields.is_empty() {
                        writeln!(out, "            case .{case_name}:").unwrap();
                        writeln!(
                            out,
                            "                try c.encode(\"{}\", forKey: .{tag_key})",
                            v.tag_value
                        )
                        .unwrap();
                    } else {
                        let bindings: Vec<String> = v
                            .fields
                            .iter()
                            .map(|f| swift_escape_ident(&snake_to_camel(f.json_name)))
                            .collect();
                        writeln!(
                            out,
                            "            case let .{case_name}({}):",
                            bindings.join(", ")
                        )
                        .unwrap();
                        writeln!(
                            out,
                            "                try c.encode(\"{}\", forKey: .{tag_key})",
                            v.tag_value
                        )
                        .unwrap();
                        for f in &v.fields {
                            let prop = swift_escape_ident(&snake_to_camel(f.json_name));
                            match &f.ty {
                                TypeRef::Option(inner)
                                    if matches!(inner.as_ref(), TypeRef::U64String) =>
                                {
                                    writeln!(
                                        out,
                                        "                try U64StringCodec.encodeIfPresent({prop}, to: &c, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                                TypeRef::Option(_) => {
                                    writeln!(
                                        out,
                                        "                try c.encodeIfPresent({prop}, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                                TypeRef::U64String => {
                                    writeln!(
                                        out,
                                        "                try U64StringCodec.encode({prop}, to: &c, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                                _ => {
                                    writeln!(
                                        out,
                                        "                try c.encode({prop}, forKey: .{prop})"
                                    )
                                    .unwrap();
                                }
                            }
                        }
                    }
                }
                writeln!(out, "            }}").unwrap();
                writeln!(out, "        }}").unwrap();
                writeln!(out, "    }}").unwrap();
                writeln!(out).unwrap();
            }
        }
    }

    writeln!(out, "}}").unwrap();
    out
}

/// Render deterministic TypeScript types for `@trove/panels` (`packages/panels/src/generated-types.ts`).
pub fn render_typescript(doc: &SchemaDocument) -> String {
    let mut out = String::with_capacity(20 * 1024);
    writeln!(
        out,
        "// GENERATED BY trove-schema-gen (schema v{}) — DO NOT EDIT MANUALLY.",
        doc.version
    )
    .unwrap();
    writeln!(
        out,
        "// Source of truth: crates/trove-ffi/src/ui/schema.rs (Rust trove-ui / trove-ffi DTOs)."
    )
    .unwrap();
    writeln!(
        out,
        "// Native UniFFI high-frequency / resource boundaries kept OUT of JSON:"
    )
    .unwrap();
    writeln!(out, "//   {}", NATIVE_UNIFFI_BOUNDARY_TYPES.join(", ")).unwrap();
    writeln!(out).unwrap();
    writeln!(
        out,
        r#"/**
 * Lossless decimal string encoding of a Rust `u64` peer ID (up to `u64::MAX`).
 */
export type PeerIdString = string;

/**
 * Lossless canonical decimal string encoding of a Rust `u64` (`^(0|[1-9][0-9]*)$`, `0..=u64::MAX`).
 * Matches `trove_ui::u64_decimal_serde` so values above `2^53` never truncate in JS `JSON.parse`.
 */
export type U64String = string;

/**
 * Lossless `ItemPeerVersion` matching `trove_ui::item_version_serde`.
 */
export interface ItemPeerVersion {{
  readonly peer_id: PeerIdString;
  readonly counter: number;
}}
"#
    )
    .unwrap();

    for item in &doc.items {
        match item {
            SchemaItem::Alias(a) => {
                writeln!(out, "/** {} */", a.doc).unwrap();
                writeln!(out, "export type {} = {};", a.name, a.target.ts()).unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::StringEnum(e) => {
                writeln!(out, "/** {} */", e.doc).unwrap();
                let union: Vec<String> = e.values.iter().map(|v| format!("\"{v}\"")).collect();
                writeln!(out, "export type {} = {};", e.name, union.join(" | ")).unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::Struct(s) => {
                writeln!(out, "/** {} */", s.doc).unwrap();
                writeln!(out, "export interface {} {{", s.name).unwrap();
                for f in &s.fields {
                    let q = if f.optional_in_json { "?" } else { "" };
                    writeln!(out, "  readonly {}{}: {};", f.json_name, q, f.ty.ts()).unwrap();
                }
                writeln!(out, "}}").unwrap();
                writeln!(out).unwrap();
            }
            SchemaItem::TaggedEnum(e) => {
                writeln!(out, "/** {} */", e.doc).unwrap();
                writeln!(out, "export type {} =", e.name).unwrap();
                for (idx, v) in e.variants.iter().enumerate() {
                    let semi = if idx + 1 == e.variants.len() { ";" } else { "" };
                    let mut parts = vec![format!("readonly {}: \"{}\"", e.tag_field, v.tag_value)];
                    for f in &v.fields {
                        let q = if f.optional_in_json { "?" } else { "" };
                        parts.push(format!("readonly {}{}: {}", f.json_name, q, f.ty.ts()));
                    }
                    writeln!(out, "  | {{ {} }}{}", parts.join("; "), semi).unwrap();
                }
                writeln!(out).unwrap();
            }
        }
    }

    out
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::ui::session::{PendingWorkMetaWire, PendingWorkSnapshotWire, PendingWorkStatusWire};
    use crate::ui::{UiDispatchDecision, UiSnapshotEnvelope, UiTaskRef};
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use trove_core::ItemPeerVersion;
    use trove_core::library::views::ViewAnchor;
    use trove_ui::{
        ActionCategory, Badge, BadgeTone, Capabilities, ColumnAnchorRestoreSnapshot,
        ColumnAnchorRestoreTarget, ConnectionPhase, ConnectionSnapshot, CoordinatorSnapshot,
        DropEdge, FrozenActionTarget, FrozenWriteTarget, JournalCommandStatus,
        ListColumnPreferences, ListColumnSpec, ListColumnsLayoutSnapshot, ManagementTransportKind,
        MediaItemKind, MediaOpenTarget, MediaPaneBinding, MediaRef, MediaStageClosePhase,
        MediaStageCloseReport, MediaStageSnapshot, OrdinaryJournalEntry, PageRequestDirection,
        PaneReconcileSummary, PendingSaveAsCommand, PendingSaveAsKey, PlaybackIntent,
        PlaybackState, ReadyColumnAnchor, RenderedRowGroup, ResourceBudget, SaveAsCheckpointTicket,
        SectionSnapshot, SyncCommitRecord, SyncCommitState, ThumbnailDerivationKind, ThumbnailKey,
        ThumbnailPixelTier, ThumbnailRequest, UiDebounceDeadline, UiError, UndoToken,
        WorkRatingContext, WorkRatingInput, WorkspaceDebounceSlot,
    };

    fn assert_struct_fields_match_json(
        doc: &SchemaDocument,
        struct_name: &str,
        value: &serde_json::Value,
    ) {
        let obj = value
            .as_object()
            .unwrap_or_else(|| panic!("{struct_name} must serialize as JSON object: {value}"));
        let schema_struct = doc
            .items
            .iter()
            .find_map(|item| match item {
                SchemaItem::Struct(s) if s.name == struct_name => Some(s),
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing struct `{struct_name}` in canonical_schema()"));
        let declared: BTreeSet<&str> = schema_struct.fields.iter().map(|f| f.json_name).collect();
        let required: BTreeSet<&str> = schema_struct
            .fields
            .iter()
            .filter(|f| !f.optional_in_json)
            .map(|f| f.json_name)
            .collect();
        for key in obj.keys() {
            assert!(
                declared.contains(key.as_str()),
                "live Rust struct `{struct_name}` emitted undeclared JSON field `{key}` (declared: {declared:?})"
            );
        }
        for req in required {
            assert!(
                obj.contains_key(req),
                "schema struct `{struct_name}` requires JSON field `{req}` missing from live Rust JSON: {obj:?}"
            );
        }
    }

    #[test]
    fn schema_serde_parity_matches_live_rust_dtos() {
        let doc = canonical_schema();

        assert_struct_fields_match_json(
            &doc,
            "UiError",
            &serde_json::to_value(UiError::unavailable("offline")).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "UiDebounceDeadline",
            &serde_json::to_value(UiDebounceDeadline {
                scheduled_at_ms: 10,
                delay_ms: 180,
                deadline_ms: 190,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "Capabilities",
            &serde_json::to_value(Capabilities::all()).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ConnectionSnapshot",
            &serde_json::to_value(ConnectionSnapshot {
                node_id: "n1".into(),
                workspace_id: "ws1".into(),
                route_generation: 1,
                phase: ConnectionPhase::Connected,
                capabilities: Capabilities::all(),
                capability_ceiling: Capabilities::all(),
                remote_confirmed_watermark: Some("wm-1".into()),
                sync_commits: [(
                    "c1".into(),
                    SyncCommitRecord {
                        commit_id: "c1".into(),
                        state: SyncCommitState::LocalSaved {
                            local_version: vec![ItemPeerVersion {
                                peer_id: u64::MAX,
                                counter: 1,
                            }],
                        },
                        updated_at_ms: 42,
                    },
                )]
                .into_iter()
                .collect(),
                reconciling_commands: Vec::new(),
                last_error: None,
                closed: false,
            })
            .unwrap(),
        );
        let section = SectionSnapshot {
            section_id: "sec-1".into(),
            level: 0,
            group_field: "band".into(),
            group_key: "exact".into(),
            label: "Exact".into(),
            path: vec!["exact".into()],
            continued_from_previous: false,
            total_items: 2,
        };
        assert_struct_fields_match_json(
            &doc,
            "SectionSnapshot",
            &serde_json::to_value(&section).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "RenderedRowGroup",
            &serde_json::to_value(RenderedRowGroup {
                id: "exact".into(),
                group_path: vec!["exact".into()],
                ancestor_headers: vec![section.clone()],
                header: Some(section),
                flat_row_offset: 0,
                row_count: 2,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ColumnAnchorRestoreTarget",
            &serde_json::to_value(ColumnAnchorRestoreTarget {
                directory_identity_key: "dir-1".into(),
                column_index: Some(1),
                row_id: Some("row-1".into()),
                pixel_offset_px: 120,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ColumnAnchorRestoreSnapshot",
            &serde_json::to_value(ColumnAnchorRestoreSnapshot {
                pending_count: 1,
                rounds_used: 2,
                max_rounds: 16,
                ready_anchors: vec![ReadyColumnAnchor {
                    column_index: 1,
                    directory_identity_key: "dir-1".into(),
                    row_id: Some("row-1".into()),
                    pixel_offset_px: 120,
                    fallback: false,
                }],
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ListColumnPreferences",
            &serde_json::to_value(ListColumnPreferences::default()).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "FrozenWriteTarget",
            &serde_json::to_value(FrozenWriteTarget {
                previous_rating100: Some(80),
                target_id: "w1".into(),
                binding_id: None,
                expected_version: Some(vec![ItemPeerVersion {
                    peer_id: 7,
                    counter: 2,
                }]),
                action_key: "work.rate".into(),
                params: serde_json::json!({ "stars": 5 }),
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "UndoToken",
            &serde_json::to_value(UndoToken {
                work_id: "w1".into(),
                restore_rating100: Some(60),
                confirmed_version: vec![ItemPeerVersion {
                    peer_id: 7,
                    counter: 3,
                }],
                original_command_id: "cmd-1".into(),
                retain_playback: true,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "WorkRatingContext",
            &serde_json::to_value(WorkRatingContext {
                work_id: "w1".into(),
                expected_version: vec![ItemPeerVersion {
                    peer_id: 7,
                    counter: 3,
                }],
                previous_rating100: Some(80),
                binding_id: None,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "MediaStageSnapshot",
            &serde_json::to_value(MediaStageSnapshot {
                pane_id: "mp-1".into(),
                open_id: "test-open".into(),
                media_generation: 1,
                active_media_generation: Some(1),
                current_target: Some(MediaOpenTarget {
                    session_id: "vs-1".into(),
                    query_generation: 1,
                    row_id: "r1".into(),
                    title: "Video".into(),
                    work_id: None,
                    artifact_id: None,
                    binding_id: None,
                    file_id: "f1".into(),
                    expected_hash: "h1".into(),
                    expected_size: 42,
                    alias_occurrence: None,
                    media_kind: MediaItemKind::Video,
                }),
                next_image: None,
                previous_image: None,
                needs_sequence: false,
                group_index: Some(0),
                member_index: Some(0),
                playback_state: PlaybackState::Paused,
                playback_intent: PlaybackIntent::Paused,
                position_ms: 0,
                target_position_ms: 2_000,
                restore_pending_position_ms: Some(2_000),
                position_is_explicit: false,
                explicit_seek_epoch: 0,
                first_frame_rendered: false,
                duration_ms: Some(10_000),
                volume: 1.0,
                user_muted: false,
                audio_owner: true,
                effective_muted: false,
                last_rendered_frame_generation: None,
                boundary_notice: None,
                has_prev_page: false,
                has_next_page: false,
                loading_boundary: false,
                boundary_request: None,
                close_phase: MediaStageClosePhase::Idle,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ThumbnailRequest",
            &serde_json::to_value(ThumbnailRequest {
                key: ThumbnailKey {
                    file_hash: "h1".into(),
                    derivation_kind: ThumbnailDerivationKind::VideoPoster,
                    pixel_tier: ThumbnailPixelTier::Small,
                },
                file_id: "f1".into(),
                expected_size: 128,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ResourceBudget",
            &serde_json::to_value(ResourceBudget::default()).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "OutputLease",
            &serde_json::to_value(trove_ui::OutputLease {
                lease_id: "l1".into(),
                key: ThumbnailKey {
                    file_hash: "h1".into(),
                    derivation_kind: ThumbnailDerivationKind::VideoPoster,
                    pixel_tier: ThumbnailPixelTier::Small,
                },
                decoded_bytes: 1024,
                generation: 1,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "CoordinatorSnapshot",
            &serde_json::to_value(CoordinatorSnapshot {
                active_tab_id: "tab-1".into(),
                focused_pane_id: Some("p1".into()),
                active_audio_pane_id: None,
                capabilities: Capabilities::all(),
                active_view_pane_ids: vec!["p1".into()],
                active_media_pane_ids: Vec::new(),
                active_inspector_pane_ids: vec!["p1".into()],
                closed: false,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "PaneReconcileSummary",
            &serde_json::to_value(PaneReconcileSummary::default()).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "OrdinaryJournalEntry",
            &serde_json::to_value(OrdinaryJournalEntry {
                command_id: "cmd-1".into(),
                workspace_id: "ws-1".into(),
                category: ActionCategory::WorkWrite,
                action_key: "work.rate".into(),
                target_entity_id: "w1".into(),
                frozen: FrozenActionTarget {
                    target_entity_id: "w1".into(),
                    binding_id: None,
                    expected_version: None,
                    params: serde_json::json!({}),
                    previous_rating100: None,
                    active_filter_may_exclude: false,
                },
                idempotent_reconcilable: true,
                created_at_ms: 1,
                status: JournalCommandStatus::Pending,
            })
            .unwrap(),
        );
        let max_u64 = u64::MAX;
        let envelope_val = serde_json::to_value(UiSnapshotEnvelope {
            instance_id: "inst-1".into(),
            decision_json: None,
            sequence: max_u64,
            revision: (1u64 << 53) + 1,
            view_revision: 1u64 << 53,
            pending_revision: (1u64 << 53) - 1,
            event_cursor: max_u64,
            generation: max_u64,
            json: "{}".into(),
        })
        .unwrap();
        assert_struct_fields_match_json(&doc, "UiSnapshotEnvelope", &envelope_val);
        assert_eq!(
            envelope_val["sequence"],
            serde_json::json!(max_u64.to_string())
        );
        assert_eq!(
            envelope_val["revision"],
            serde_json::json!(((1u64 << 53) + 1).to_string())
        );
        assert!(envelope_val.get("decision_json").is_none());

        let decision_val = serde_json::to_value(UiDispatchDecision {
            admission: "applied".into(),
            instance_id: "inst-1".into(),
            sequence: max_u64,
            revision: (1u64 << 53) + 1,
            view_revision: 1u64 << 53,
            pending_revision: 0,
            event_cursor: max_u64,
            facts_json: vec!["{\"kind\":\"noop\"}".into()],
        })
        .unwrap();
        assert_struct_fields_match_json(&doc, "UiDispatchDecision", &decision_val);
        assert_eq!(
            decision_val["sequence"],
            serde_json::json!(max_u64.to_string())
        );
        assert_struct_fields_match_json(
            &doc,
            "SaveAsCheckpointTicket",
            &serde_json::to_value(SaveAsCheckpointTicket {
                token: "tok".into(),
                library_identity: "lib".into(),
                key: PendingSaveAsKey::new("ws", None),
                command: PendingSaveAsCommand {
                    command_id: "c".into(),
                    source_item_id: None,
                    new_name: "N".into(),
                    spec: trove_core::library::views::presets::app_builtin_views_with_refs(
                        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
                        trove_ui::driver::CANONICAL_BUILTIN_SIMILAR_SEED.into(),
                    )
                    .into_iter()
                    .next()
                    .unwrap()
                    .spec,
                    awaiting_reconcile: false,
                    reason: None,
                },
            })
            .unwrap(),
        );
        // P1-16 parity checks for ALL fixed structs & omitted-default serialization cases!
        let prefs = ListColumnPreferences::default();
        assert_struct_fields_match_json(
            &doc,
            "ListColumnSpec",
            &serde_json::to_value(&prefs.columns[0]).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ListColumnsLayoutSnapshot",
            &serde_json::to_value(prefs.layout_for_width(480.0)).unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "Badge",
            &serde_json::to_value(Badge {
                key: "rating".into(),
                label: "5★".into(),
                tone: BadgeTone::Accent,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "MediaRef",
            &serde_json::to_value(MediaRef {
                file_id: "f1".into(),
                expected_hash: "h1".into(),
                expected_size: 4096,
                media_type: "video/mp4".into(),
                media_kind: MediaItemKind::Video,
                width: Some(1920),
                height: Some(1080),
                duration_ms: Some(12_000),
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "MediaPaneBinding",
            &serde_json::to_value(MediaPaneBinding {
                title: "Clip".into(),
                row_id: "row-1".into(),
                work_id: Some("w1".into()),
                artifact_id: Some("a1".into()),
                binding_id: Some("b1".into()),
                file_id: "f1".into(),
                expected_hash: "h1".into(),
                expected_size: 1024,
                alias_occurrence: Some("occ-1".into()),
                media_kind: MediaItemKind::Video,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "MediaOpenTarget",
            &serde_json::to_value(MediaOpenTarget {
                session_id: "vs-1".into(),
                query_generation: 1,
                row_id: "r1".into(),
                title: "Video".into(),
                work_id: None,
                artifact_id: None,
                binding_id: None,
                file_id: "f1".into(),
                expected_hash: "h1".into(),
                expected_size: 42,
                alias_occurrence: Some("occ-2".into()),
                media_kind: MediaItemKind::Video,
            })
            .unwrap(),
        );
        // Omitted default fields parity (skip_serializing_if = "Vec::is_empty" / "is_false")
        assert_struct_fields_match_json(
            &doc,
            "RenderedRowGroup",
            &serde_json::to_value(RenderedRowGroup {
                id: "flat".into(),
                group_path: Vec::new(),
                ancestor_headers: Vec::new(),
                header: None,
                flat_row_offset: 0,
                row_count: 1,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "ColumnAnchorRestoreSnapshot",
            &serde_json::to_value(ColumnAnchorRestoreSnapshot {
                pending_count: 0,
                rounds_used: 0,
                max_rounds: 16,
                ready_anchors: Vec::new(),
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "MediaStageCloseReport",
            &serde_json::to_value(MediaStageCloseReport {
                pane_id: "mp-1".into(),
                read_errors: Vec::new(),
                backend_errors: Vec::new(),
                cleanup_errors: Vec::new(),
                coalesced_close_requests: 0,
                skipped_rust_reader_close: false,
            })
            .unwrap(),
        );
        assert_struct_fields_match_json(
            &doc,
            "PaneReconcileSummary",
            &serde_json::to_value(PaneReconcileSummary {
                retirement_errors: vec!["err-1".into()],
                ..PaneReconcileSummary::default()
            })
            .unwrap(),
        );
        // Tagged enum PageRequestDirection exact parity across ALL 4 variants!
        assert_eq!(
            serde_json::to_value(PageRequestDirection::Initial).unwrap(),
            serde_json::json!({ "direction": "initial" })
        );
        assert_eq!(
            serde_json::to_value(PageRequestDirection::Next).unwrap(),
            serde_json::json!({ "direction": "next" })
        );
        assert_eq!(
            serde_json::to_value(PageRequestDirection::Prev).unwrap(),
            serde_json::json!({ "direction": "prev" })
        );
        let relocate = serde_json::to_value(PageRequestDirection::Relocate {
            anchor: ViewAnchor {
                row_id: "row-9".into(),
                last_known_keys: None,
            },
        })
        .unwrap();
        assert_eq!(relocate["direction"], serde_json::json!("relocate"));
        assert_struct_fields_match_json(&doc, "ViewAnchor", &relocate["anchor"]);
        // DropEdge has ONLY left | right | top | bottom (no center)!
        for (edge, wire) in [
            (DropEdge::Left, "left"),
            (DropEdge::Right, "right"),
            (DropEdge::Top, "top"),
            (DropEdge::Bottom, "bottom"),
        ] {
            assert_eq!(serde_json::to_value(edge).unwrap(), serde_json::json!(wire));
        }
        // Verify Swift generator emits `init(from decoder: Decoder)` + `decodeIfPresent` for
        // structs with defaulted non-optional fields!
        let rendered_swift = render_swift(&doc);
        assert!(rendered_swift.contains(
            "self.groupPath = try c.decodeIfPresent([String].self, forKey: .groupPath) ?? []"
        ));
        assert!(rendered_swift.contains("self.readyAnchors = try c.decodeIfPresent([ReadyColumnAnchor].self, forKey: .readyAnchors) ?? []"));
        assert!(rendered_swift.contains("self.skippedRustReaderClose = try c.decodeIfPresent(Bool.self, forKey: .skippedRustReaderClose) ?? false"));
        assert!(rendered_swift.contains(
            "self.audioOwner = try c.decodeIfPresent(Bool.self, forKey: .audioOwner) ?? true"
        ));
        assert!(rendered_swift.contains("self.effectiveMuted = try c.decodeIfPresent(Bool.self, forKey: .effectiveMuted) ?? false"));
        assert!(rendered_swift.contains("self.retirementErrors = try c.decodeIfPresent([String].self, forKey: .retirementErrors) ?? []"));
        assert!(!rendered_swift.contains("case center"));
        assert!(rendered_swift.contains("let fieldKey: String"));
        assert!(rendered_swift.contains("let compactPriority: UInt8"));
        assert!(rendered_swift.contains("let aliasOccurrence: String?"));
        let _ = ListColumnSpec {
            field_key: "work.title".into(),
            label: "Title".into(),
            width: 240.0,
            min_width: 160.0,
            sortable: true,
            compact_priority: 0,
        };
        let _ = ListColumnsLayoutSnapshot {
            is_compact: false,
            show_sticky_header: true,
            available_width: 800.0,
            min_wide_width: 500.0,
            visible_columns: Vec::new(),
            overflow_to_inspector: Vec::new(),
        };
        assert_struct_fields_match_json(
            &doc,
            "PendingWorkSnapshot",
            &serde_json::to_value(PendingWorkSnapshotWire {
                revision: 1,
                cursor: 2,
                entries: vec![PendingWorkMetaWire {
                    task: UiTaskRef {
                        instance_id: "inst-1".into(),
                        session_id: "s".into(),
                        generation: 1,
                        task_id: 7,
                    },
                    status: PendingWorkStatusWire::Queued,
                    sensitive: true,
                    kind: Some("subscribe_feed".into()),
                    privileged: true,
                    irreversible_once_claimed: true,
                    requires_two_phase_ack: false,
                }],
            })
            .unwrap(),
        );

        // Verify key string-enum serde tags too.
        assert_eq!(
            serde_json::to_value(WorkspaceDebounceSlot::Divider).unwrap(),
            serde_json::json!("divider")
        );
        assert_eq!(
            serde_json::to_value(ManagementTransportKind::WebWorkerBridge).unwrap(),
            serde_json::json!("web_worker_bridge")
        );
        assert_eq!(
            serde_json::to_value(WorkRatingInput::Stars { stars: 4 }).unwrap()["kind"],
            serde_json::json!("stars")
        );

        // P1-12: Lossless `U64String` parity & `9007199254740993` (`2^53 + 1`) round-trip
        // across SubscriptionRowState, SubscriptionOpsIntent, and JobRowState!
        const LARGE_REV: u64 = 9_007_199_254_740_993;
        let sub_row = trove_ui::SubscriptionRowState {
            subscription_id: "sub-big-rev".into(),
            revision: LARGE_REV,
            draft: trove_core::library::catalog::SubscriptionDraft {
                kind: trove_core::library::catalog::SubscriptionKind::PublicIdentity,
                title: "Big Rev".into(),
                external_id: trove_core::library::catalog::ExternalId {
                    namespace: "example".into(),
                    value: "creator-1".into(),
                },
                source_provider: "example.provider".into(),
                config: trove_core::library::catalog::SubscriptionConfig {
                    enabled: true,
                    manual_only: false,
                    interval_secs: 3600,
                    filters: Default::default(),
                    route_policy: trove_core::library::catalog::SubscriptionRoute::Direct,
                    execution_node_id: "local".into(),
                    parent_item_id: None,
                    account_ref: None,
                    initial_window: None,
                },
            },
            draft_dirty: true,
            draft_base_revision: Some(LARGE_REV),
            draft_conflict: true,
            server_revision: Some(LARGE_REV + 1),
            next_check_at_ms: None,
            next_run_at_ms: None,
            blocked_reason: None,
            effective_route: trove_ui::EffectiveRouteDisplay {
                source: trove_ui::EffectiveRouteSource::SubscriptionConfig,
                choice: Some(trove_ui::RouteChoiceValue::Direct),
                ready: true,
                unavailable_reason: None,
            },
            active_run_command_id: None,
            active_route_choice: None,
            live_progress: None,
            run_now: None,
            can_withdraw_pending: false,
            can_cancel_active_job: false,
            observation_key: None,
            last_settled_run: None,
            settled_quarantine_count: 0,
            settlement_reconciliation_pending_run_id: None,
            settlement_reconciliation_lagging: false,
            run_history: Vec::new(),
        };
        let sub_row_val = serde_json::to_value(&sub_row).unwrap();
        assert_struct_fields_match_json(&doc, "SubscriptionRowState", &sub_row_val);
        assert_eq!(
            sub_row_val["revision"],
            serde_json::json!("9007199254740993")
        );
        assert_eq!(
            sub_row_val["draft_base_revision"],
            serde_json::json!("9007199254740993")
        );
        assert_eq!(
            sub_row_val["server_revision"],
            serde_json::json!("9007199254740994")
        );
        let sub_row_rt: trove_ui::SubscriptionRowState =
            serde_json::from_value(sub_row_val).unwrap();
        assert_eq!(sub_row_rt.revision, LARGE_REV);
        assert_eq!(sub_row_rt.draft_base_revision, Some(LARGE_REV));
        assert_eq!(sub_row_rt.server_revision, Some(LARGE_REV + 1));

        let run_now_intent = trove_ui::SubscriptionOpsIntent::RunNow {
            request_id: "req-big".into(),
            subscription_id: "sub-big-rev".into(),
            expected_revision: LARGE_REV,
            defer: false,
        };
        let run_now_val = serde_json::to_value(&run_now_intent).unwrap();
        assert_eq!(
            run_now_val["expected_revision"],
            serde_json::json!("9007199254740993")
        );
        let run_now_rt: trove_ui::SubscriptionOpsIntent =
            serde_json::from_value(run_now_val).unwrap();
        assert_eq!(run_now_rt, run_now_intent);

        let withdraw_intent = trove_ui::SubscriptionOpsIntent::WithdrawPendingRunNow {
            subscription_id: "sub-big-rev".into(),
            request_id: "req-big".into(),
            expected_revision: LARGE_REV,
        };
        let withdraw_val = serde_json::to_value(&withdraw_intent).unwrap();
        assert_eq!(
            withdraw_val["expected_revision"],
            serde_json::json!("9007199254740993")
        );
        assert_eq!(
            serde_json::from_value::<trove_ui::SubscriptionOpsIntent>(withdraw_val).unwrap(),
            withdraw_intent
        );

        let job_row = trove_ui::JobRowState {
            run_command_id: "run-big".into(),
            namespace: "trove".into(),
            workspace_id: "ws-1".into(),
            node_id: "local".into(),
            name: "Big Rev Job".into(),
            provider_id: "example.provider".into(),
            origin: None,
            durable_revision: Some(LARGE_REV),
            progress: trove_ui::JobProgressView::default(),
            expanded: false,
            targets: std::collections::BTreeMap::new(),
            next_target_cursor: None,
            has_more_targets: false,
            supports_pause: false,
            supports_resume: false,
            supports_cancel: false,
            supports_retry: false,
            server_can_pause: None,
            server_can_resume: None,
            error_id: None,
        };
        let job_row_val = serde_json::to_value(&job_row).unwrap();
        assert_struct_fields_match_json(&doc, "JobRowState", &job_row_val);
        assert_eq!(
            job_row_val["durable_revision"],
            serde_json::json!("9007199254740993")
        );
        let job_row_rt: trove_ui::JobRowState = serde_json::from_value(job_row_val).unwrap();
        assert_eq!(job_row_rt.durable_revision, Some(LARGE_REV));
    }

    #[test]
    fn generated_swift_and_typescript_schemas_have_zero_drift() {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let repo_root = manifest_dir
            .parent()
            .and_then(|p| p.parent())
            .expect("crates/trove-ffi sits two levels under trove repo root");
        let doc = canonical_schema();

        let expected_swift = render_swift(&doc);
        let swift_path = repo_root.join(SWIFT_OUTPUT_REL_PATH);
        let actual_swift = std::fs::read_to_string(&swift_path).unwrap_or_else(|err| {
            panic!(
                "missing generated Swift schema at {}: {err}; run `trove-schema-gen --write`",
                swift_path.display()
            )
        });
        assert_eq!(
            actual_swift, expected_swift,
            "Swift schema drifted from Rust single-source IR; run `trove-schema-gen --write`"
        );

        let expected_ts = render_typescript(&doc);
        let ts_path = repo_root.join(TS_OUTPUT_REL_PATH);
        let actual_ts = std::fs::read_to_string(&ts_path).unwrap_or_else(|err| {
            panic!(
                "missing generated TypeScript schema at {}: {err}; run `trove-schema-gen --write`",
                ts_path.display()
            )
        });
        assert_eq!(
            actual_ts, expected_ts,
            "TypeScript schema drifted from Rust single-source IR; run `trove-schema-gen --write`"
        );
    }
}
