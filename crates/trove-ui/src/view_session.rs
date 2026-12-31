//! Portable `ViewSession` state machine covering §06 snapshots & intents, bounded 3-page
//! sliding windows, independent forward/backward pagination slots, search lifecycle with
//! readiness awareness, multi-mode switching, `ColumnNavigator`, and device-local List columns.

use crate::{
    error::{MediaItemKind, UiDebounceDeadline, UiError, UiErrorCode, ViewSessionId},
    media_stage::{MediaOpenTarget, MediaSequenceSource},
};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use trove_core::library::{
    ItemQueryScope, ItemReadVersion, ItemVersion,
    views::{
        ActionScope, AppPredicate, AppViewQuery, CursorSortKey, DEFAULT_PAGE_SIZE, DirectoryKey,
        EntryIdentity, FieldFormat, FieldOp, FieldOrigin, FieldRegistry, OrderDirection, OrderKind,
        ScopedOrder, VIEW_SPEC_VERSION, ViewActionSpec, ViewAnchor, ViewFieldDisplay,
        ViewGeneration, ViewLayout, ViewPresentation, ViewRef, ViewSource, ViewSourceKind,
        ViewSpec, validate_view_spec,
    },
};

/// Canonical sort direction alias used by typed `ViewIntent::SortByField`.
pub type SortDirection = OrderDirection;

/// Built-in sidebar & preset view aliases resolved explicitly without passing non-UUID
/// keys to `get_item` (`weft-storage` rejects non-UUID keys with `InvalidArgument`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinViewAlias {
    Subscriptions,
    RecentImports,
    Rated,
    Native,
    ImportedFile,
    Stash,
    Similar,
}

impl BuiltinViewAlias {
    /// Parse a sidebar or preset alias string into its canonical `BuiltinViewAlias`.
    pub fn from_alias(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "subscriptions" => Some(Self::Subscriptions),
            "recent_imports" | "recent-imports" => Some(Self::RecentImports),
            "rated" => Some(Self::Rated),
            "native" => Some(Self::Native),
            "imported-file" | "imported_file" => Some(Self::ImportedFile),
            "stash" => Some(Self::Stash),
            "similar" => Some(Self::Similar),
            _ => None,
        }
    }

    /// Canonical sidebar tab ID matching `crate::workspace::TAB_*`.
    pub const fn canonical_id(self) -> &'static str {
        match self {
            Self::Subscriptions => "subscriptions",
            Self::RecentImports => "recent_imports",
            Self::Rated => "rated",
            Self::Native => "native",
            Self::ImportedFile => "imported-file",
            Self::Stash => "stash",
            Self::Similar => "similar",
        }
    }

    /// Preset ID in `trove_core::library::views::presets::app_builtin_views`.
    pub const fn preset_id(self) -> &'static str {
        match self {
            Self::Subscriptions => "subscriptions",
            Self::RecentImports => "recent_imports",
            Self::Rated => "rated",
            Self::Native => "native",
            Self::ImportedFile => "imported_file",
            Self::Stash => "stash",
            Self::Similar => "similar",
        }
    }

    /// Default directory subroot path for built-in directory mount aliases.
    pub fn default_subroot(self) -> Vec<String> {
        match self {
            Self::ImportedFile => vec!["imported-files".into()],
            Self::Stash => vec!["Stash %2F".into(), "data".into()],
            _ => Vec::new(),
        }
    }

    pub const fn is_directory(self) -> bool {
        matches!(self, Self::Native | Self::ImportedFile | Self::Stash)
    }
}

/// Explicit typed view reference distinguishing persisted UUID items from built-in aliases
/// and ephemeral batch result views.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewReference {
    PersistedItem { item_id: String },
    BuiltinAlias { alias: BuiltinViewAlias },
    Batch { run_command_id: String },
}

impl ViewReference {
    /// Classify a raw `view_id` string strictly by UUID validity or known alias/batch prefix.
    pub fn parse(raw: &str) -> Result<Self, UiError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(UiError::invalid_argument(
                "view reference must not be empty",
            ));
        }
        if uuid::Uuid::parse_str(trimmed).is_ok() {
            return Ok(Self::PersistedItem {
                item_id: trimmed.to_owned(),
            });
        }
        if let Some(alias) = BuiltinViewAlias::from_alias(trimmed) {
            return Ok(Self::BuiltinAlias { alias });
        }
        if let Some(run_id) = trimmed.strip_prefix("batch:")
            && !run_id.trim().is_empty()
        {
            return Ok(Self::Batch {
                run_command_id: run_id.trim().to_owned(),
            });
        }
        Err(UiError::not_found(format!(
            "unknown view reference `{trimmed}` (expected persisted UUID, built-in alias, or batch:<run_id>)"
        )))
    }

    pub fn is_valid_uuid(raw: &str) -> bool {
        uuid::Uuid::parse_str(raw.trim()).is_ok()
    }
}

/// Context attached when opening a "View This Batch" Works view (D06):
/// carries exact deduplicated `work_ids`, exact added/updated `batch_member_ids`
/// (file/artifact IDs imported by this run so an existing Work highlights the newly
/// added member), and pending-sync visibility status.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchViewOpenContext {
    pub run_command_id: String,
    pub work_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub batch_member_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_sync_file_ids: Vec<String>,
    #[serde(default)]
    pub has_pending_sync: bool,
}

/// Construct both the validated batch `ViewSpec` and its rich `BatchViewOpenContext`
/// carrying `batch_member_ids` and pending-sync file IDs (D06).
pub fn build_batch_view_context(
    run_command_id: &str,
    work_ids: &[String],
    batch_member_ids: &[String],
    pending_sync_file_ids: &[String],
) -> Result<(ViewSpec, BatchViewOpenContext), UiError> {
    let spec = build_batch_works_view_spec(run_command_id, work_ids)?;
    let dedup = |vals: &[String]| -> Vec<String> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for raw in vals {
            let trimmed = raw.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_owned()) {
                out.push(trimmed.to_owned());
            }
        }
        out
    };
    let clean_works = dedup(work_ids);
    let clean_members = dedup(batch_member_ids);
    let clean_pending = dedup(pending_sync_file_ids);
    let has_pending_sync = !clean_pending.is_empty();
    let ctx = BatchViewOpenContext {
        run_command_id: run_command_id.trim().to_owned(),
        work_ids: clean_works,
        batch_member_ids: clean_members,
        pending_sync_file_ids: clean_pending,
        has_pending_sync,
    };
    Ok((spec, ctx))
}

/// Return true if `query`'s filter predicate, groups, or sort orders depend on `work.rating100`.
pub fn query_depends_on_rating(query: &AppViewQuery) -> bool {
    if query
        .predicate
        .as_ref()
        .is_some_and(predicate_references_rating)
    {
        return true;
    }
    if query.groups.iter().any(|g| g == "work.rating100") {
        return true;
    }
    query.orders.iter().any(|order| {
        matches!(
            &order.kind,
            OrderKind::Field { field, .. } if field == "work.rating100"
        )
    })
}

fn predicate_references_rating(pred: &AppPredicate) -> bool {
    match pred {
        AppPredicate::All(a) => a.all.iter().any(predicate_references_rating),
        AppPredicate::Any(a) => a.any.iter().any(predicate_references_rating),
        AppPredicate::Not(n) => predicate_references_rating(&n.not),
        AppPredicate::Field(fp) => fp.field == "work.rating100",
        AppPredicate::TimeRange(_) => false,
    }
}

/// Evaluate whether a `work.rating100` value satisfies the rating clauses of `predicate`:
/// - `Some(false)`: definitively excluded by the view's predicate (e.g., rated item in `unrated`,
///   unrated item in `rated`, or rating < 80 in a `>= 80` view).
/// - `Some(true)`: satisfies all rating clauses (and there are no non-rating clauses that could fail).
/// - `None`: indeterminate from rating alone (no rating clause or mixed with non-rating clauses).
pub fn evaluate_rating_predicate_match(
    predicate: Option<&AppPredicate>,
    rating100: Option<i64>,
) -> Option<bool> {
    let pred = predicate?;
    eval_rating_pred(pred, rating100)
}

fn eval_rating_pred(pred: &AppPredicate, rating100: Option<i64>) -> Option<bool> {
    match pred {
        AppPredicate::All(a) => {
            let mut saw_unknown = false;
            for child in &a.all {
                match eval_rating_pred(child, rating100) {
                    Some(false) => return Some(false),
                    Some(true) => {}
                    None => saw_unknown = true,
                }
            }
            if saw_unknown { None } else { Some(true) }
        }
        AppPredicate::Any(a) => {
            let mut saw_unknown = false;
            for child in &a.any {
                match eval_rating_pred(child, rating100) {
                    Some(true) => return Some(true),
                    Some(false) => {}
                    None => saw_unknown = true,
                }
            }
            if saw_unknown { None } else { Some(false) }
        }
        AppPredicate::Not(n) => eval_rating_pred(&n.not, rating100).map(|b| !b),
        AppPredicate::TimeRange(_) => None,
        AppPredicate::Field(fp) => {
            if fp.field != "work.rating100" {
                return None;
            }
            let matched = match fp.op {
                FieldOp::Present => rating100.is_some(),
                FieldOp::Missing => rating100.is_none(),
                FieldOp::Eq => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual == target,
                    _ => false,
                },
                FieldOp::Ne => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual != target,
                    (None, Some(_)) => true,
                    _ => false,
                },
                FieldOp::Gt => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual > target,
                    _ => false,
                },
                FieldOp::Gte => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual >= target,
                    _ => false,
                },
                FieldOp::Lt => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual < target,
                    _ => false,
                },
                FieldOp::Lte => match (rating100, fp.value.as_ref().and_then(|v| v.as_i64())) {
                    (Some(actual), Some(target)) => actual <= target,
                    _ => false,
                },
                FieldOp::In => match (rating100, fp.value.as_ref().and_then(|v| v.as_array())) {
                    (Some(actual), Some(arr)) => arr.iter().any(|v| v.as_i64() == Some(actual)),
                    _ => false,
                },
                FieldOp::Contains => false,
            };
            Some(matched)
        }
    }
}

const MAX_IN_PREDICATE_ITEMS: usize = 128;

/// Construct a validated `Works` `ViewSpec` scoped strictly to an explicit deduplicated
/// list of authorized `work_ids` from a job batch (Wave 3B P1 #18).
pub fn build_batch_works_view_spec(
    run_command_id: &str,
    work_ids: &[String],
) -> Result<ViewSpec, UiError> {
    let trimmed_run = run_command_id.trim();
    if trimmed_run.is_empty() {
        return Err(UiError::invalid_argument(
            "run_command_id must not be empty",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut deduped = Vec::new();
    for raw in work_ids {
        let id = raw.trim();
        if !id.is_empty() && seen.insert(id.to_owned()) {
            deduped.push(id.to_owned());
        }
    }
    if deduped.is_empty() {
        return Err(UiError::invalid_argument(
            "batch view requires at least one authorized work_id",
        ));
    }
    let mut chunks = Vec::new();
    for chunk in deduped.chunks(MAX_IN_PREDICATE_ITEMS) {
        let arr = chunk
            .iter()
            .cloned()
            .map(serde_json::Value::String)
            .collect();
        chunks.push(AppPredicate::field(
            "work.id",
            FieldOp::In,
            serde_json::Value::Array(arr),
        ));
    }
    let predicate = if chunks.len() == 1 {
        chunks.pop().expect("single chunk")
    } else {
        AppPredicate::any(chunks)
    };
    let spec = batch_works_spec(trimmed_run, Some(predicate));
    validate_view_spec(&spec).map_err(|err| UiError::invalid_argument(err.to_string()))?;
    Ok(spec)
}

fn batch_works_spec(trimmed_run: &str, predicate: Option<AppPredicate>) -> ViewSpec {
    let clean_run: String = trimmed_run
        .chars()
        .filter(|ch| !ch.is_control())
        .take(120)
        .collect();
    let name = if clean_run.is_empty() {
        "Imported Works".to_owned()
    } else {
        format!("Imported Works ({clean_run})")
    };
    ViewSpec {
        version: VIEW_SPEC_VERSION,
        name,
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate,
            groups: Vec::new(),
            orders: vec![ScopedOrder::field(
                Vec::<String>::new(),
                "work.latestImport",
                OrderDirection::Desc,
            )],
            group_tz: None,
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![
                ViewFieldDisplay::new("work.title", FieldFormat::Text),
                ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
                ViewFieldDisplay::new("work.mediaCount", FieldFormat::Number),
                ViewFieldDisplay::new("work.latestImport", FieldFormat::Date),
                ViewFieldDisplay::new("work.source", FieldFormat::Badge),
            ],
            inspector: vec![
                "work.title".into(),
                "work.rating100".into(),
                "work.mediaCount".into(),
                "work.latestImport".into(),
                "work.source".into(),
            ],
        },
        actions: vec![
            ViewActionSpec::new("item.open", ActionScope::Row),
            ViewActionSpec::new("item.preview", ActionScope::Row),
            ViewActionSpec::new("work.rate", ActionScope::Row),
        ],
        mount: None,
    }
}

fn deserialize_opt_anchor_row_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum AnchorInput {
        RowId(String),
        Anchor(ViewAnchor),
    }
    let raw = Option::<AnchorInput>::deserialize(deserializer)?;
    Ok(raw.map(|value| match value {
        AnchorInput::RowId(row_id) => row_id,
        AnchorInput::Anchor(anchor) => anchor.row_id,
    }))
}

/// Maximum number of pages resident in memory simultaneously (previous + current + next).
pub const MAX_RESIDENT_PAGES: usize = 3;

/// Maximum bounded search continuation checkpoints retained for backward pagination (P1-15).
pub const MAX_SEARCH_CHECKPOINTS: usize = 128;

/// Maximum bounded per-column continuation checkpoints for bidirectional column scrolling (A02/E02).
pub const MAX_COLUMN_CHECKPOINTS: usize = 1024;

/// Stable descriptor identifying one persistent random order layer in a `ViewSpec` (G02/G03).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RandomOrderRuleDescriptor {
    /// Deterministic rule identity bound to `(scope, seed_fingerprint)`.
    pub rule_key: String,
    pub order_index: usize,
    pub scope: Vec<String>,
    /// Short deterministic fingerprint of the current persistent seed.
    pub seed_fingerprint: String,
}

/// Deterministic short fingerprint for a persistent random order seed.
pub fn random_seed_fingerprint(seed: &str) -> String {
    let hex = blake3::hash(seed.as_bytes()).to_hex();
    hex[..16].to_owned()
}

/// Stable rule key binding a random order layer's grouping `scope` and seed fingerprint.
pub fn random_order_rule_key(scope: &[String], seed: &str) -> String {
    format!(
        "scope:{}:seed:{}",
        scope.join("/"),
        random_seed_fingerprint(seed)
    )
}

/// Enumerate all persistent random order layers declared on `spec` with stable identities (G02/G03).
pub fn random_order_rules_for_spec(spec: &ViewSpec) -> Vec<RandomOrderRuleDescriptor> {
    spec.query
        .orders
        .iter()
        .enumerate()
        .filter_map(|(order_index, order)| match &order.kind {
            OrderKind::Random { seed } => Some(RandomOrderRuleDescriptor {
                rule_key: random_order_rule_key(&order.scope, seed),
                order_index,
                scope: order.scope.clone(),
                seed_fingerprint: random_seed_fingerprint(seed),
            }),
            OrderKind::Field { .. } => None,
        })
        .collect()
}

/// Default page window size matching `trove_core::library::views::DEFAULT_PAGE_SIZE`.
pub const VIEW_PAGE_SIZE: u32 = DEFAULT_PAGE_SIZE;

/// Resolved mount plan context carried separately from `DirectoryKey` for persisted
/// Directory-source views (`ViewStore::open_mount_effective_root` + `page_mount`, P1-04).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryMountContext {
    /// Persisted `trove:view` Item UUID owning or referencing the directory mount.
    pub view_item_id: String,
    /// Effective subroot boundary `DirectoryKey` resolved via `open_mount_effective_root`.
    pub effective_root: DirectoryKey,
    /// Actual compiled `ViewRef` (`id` + `version`, never hardcoded version 1).
    pub view_ref: ViewRef,
    /// Snapshot-bound `ViewGeneration` of the opened mount plan.
    pub generation: ViewGeneration,
}

fn default_initial_direction() -> PageRequestDirection {
    PageRequestDirection::Initial
}

/// Lifecycle phase of a `ViewSession`, distinguishing index preparation and catching-up
/// from genuine zero hits (§04, §06, A04).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewPhase {
    #[default]
    Idle,
    Loading,
    Ready,
    Empty,
    IndexPreparing,
    IndexCatchingUp,
    Disconnected,
    Stale,
    PermissionDenied,
    Error {
        error: UiError,
    },
    Closed,
}

/// Non-destructive notice informing the user of external mutations without jumping the viewport.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "notice", rename_all = "snake_case", deny_unknown_fields)]
pub enum RefreshNotice {
    NewItemsAvailable {
        #[serde(with = "crate::item_read_version_serde")]
        version: ItemReadVersion,
    },
    DefinitionUpdated {
        view_id: String,
    },
    SeedUpdated {
        scope: Vec<String>,
    },
    CursorInvalidated,
}

/// Capability flags computed for the active `ViewSpec` and connection context.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewCapabilities {
    pub can_search: bool,
    pub can_rate: bool,
    pub can_edit_view: bool,
    pub can_rerandomize: bool,
    pub supported_layouts: Vec<ViewLayout>,
}

impl ViewCapabilities {
    pub fn for_source(source: ViewSourceKind, has_random_order: bool) -> Self {
        match source {
            ViewSourceKind::Works => Self {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: has_random_order,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery, ViewLayout::Column],
            },
            ViewSourceKind::Directory => Self {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: false,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery, ViewLayout::Column],
            },
            ViewSourceKind::Similar => Self {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: has_random_order,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery],
            },
            ViewSourceKind::Search => Self {
                can_search: true,
                can_rate: true,
                can_edit_view: false,
                can_rerandomize: false,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery],
            },
            ViewSourceKind::Items => Self {
                can_search: true,
                can_rate: false,
                can_edit_view: true,
                can_rerandomize: has_random_order,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery],
            },
            ViewSourceKind::Subscriptions | ViewSourceKind::Jobs | ViewSourceKind::JobTargets => {
                Self {
                    can_search: false,
                    can_rate: false,
                    can_edit_view: false,
                    can_rerandomize: false,
                    supported_layouts: vec![ViewLayout::List],
                }
            }
        }
    }
}

/// Typed display value inside a `RowFieldValue` distinguishing empty, unauthorized,
/// loading, stale, and failed states (§03).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FieldDisplayValue {
    Text {
        value: String,
    },
    Integer {
        value: i64,
    },
    Boolean {
        value: bool,
    },
    TimestampMs {
        value: i64,
    },
    DurationMs {
        value: i64,
    },
    StringList {
        values: Vec<String>,
    },
    Rating100 {
        value: i64,
    },
    Progress {
        percent: Option<f64>,
        label: String,
        stale: bool,
    },
    Empty,
    Unauthorized,
    Loading,
    Stale,
    Failed {
        message: String,
    },
}

/// One typed field cell attached to a `ViewRow`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowFieldValue {
    pub key: String,
    pub format: FieldFormat,
    pub value: FieldDisplayValue,
}

/// Visual badge attached to a `ViewRow`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Badge {
    pub key: String,
    pub label: String,
    pub tone: BadgeTone,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BadgeTone {
    #[default]
    Neutral,
    Accent,
    Success,
    Warning,
    Error,
}

/// Typed media reference carried by a `ViewRow` for cover thumbnails and opening media.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaRef {
    pub file_id: String,
    pub expected_hash: String,
    pub expected_size: u64,
    pub media_type: String,
    pub media_kind: MediaItemKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
}

/// Authoritative identity binding attached to a `ViewRow` so actions and media opening
/// never infer identity from path, title, hash, or index alone (§03, §07).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowBinding {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_identity: Option<EntryIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_key: Option<DirectoryKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias_occurrence: Option<String>,
    #[serde(default)]
    pub is_directory: bool,
}

/// Executable action descriptor surfaced on a `ViewRow`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AvailableAction {
    pub key: String,
    pub scope: ActionScope,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
}

/// Grouped section header in a `ViewSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SectionSnapshot {
    pub section_id: String,
    pub level: usize,
    pub group_field: String,
    pub group_key: String,
    pub label: String,
    pub path: Vec<String>,
    pub continued_from_previous: bool,
    pub total_items: u64,
}

/// Pre-computed contiguous row bucket with deduplicated multi-level ancestor
/// headers (Sink 6). Hosts render `ancestor_headers` + `header` verbatim without
/// splitting or deduplicating `group_path` in Swift/TS!
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenderedRowGroup {
    pub id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ancestor_headers: Vec<SectionSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<SectionSnapshot>,
    pub flat_row_offset: usize,
    pub row_count: usize,
}

/// Pure projection mapping `sections` + `rows` into contiguous [`RenderedRowGroup`]
/// buckets with deduplicated multi-level `group_path` ancestor headers (Sink 6).
pub fn compute_rendered_groups(
    sections: &[SectionSnapshot],
    rows: &[ViewRow],
) -> Vec<RenderedRowGroup> {
    if rows.is_empty() {
        return Vec::new();
    }
    if sections.is_empty() {
        return vec![RenderedRowGroup {
            id: "flat".into(),
            group_path: Vec::new(),
            ancestor_headers: Vec::new(),
            header: None,
            flat_row_offset: 0,
            row_count: rows.len(),
        }];
    }

    let mut section_by_path: BTreeMap<&[String], &SectionSnapshot> = BTreeMap::new();
    for sec in sections {
        section_by_path.insert(sec.path.as_slice(), sec);
    }

    let any_row_has_group_path = rows.iter().any(|row| !row.group_path.is_empty());
    if !any_row_has_group_path {
        let leaf = sections
            .iter()
            .find(|s| s.level > 0)
            .or_else(|| sections.first());
        let ancestors = if leaf.is_some_and(|s| s.level > 0) {
            sections
                .iter()
                .filter(|s| s.level == 0)
                .take(1)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let id = leaf
            .map(|s| s.path.join("/"))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "section-0".into());
        return vec![RenderedRowGroup {
            id,
            group_path: leaf.map(|s| s.path.clone()).unwrap_or_default(),
            ancestor_headers: ancestors,
            header: leaf.cloned(),
            flat_row_offset: 0,
            row_count: rows.len(),
        }];
    }

    let mut result = Vec::new();
    let mut emitted_ancestor_paths: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    let mut idx = 0usize;
    while idx < rows.len() {
        let group_path = &rows[idx].group_path;
        let start_offset = idx;
        while idx < rows.len() && rows[idx].group_path == *group_path {
            idx += 1;
        }
        let row_count = idx - start_offset;

        let mut ancestor_headers = Vec::new();
        if group_path.len() > 1 {
            for prefix_len in 1..group_path.len() {
                let prefix = &group_path[..prefix_len];
                let level = prefix_len - 1;
                if emitted_ancestor_paths.get(&level).map(Vec::as_slice) != Some(prefix)
                    && let Some(ancestor) = section_by_path.get(prefix)
                {
                    ancestor_headers.push((*ancestor).clone());
                    emitted_ancestor_paths.insert(level, prefix.to_vec());
                }
            }
        }

        let leaf_header = section_by_path
            .get(group_path.as_slice())
            .map(|sec| (*sec).clone())
            .or_else(|| {
                if group_path.is_empty() {
                    None
                } else {
                    Some(SectionSnapshot {
                        section_id: group_path.join("/"),
                        level: group_path.len().saturating_sub(1),
                        group_field: String::new(),
                        group_key: group_path.last().cloned().unwrap_or_default(),
                        label: group_path.last().cloned().unwrap_or_default(),
                        path: group_path.clone(),
                        continued_from_previous: false,
                        total_items: row_count as u64,
                    })
                }
            });

        let id = if group_path.is_empty() {
            format!("flat-{start_offset}")
        } else {
            format!("{}@{start_offset}", group_path.join("/"))
        };
        result.push(RenderedRowGroup {
            id,
            group_path: group_path.clone(),
            ancestor_headers,
            header: leaf_header,
            flat_row_offset: start_offset,
            row_count,
        });
    }
    result
}

/// Maximum automatic continuation paging rounds performed during bounded directory
/// column-anchor cascade recovery (Sink 7, replacing Swift's 16-round polling loop).
pub const MAX_COLUMN_ANCHOR_RESTORE_ROUNDS: u8 = 16;

/// Default trailing-edge logical-clock debounce delay (ms) for debounced search typing (R4).
pub const DEFAULT_SEARCH_DEBOUNCE_MS: u64 = 180;

/// One saved directory column scroll-anchor target submitted for Rust-driven bounded recovery (Sink 7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnAnchorRestoreTarget {
    pub directory_identity_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_index: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_id: Option<String>,
    #[serde(default)]
    pub pixel_offset_px: i64,
}

/// Resolved column anchor emitted by `ViewSession` once the target row has entered
/// the resident window (or after exhausting pages / hitting `MAX_COLUMN_ANCHOR_RESTORE_ROUNDS`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadyColumnAnchor {
    pub column_index: usize,
    pub directory_identity_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_id: Option<String>,
    #[serde(default)]
    pub pixel_offset_px: i64,
    #[serde(default)]
    pub fallback: bool,
}

/// Snapshot of bounded directory column-anchor cascade recovery (Sink 7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnAnchorRestoreSnapshot {
    pub pending_count: usize,
    pub rounds_used: u8,
    pub max_rounds: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ready_anchors: Vec<ReadyColumnAnchor>,
}

/// Deterministic canonical identity key for a Miller column (Sink 7).
pub fn column_directory_identity_key(col: &ColumnState) -> String {
    if let Some(dir_key) = &col.directory_key {
        let mut parts: Vec<String> = Vec::with_capacity(4 + dir_key.groups.len());
        parts.push(dir_key.library.app_id.clone());
        parts.push(dir_key.library.workspace_id.clone());
        parts.push(dir_key.view.clone());
        parts.push(dir_key.node.clone());
        for g in &dir_key.groups {
            parts.push(format!("{g:?}"));
        }
        format!("dir:{}", parts.join("/"))
    } else {
        format!("path:{}:{}", col.column_index, col.path.join("/"))
    }
}

/// Canonical row projection matching §06 `ViewRow`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewRow {
    pub row_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<RowBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort_keys: Vec<CursorSortKey>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<RowFieldValue>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub badges: Vec<Badge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_ref: Option<MediaRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_actions: Vec<AvailableAction>,
    /// File/artifact member IDs highlighted on this row (e.g. newly added member in a batch view, D06).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub highlighted_member_ids: Vec<String>,
    /// Authoritative persisted `rating100` for this row's Work, populated independently of visual
    /// `presentation.fields` so hiding the rating column NEVER corrupts rating/undo semantics (A05/A06).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_rating100: Option<i64>,
    /// Authoritative snapshot `ItemVersion` captured consistently with `current_rating100` for
    /// OCC enforcement on row-level write actions (A05/A06).
    #[serde(
        default,
        with = "crate::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub work_version: Option<ItemVersion>,
}

fn parse_rating_input_from_row_action(
    action_key: &str,
    action_input: Option<&str>,
    payload: Option<&serde_json::Value>,
) -> Result<crate::action_center::WorkRatingInput, UiError> {
    use crate::action_center::WorkRatingInput;

    if matches!(action_key, "work.clearRating" | "work.clear_rating") {
        return Ok(WorkRatingInput::Clear);
    }

    if let Some(val) = payload
        && !val.is_null()
    {
        if let Ok(parsed) = serde_json::from_value::<WorkRatingInput>(val.clone()) {
            return Ok(parsed);
        }
        if val.get("clear").and_then(|v| v.as_bool()) == Some(true) {
            return Ok(WorkRatingInput::Clear);
        }
        if let Some(stars) = val.get("stars").and_then(|v| v.as_u64()) {
            let s = u8::try_from(stars)
                .map_err(|_| UiError::invalid_argument("stars must be between 0 and 5"))?;
            return Ok(if s == 0 {
                WorkRatingInput::Clear
            } else {
                WorkRatingInput::Stars { stars: s }
            });
        }
        if let Some(rating100) = val.get("rating100").and_then(|v| v.as_i64()) {
            return Ok(WorkRatingInput::Exact { rating100 });
        }
        if let Some(n) = val.as_u64() {
            let s = u8::try_from(n)
                .map_err(|_| UiError::invalid_argument("stars must be between 0 and 5"))?;
            return Ok(if s == 0 {
                WorkRatingInput::Clear
            } else {
                WorkRatingInput::Stars { stars: s }
            });
        }
        if let Some(raw) = val.as_str() {
            return parse_rating_input_string(raw);
        }
    }

    if let Some(raw) = action_input
        && !raw.trim().is_empty()
    {
        let trimmed = raw.trim();
        if trimmed.starts_with('{')
            && let Ok(json_val) = serde_json::from_str::<serde_json::Value>(trimmed)
        {
            return parse_rating_input_from_row_action(action_key, None, Some(&json_val));
        }
        if let Ok(parsed) = parse_rating_input_string(trimmed) {
            return Ok(parsed);
        }
    }

    Err(UiError::invalid_argument(
        "rating action requires explicit stars (1..=5), rating100 (0..=100), or clear input",
    ))
}

fn parse_rating_input_string(raw: &str) -> Result<crate::action_center::WorkRatingInput, UiError> {
    use crate::action_center::WorkRatingInput;

    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("clear") || trimmed == "0" {
        return Ok(WorkRatingInput::Clear);
    }
    if let Ok(stars) = trimmed.parse::<u8>()
        && (1..=5).contains(&stars)
    {
        return Ok(WorkRatingInput::Stars { stars });
    }
    if let Some(rest) = trimmed.strip_prefix("stars:")
        && let Ok(stars) = rest.trim().parse::<u8>()
    {
        return Ok(if stars == 0 {
            WorkRatingInput::Clear
        } else {
            WorkRatingInput::Stars { stars }
        });
    }
    if let Some(rest) = trimmed.strip_prefix("rating100:")
        && let Ok(rating100) = rest.trim().parse::<i64>()
    {
        return Ok(WorkRatingInput::Exact { rating100 });
    }
    Err(UiError::invalid_argument(format!(
        "unrecognized rating action input `{trimmed}`"
    )))
}

impl ViewRow {
    /// Return the row's authoritative persisted `rating100` (falling back to projected display
    /// fields only when constructed manually without `current_rating100`).
    pub fn current_rating100(&self) -> Option<i64> {
        self.current_rating100.or_else(|| {
            self.fields.iter().find_map(|field| {
                if matches!(
                    field.key.as_str(),
                    "work.rating100" | "dir.rating100" | "search.rating100"
                ) && let FieldDisplayValue::Rating100 { value } = field.value
                {
                    Some(value)
                } else {
                    None
                }
            })
        })
    }

    /// Build a concrete `ActionCenter` `ActionIntent` for one enabled row-level action declared
    /// in `self.available_actions` so custom view buttons execute through `ActionCenter` with real
    /// write receipts, undo tokens, and OCC conflict handling (A05).
    pub fn build_action_intent(
        &self,
        action_key: &str,
        command_id: String,
        payload: Option<serde_json::Value>,
        expected_version: Option<ItemVersion>,
        active_filter_may_exclude: bool,
    ) -> Result<crate::action_center::ActionIntent, UiError> {
        use crate::action_center::{
            ActionIntent, FrozenActionTarget, canonical_category_for_action_key,
        };

        let Some(action) = self
            .available_actions
            .iter()
            .find(|a| a.key == action_key && a.scope == ActionScope::Row)
        else {
            return Err(UiError::not_found(format!(
                "row `{}` does not expose row action `{action_key}`",
                self.row_id
            )));
        };
        if !action.enabled {
            let reason = action
                .disabled_reason
                .as_deref()
                .unwrap_or("action_disabled");
            return Err(UiError::failed_precondition(format!(
                "row action `{action_key}` is disabled on row `{}`: {reason}",
                self.row_id
            )));
        }

        if matches!(
            action_key,
            "work.rate" | "work.clearRating" | "work.clear_rating"
        ) {
            let work_id = self.work_id.clone().ok_or_else(|| {
                UiError::failed_precondition(format!(
                    "row `{}` has no unique work_id for rating action `{action_key}`",
                    self.row_id
                ))
            })?;
            let input = parse_rating_input_from_row_action(
                action_key,
                action.input.as_deref(),
                payload.as_ref(),
            )?;
            let _ = input.to_rating_patch()?;
            // Always bind OCC strictly from the row's consistent snapshot `work_version` when
            // present (never silently substituting a newer live library head!).
            let bound_expected_version = self.work_version.clone().or(expected_version);
            return Ok(ActionIntent::RateWork {
                command_id,
                work_id,
                binding_id: self.binding.as_ref().and_then(|b| b.binding_id.clone()),
                expected_version: bound_expected_version,
                previous_rating100: self.current_rating100(),
                input,
                active_filter_may_exclude,
            });
        }

        let category = canonical_category_for_action_key(action_key).ok_or_else(|| {
            UiError::unsupported(format!("unregistered row action `{action_key}`"))
        })?;
        let target_entity_id = self
            .work_id
            .clone()
            .or_else(|| self.item_id.clone())
            .unwrap_or_else(|| self.row_id.clone());
        let bound_expected_version = self.work_version.clone().or(expected_version);
        Ok(ActionIntent::Dispatch {
            command_id,
            category,
            action_key: action_key.to_owned(),
            frozen: FrozenActionTarget {
                target_entity_id,
                binding_id: self.binding.as_ref().and_then(|b| b.binding_id.clone()),
                expected_version: bound_expected_version,
                params: payload.unwrap_or_else(|| {
                    action
                        .input
                        .clone()
                        .map(serde_json::Value::String)
                        .unwrap_or(serde_json::Value::Null)
                }),
                previous_rating100: self.current_rating100(),
                active_filter_may_exclude,
            },
            idempotent_reconcilable: true,
        })
    }
}

/// Readiness state returned alongside a search query (A04).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchReadinessPhase {
    #[default]
    Ready,
    Preparing,
    CatchingUp,
}

/// Context captured on `EnterSearch` and restored verbatim on `ExitSearch` (Esc).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRestoreContext {
    pub path: Vec<String>,
    pub query_override: Option<AppViewQuery>,
    pub selection: Option<String>,
    pub anchor: Option<ViewAnchor>,
    pub layout: ViewLayout,
}

/// Search bar UI state kept strictly scoped to a single `ViewSession` (B08).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchUiState {
    pub is_active: bool,
    pub input_expanded: bool,
    pub query_text: String,
    pub readiness: SearchReadinessPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_context: Option<SearchRestoreContext>,
}

mod columns;
mod layout;
mod paging;
mod search;

use columns::update_row_rating_in_place;
pub use columns::{
    ColumnNavigator, ColumnNavigatorSnapshot, ColumnSelectOutcome, ColumnState, OpenedColumnRequest,
};
pub use layout::{ListColumnPreferences, ListColumnSpec, ListColumnsLayoutSnapshot};

/// One resident page stored in the bounded 3-page sliding window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResidentPage {
    pub sections: Vec<SectionSnapshot>,
    pub rows: Vec<ViewRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_cursor: Option<String>,
    pub has_more: bool,
    pub has_previous: bool,
    /// Optional spec-verified persisted `trove:view` OCC version captured on initial page load
    /// when a session was constructed without `start_by_ref` (G02/G03).
    #[serde(
        default,
        with = "crate::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub verified_definition_version: Option<ItemVersion>,
}

/// Direction for a `ViewIntent::RequestPage`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "direction", rename_all = "snake_case", deny_unknown_fields)]
pub enum PageRequestDirection {
    Initial,
    Next,
    Prev,
    Relocate { anchor: ViewAnchor },
}

/// Canonical view snapshot matching §06 `ViewSnapshot`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSnapshot {
    pub session_id: ViewSessionId,
    pub view_id: String,
    pub title: String,
    pub source_kind: ViewSourceKind,
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub revision: u64,
    #[serde(
        default,
        with = "crate::item_read_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub read_version: Option<ItemReadVersion>,
    #[serde(
        default,
        with = "crate::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub definition_version: Option<ItemVersion>,
    pub phase: ViewPhase,
    pub capabilities: ViewCapabilities,
    #[serde(default)]
    pub read_only_ceiling: bool,
    pub layout: ViewLayout,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_sort_field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_sort_direction: Option<SortDirection>,
    pub sections: Vec<SectionSnapshot>,
    /// Pre-computed contiguous row buckets with deduplicated multi-level ancestor headers (Sink 6).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rendered_groups: Vec<RenderedRowGroup>,
    pub rows: Vec<ViewRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ViewAnchor>,
    pub has_previous: bool,
    pub has_next: bool,
    pub resident_page_count: usize,
    pub total_rows: u64,
    pub pending_actions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_notice: Option<RefreshNotice>,
    pub search: SearchUiState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_navigator: Option<ColumnNavigatorSnapshot>,
    /// Bounded directory column-anchor cascade recovery state (Sink 7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_anchor_restore: Option<ColumnAnchorRestoreSnapshot>,
    pub list_columns: ListColumnsLayoutSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_media: Option<MediaOpenTarget>,
    /// Internal playback origin. Keep the query, scope and mount from the same snapshot.
    #[serde(skip)]
    pub media_source: Option<Box<MediaSequenceSource>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_error: Option<UiError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refresh_error: Option<UiError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_context: Option<BatchViewOpenContext>,
    /// Stable descriptors for every persistent random order layer declared on this view (G02/G03).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub random_order_rules: Vec<RandomOrderRuleDescriptor>,
}

impl ViewSnapshot {
    /// Enforce view-level read-only ceiling and capability gates for row action execution.
    pub fn check_row_action_allowed(&self, action_key: &str) -> Result<(), UiError> {
        use crate::action_center::canonical_category_for_action_key;

        let is_write = canonical_category_for_action_key(action_key)
            .is_none_or(|category| category.is_write());
        if self.read_only_ceiling && is_write {
            return Err(UiError::permission_denied(format!(
                "cannot execute mutating row action `{action_key}` while view `{}` is read-only",
                self.view_id
            )));
        }
        if matches!(
            action_key,
            "work.rate"
                | "work.clearRating"
                | "work.clear_rating"
                | "work.undoRating"
                | "work.undo_rating"
                | "rate_work"
        ) && !self.capabilities.can_rate
        {
            return Err(UiError::permission_denied(format!(
                "view `{}` does not allow rating action `{action_key}`",
                self.view_id
            )));
        }
        if matches!(action_key, "view.save" | "view.write" | "view.delete")
            && !self.capabilities.can_edit_view
        {
            return Err(UiError::permission_denied(format!(
                "view `{}` does not allow view write action `{action_key}`",
                self.view_id
            )));
        }
        if action_key == "view.rerandomize" && !self.capabilities.can_rerandomize {
            return Err(UiError::permission_denied(format!(
                "view `{}` does not allow re-randomize action",
                self.view_id
            )));
        }
        Ok(())
    }

    /// Resolve the action target in presentation order: main rows, inspector file, then columns.
    pub fn row_for_action(&self, row_id: &str) -> Result<&ViewRow, UiError> {
        self.rows
            .iter()
            .find(|r| r.row_id == row_id)
            .or_else(|| {
                self.column_navigator.as_ref().and_then(|nav| {
                    nav.inspector_file
                        .as_deref()
                        .filter(|r| r.row_id == row_id)
                        .or_else(|| {
                            nav.columns
                                .iter()
                                .find_map(|c| c.rows.iter().find(|r| r.row_id == row_id))
                        })
                })
            })
            .ok_or_else(|| {
                UiError::not_found(format!(
                    "row `{row_id}` is not present in view snapshot `{}`",
                    self.view_id
                ))
            })
    }

    /// Build a typed `ActionCenter` `ActionIntent` for a row's enabled `available_actions` entry (A05).
    pub fn build_row_action_intent(
        &self,
        row_id: &str,
        action_key: &str,
        command_id: String,
        payload: Option<serde_json::Value>,
        expected_version: Option<ItemVersion>,
        active_filter_may_exclude: bool,
    ) -> Result<crate::action_center::ActionIntent, UiError> {
        self.check_row_action_allowed(action_key)?;
        let row = self.row_for_action(row_id)?;
        row.build_action_intent(
            action_key,
            command_id,
            payload,
            expected_version,
            active_filter_may_exclude,
        )
    }
}

/// Intents driving `ViewSession` (§06).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewIntent {
    ChangeQuery {
        spec: Box<ViewSpec>,
        query_override: Option<AppViewQuery>,
    },
    /// Sort the active view by a registered sortable field, validating against `FieldRegistry`,
    /// toggling Asc/Desc when `direction` is omitted, preserving current anchor, and requerying immediately.
    SortByField {
        field_key: String,
        #[serde(default)]
        direction: Option<SortDirection>,
    },
    /// Atomically restore full view pane context (layout, path, query override, selection, anchor,
    /// and device-local list column preferences) and immediately trigger initial/relocate page query.
    RestoreContext {
        layout: ViewLayout,
        #[serde(default)]
        path: Vec<String>,
        #[serde(default)]
        query_override: Option<Box<AppViewQuery>>,
        #[serde(default)]
        selection: Option<String>,
        #[serde(default, deserialize_with = "deserialize_opt_anchor_row_id")]
        anchor: Option<String>,
        #[serde(default)]
        list_column_prefs: Option<ListColumnPreferences>,
    },
    /// Replace device-local List column preferences cleanly (e.g., on restart hydration).
    SetListColumnPreferences {
        prefs: ListColumnPreferences,
    },
    RequestPage {
        direction: PageRequestDirection,
    },
    Select {
        row_id: Option<String>,
    },
    SetVisible {
        first_visible_row_id: Option<String>,
        visible_row_ids: Vec<String>,
    },
    OpenMedia {
        row_id: String,
        member_index: Option<usize>,
    },
    SetLayout {
        layout: ViewLayout,
    },
    EnterSearch,
    UpdateSearchText {
        text: String,
    },
    /// Update search query text using R4 logical-clock `DebounceSlot` (cancels superseded timers).
    UpdateSearchTextDebounced {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delay_ms: Option<u64>,
    },
    /// Immediately flush any pending debounced search text into an active `ExecuteSearch`.
    FlushSearchDebounce,
    SubmitSearch,
    /// Collapse search box on blur while keeping active search query, results, and anchor (B08).
    CollapseSearchInput,
    /// Esc exits search and restores exact prior `(path, query_override, selection, anchor, layout)`
    /// without closing any split tab (A04, B08).
    ExitSearch,
    ColumnSelectEntry {
        column_index: usize,
        row_id: String,
    },
    ColumnBack,
    ColumnRequestPage {
        column_index: usize,
    },
    /// Request the previous evicted page backward in `column_index`'s bounded 3-page window (A02/E02).
    ColumnRequestPrevPage {
        column_index: usize,
    },
    /// Begin bounded Rust-driven Miller column scroll-anchor cascade recovery (up to 16 rounds, Sink 7).
    BeginColumnAnchorRestore {
        targets: Vec<ColumnAnchorRestoreTarget>,
    },
    /// Acknowledge that the host applied a `ReadyColumnAnchor` for `column_index` (Sink 7).
    AcknowledgeColumnAnchorApplied {
        column_index: usize,
    },
    /// Cancel any in-progress directory column-anchor recovery (Sink 7).
    CancelColumnAnchorRestore,
    SetAvailableWidth {
        width: f64,
    },
    ReorderListColumn {
        from_index: usize,
        to_index: usize,
    },
    ResizeListColumn {
        field_key: String,
        width: f64,
    },
    ExternalChangeObserved {
        #[serde(with = "crate::item_read_version_serde")]
        new_version: ItemReadVersion,
    },
    /// Targeted single-Work invalidation (A06, F02): updates ONLY the matching Work row
    /// across instances while preserving anchor and unrelated rows.
    TargetedWorkInvalidated {
        work_id: String,
        new_rating100: Option<i64>,
        removed_from_filter: bool,
    },
    /// Versioned single-Work invalidation updating BOTH authoritative `current_rating100` AND
    /// `work_version` in place (especially during active search so subsequent actions keep valid OCC).
    TargetedWorkInvalidatedVersioned {
        work_id: String,
        new_rating100: Option<i64>,
        #[serde(
            default,
            with = "crate::item_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        new_version: Option<ItemVersion>,
        removed_from_filter: bool,
    },
    ApplyRefresh,
    PreviewDefinition {
        draft: Box<ViewSpec>,
    },
    SaveDefinition {
        spec: Box<ViewSpec>,
    },
    /// Apply an externally updated view definition (e.g. sibling session persisted a new
    /// re-randomize seed), invalidating stale cursors and refreshing without interrupting playback.
    DefinitionRefreshed {
        view_id: String,
        spec: Box<ViewSpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rerandomized_scope: Option<Vec<String>>,
    },
    /// Atomically apply an externally updated view definition AND its authoritative OCC
    /// `definition_version` across sibling view instances (G02/G03).
    DefinitionVersionedRefreshed {
        view_id: String,
        spec: Box<ViewSpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rerandomized_scope: Option<Vec<String>>,
        #[serde(
            default,
            with = "crate::item_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        definition_version: Option<ItemVersion>,
    },
    /// Update the known OCC `definition_version` for this view definition (G02/G03).
    SetDefinitionVersion {
        #[serde(default, with = "crate::item_version_serde::option")]
        version: Option<ItemVersion>,
    },
    /// Explicitly re-randomize one targeted random order rule layer identified by stable
    /// `rule_key` / `scope` and guarded by OCC `expected_version` (G02/G03).
    ReRandomizeRule {
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order_index: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        new_seed: Option<String>,
        #[serde(
            default,
            with = "crate::item_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        expected_version: Option<ItemVersion>,
    },
    /// Attach or update batch-view highlight & pending-sync context (D06).
    SetBatchContext {
        context: Option<BatchViewOpenContext>,
    },
    /// Enforce or lift a read-only ceiling on this `ViewSession` (blocks write actions such as
    /// `view.rerandomize` before emitting any durable write work).
    SetReadOnlyCeiling {
        read_only: bool,
    },
    /// Set whether this session holds view-definition write authorization.
    SetWriteAuthorization {
        can_write_views: bool,
    },
    RunAction {
        action_key: String,
        row_id: Option<String>,
        command_id: String,
        payload: serde_json::Value,
    },
    ActionSettled {
        command_id: String,
    },
    Reconcile,
    /// Immediately revoke authorization, bump generation, cancel reads, and drop retained rows (P1-16).
    RevokeAuthorization {
        reason: String,
    },
    Close,
}

impl ViewIntent {
    /// Supply entropy once, before recording or dispatching the intent.
    pub fn prepare_random_seed(mut self, allocate: impl FnOnce() -> String) -> Self {
        match &mut self {
            Self::ReRandomizeRule { new_seed, .. } if new_seed.is_none() => {
                *new_seed = Some(allocate());
            }
            Self::RunAction {
                action_key,
                payload,
                ..
            } if matches!(action_key.as_str(), "view.rerandomize" | "rerandomize")
                && (payload.is_object() || payload.is_null())
                && payload.get("new_seed").is_none_or(|v| v.is_null()) =>
            {
                payload["new_seed"] = serde_json::Value::String(allocate());
            }
            _ => {}
        }
        self
    }
}

/// Asynchronous work emitted by `ViewSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewWork {
    QueryPage {
        session_id: ViewSessionId,
        view_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        spec: Box<ViewSpec>,
        scope: ItemQueryScope,
        direction: PageRequestDirection,
        cursor: Option<String>,
        #[serde(default, with = "crate::item_read_version_serde::option")]
        expected_read_version: Option<ItemReadVersion>,
        limit: u32,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        display_fields: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory_mount: Option<Box<DirectoryMountContext>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory_key: Option<DirectoryKey>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        batch_member_ids: Vec<String>,
    },
    /// Persist a fresh random seed for one specific random rule layer on `trove:view` with
    /// stable rule identity + OCC `expected_version` check, invalidate old cursors, and return
    /// the refreshed first page (G02, G03, E05).
    ReRandomizeView {
        session_id: ViewSessionId,
        view_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        command_id: String,
        spec: Box<ViewSpec>,
        order_index: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_rule_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_scope: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_seed: Option<String>,
        #[serde(
            default,
            with = "crate::item_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        expected_version: Option<ItemVersion>,
        new_seed: String,
        scope: ItemQueryScope,
        limit: u32,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        display_fields: Vec<String>,
    },
    ExecuteSearch {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        text: String,
        scope: ItemQueryScope,
        #[serde(default = "default_initial_direction")]
        direction: PageRequestDirection,
        cursor: Option<String>,
        limit: u32,
        /// Last displayed search row ID before a `Next` continuation, enabling seamless
        /// re-anchoring if an in-place rating bumped the search index version (A06/F02).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reanchor_after_row_id: Option<String>,
        /// Target zero-based search page index for `Prev` continuation re-anchoring.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reanchor_page_index: Option<usize>,
    },
    LoadColumnPage {
        session_id: ViewSessionId,
        column_index: usize,
        #[serde(with = "crate::u64_decimal_serde")]
        column_generation: u64,
        path: Vec<String>,
        directory_key: Option<DirectoryKey>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory_mount: Option<Box<DirectoryMountContext>>,
        #[serde(default = "default_initial_direction")]
        direction: PageRequestDirection,
        cursor: Option<String>,
        limit: u32,
    },
    PrefetchWindow {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        row_ids: Vec<String>,
    },
    ResolveOpenMedia {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        row_id: String,
        row_title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        work_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding: Option<Box<RowBinding>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        member_index: Option<usize>,
        scope: ItemQueryScope,
        #[serde(default, with = "crate::item_read_version_serde::option")]
        read_version: Option<ItemReadVersion>,
    },
    PreviewDefinition {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        draft: Box<ViewSpec>,
    },
    /// Logical-clock trailing-edge search debounce timer emitted by R4 `DebounceSlot`.
    SearchDebounceTimer {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        deadline: UiDebounceDeadline,
    },
}

/// Asynchronous replies returned to `ViewSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewReply {
    PageLoaded {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        direction: PageRequestDirection,
        #[serde(with = "crate::item_read_version_serde")]
        read_version: ItemReadVersion,
        page: ResidentPage,
        total_rows: u64,
        anchor_row_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory_mount: Option<Box<DirectoryMountContext>>,
    },
    SearchLoaded {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        #[serde(default = "default_initial_direction")]
        direction: PageRequestDirection,
        readiness: SearchReadinessPhase,
        #[serde(default, with = "crate::item_read_version_serde::option")]
        read_version: Option<ItemReadVersion>,
        page: ResidentPage,
        total_rows: u64,
    },
    ColumnPageLoaded {
        column_index: usize,
        #[serde(with = "crate::u64_decimal_serde")]
        column_generation: u64,
        rows: Vec<ViewRow>,
        next_cursor: Option<String>,
        has_more: bool,
        append: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direction: Option<PageRequestDirection>,
    },
    Failed {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        direction: Option<PageRequestDirection>,
        error: UiError,
    },
    ColumnFailed {
        column_index: usize,
        #[serde(with = "crate::u64_decimal_serde")]
        column_generation: u64,
        error: UiError,
    },
    PrefetchCompleted {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
    },
    MediaResolved {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        target: Box<MediaOpenTarget>,
    },
    MediaResolveFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        row_id: String,
        error: UiError,
    },
    PreviewCompleted {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        row_count: usize,
    },
    /// Durable re-randomize commit succeeded. Post-persist refresh success/failure is reported
    /// separately (`page` vs `refresh_error`) so a refresh error NEVER misreports the durable write!
    ReRandomized {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        persisted_view_id: Option<String>,
        updated_spec: Box<ViewSpec>,
        rerandomized_scope: Vec<String>,
        new_seed: String,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
        #[serde(
            default,
            with = "crate::item_read_version_serde::option",
            skip_serializing_if = "Option::is_none"
        )]
        read_version: Option<ItemReadVersion>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<ResidentPage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        total_rows: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_error: Option<UiError>,
    },
    ReRandomizeFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        command_id: String,
        error: UiError,
    },
    /// Logical-clock debounce timer fired for `SearchDebounceTimer` (R4).
    SearchDebounceFired {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
    },
}

/// Business facts emitted by `ViewSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewFact {
    LayoutChanged {
        layout: ViewLayout,
    },
    PagesEvicted {
        session_id: ViewSessionId,
        evicted_row_ids: Vec<String>,
    },
    SearchExitedRestored {
        session_id: ViewSessionId,
        restored_selection: Option<String>,
    },
    ActionRequested {
        session_id: ViewSessionId,
        command_id: String,
        action_key: String,
        row_id: Option<String>,
    },
    ActionFailed {
        session_id: ViewSessionId,
        command_id: String,
        action_key: String,
        error: UiError,
    },
    /// Emitted once a re-randomize seed is durably persisted to `trove:view` so sibling
    /// sessions on the same view refresh cleanly while active playback is preserved (G02, E05).
    ViewReRandomized {
        session_id: ViewSessionId,
        view_id: String,
        command_id: String,
        scope: Vec<String>,
        new_seed: String,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
    },
    /// Emitted when a rating update excludes a Work from this view's filter predicate while
    /// explicitly preserving any active playback of that Work (A06, F02).
    WorkExcludedByFilter {
        session_id: ViewSessionId,
        work_id: String,
        retain_playback: bool,
    },
    /// Published ONLY after `ResolveOpenMedia` succeeds against live Library/Catalog (P1-17).
    MediaOpenReady {
        target: Box<MediaOpenTarget>,
    },
    MediaOpenFailed {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        row_id: String,
        error: UiError,
    },
    /// Published on `PermissionDenied`/`Unauthenticated` so sibling inspector/media/thumbnail
    /// sessions immediately drop revoked references (P1-16).
    AuthorizationRevoked {
        session_id: ViewSessionId,
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        cleared_row_ids: Vec<String>,
    },
    /// Published when `SortByField` is rejected by `FieldRegistry` or `validate_view_spec`.
    SortRejected {
        session_id: ViewSessionId,
        field_key: String,
        error: UiError,
    },
    /// Emitted when a post-write follow-up query refresh failed after a durable commit succeeded.
    RefreshFailed {
        session_id: ViewSessionId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        error: UiError,
    },
    /// Emitted when bounded column-anchor cascade recovery resolves one column (Sink 7).
    ColumnAnchorReady {
        session_id: ViewSessionId,
        anchor: ReadyColumnAnchor,
    },
    Closed {
        session_id: ViewSessionId,
    },
}

/// Allowlisted metric categories for `ViewSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewMetric {
    PageLoaded,
    SearchCompleted,
    LayoutSwitched,
    ColumnDrilled,
}

/// A replacement window is published only once all its pages share one read version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct PageRecovery {
    forward: bool,
    attempts: u8,
    version: Option<ItemReadVersion>,
    pages: VecDeque<ResidentPage>,
    neighbor: Option<String>,
}

// A mount cursor belongs to one generation. Stage all visible directories together
// so a parent can never resume with a cursor from the previous mount.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ColumnRecovery {
    requested: usize,
    direction: PageRequestDirection,
    mount: Option<DirectoryMountContext>,
    columns: Vec<ColumnState>,
    index: usize,
    target_end: Option<usize>,
}

fn row_anchor(row: &ViewRow) -> ViewAnchor {
    ViewAnchor {
        row_id: row.row_id.clone(),
        last_known_keys: (!row.sort_keys.is_empty()).then(|| row.sort_keys.clone()),
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct PendingColumnAnchorRestore {
    targets: BTreeMap<String, ColumnAnchorRestoreTarget>,
    ready: BTreeMap<usize, ReadyColumnAnchor>,
    last_requested_by_column: BTreeMap<usize, (u64, String, String, usize)>,
    rounds_used: u8,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct PreviousPage {
    cursor: Option<String>,
    // Search and directory page zero have a valid checkpoint with no cursor.
    checkpoint: Option<usize>,
}

/// Portable `rust-state` feature owning one independent view session instance.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ViewSession {
    session_id: ViewSessionId,
    view_id: String,
    spec: ViewSpec,
    query_override: Option<AppViewQuery>,
    scope: ItemQueryScope,
    generation: u64,
    revision: u64,
    read_version: Option<ItemReadVersion>,
    pending_observation: Option<ItemReadVersion>,
    definition_version: Option<ItemVersion>,
    read_only_ceiling: bool,
    can_write_views: bool,
    phase: ViewPhase,
    layout: ViewLayout,
    pages: VecDeque<ResidentPage>,
    total_rows: u64,
    selection: Option<String>,
    anchor: Option<ViewAnchor>,
    visible_row_ids: Vec<String>,
    pending_actions: Vec<String>,
    refresh_notice: Option<RefreshNotice>,
    search: SearchUiState,
    /// Bounded stack of page-start cursors for search backward pagination after eviction (P1-15).
    search_checkpoints: VecDeque<Option<String>>,
    search_checkpoint_base_index: usize,
    search_window_start_index: usize,
    /// Preserved `ColumnNavigator` & directory scope saved while full-library search is active
    /// so exiting search restores exact directory path, columns, selections, and anchors (A02/A04/A07).
    search_saved_column_navigator: Option<ColumnNavigator>,
    search_saved_directory_key: Option<DirectoryKey>,
    /// Marks the underlying non-search view stale when rating mutations occur during active search (A06/F02).
    underlying_view_stale: bool,
    /// True when an in-place rating mutation occurred during the active search snapshot so
    /// opening media verifies live bindings instead of rejecting on library head advance (A06/F02).
    search_rating_mutated: bool,
    /// Bounded stack of page-start cursors for directory views across `Column`/`List`/`Gallery` switches (A02/A07).
    directory_checkpoints: VecDeque<Option<String>>,
    directory_checkpoint_base_index: usize,
    directory_window_start_index: usize,
    directory_mount: Option<DirectoryMountContext>,
    /// Active subdirectory scope synchronized across `Column`, `List`, and `Gallery` modes (A07).
    active_directory_key: Option<DirectoryKey>,
    restored_path: Vec<String>,
    column_navigator: Option<ColumnNavigator>,
    list_column_prefs: ListColumnPreferences,
    search_column_prefs: ListColumnPreferences,
    available_width: f64,
    /// Replaceable slot for query change, search, initial load, refresh, and relocate.
    primary_query_slot: Option<TaskId>,
    recovery: Option<PageRecovery>,
    directory_retries: u8,
    column_recovery: Option<ColumnRecovery>,
    // Keep newly prepended rows behind the refresh notice, even after eviction and Prev.
    browsing_start: Option<ViewAnchor>,
    /// Independent forward page slot deduped by cursor (NEVER cancels `prev_page_slot`).
    next_page_slot: Option<(String, TaskId)>,
    /// Independent backward page slot deduped by cursor (NEVER cancels `next_page_slot`).
    prev_page_slot: Option<(PreviousPage, TaskId)>,
    /// Replaceable prefetch slot.
    row_scope: rust_state::Scope<u64>,
    prefetch_slot: Option<TaskId>,
    /// Replaceable preview slot.
    preview_slot: Option<TaskId>,
    /// Replaceable media open resolution slot.
    media_resolve_slot: Option<TaskId>,
    /// Non-replaceable in-flight durable re-randomize command map (`command_id -> (seq, TaskId)`).
    rerandomize_tasks: BTreeMap<String, (u64, TaskId)>,
    rerandomize_seq: u64,
    applied_rerandomize_seq: u64,
    resolved_media: Option<MediaOpenTarget>,
    media_error: Option<UiError>,
    last_refresh_error: Option<UiError>,
    /// Only workspace-allocated batch panes wait for a separate context.
    /// Direct callers can supply a fully scoped spec without a highlight context.
    deferred_batch_run: Option<String>,
    batch_context: Option<BatchViewOpenContext>,
    search_debounce: rust_state::DebounceSlot<String>,
    pending_column_restore: Option<PendingColumnAnchorRestore>,
    closed: bool,
}

impl ViewSession {
    /// The workspace allocates a session before the host can submit this run's
    /// selected works. Until then the pane has a layout but cannot issue reads.
    pub fn pending_batch(session_id: &str, run_id: &str) -> Self {
        let mut session = Self::new(
            session_id,
            format!("batch:{run_id}"),
            batch_works_spec(run_id, None),
        );
        session.deferred_batch_run = Some(run_id.to_owned());
        session.phase = ViewPhase::Empty;
        session
    }

    pub fn new(session_id: impl Into<String>, view_id: impl Into<String>, spec: ViewSpec) -> Self {
        let layout = spec.presentation.layout;
        let restored_path = match &spec.source {
            ViewSource::Directory { subroot, .. } => subroot.clone(),
            _ => Vec::new(),
        };
        let column_navigator = if spec.source.kind() == ViewSourceKind::Directory {
            Some(ColumnNavigator::new(
                spec.name.clone(),
                restored_path.clone(),
                None,
            ))
        } else {
            None
        };
        let list_column_prefs = ListColumnPreferences::for_spec(&spec);
        Self {
            session_id: session_id.into(),
            view_id: view_id.into(),
            spec,
            query_override: None,
            scope: ItemQueryScope::All,
            generation: 1,
            revision: 0,
            read_version: None,
            pending_observation: None,
            definition_version: None,
            read_only_ceiling: false,
            can_write_views: true,
            phase: ViewPhase::Idle,
            layout,
            pages: VecDeque::new(),
            total_rows: 0,
            selection: None,
            anchor: None,
            visible_row_ids: Vec::new(),
            pending_actions: Vec::new(),
            refresh_notice: None,
            search: SearchUiState::default(),
            search_checkpoints: VecDeque::new(),
            search_checkpoint_base_index: 0,
            search_window_start_index: 0,
            search_saved_column_navigator: None,
            search_saved_directory_key: None,
            underlying_view_stale: false,
            search_rating_mutated: false,
            directory_checkpoints: VecDeque::new(),
            directory_checkpoint_base_index: 0,
            directory_window_start_index: 0,
            directory_mount: None,
            active_directory_key: None,
            restored_path,
            column_navigator,
            list_column_prefs,
            search_column_prefs: ListColumnPreferences::search_results(),
            available_width: 1000.0,
            primary_query_slot: None,
            recovery: None,
            directory_retries: 0,
            column_recovery: None,
            browsing_start: None,
            next_page_slot: None,
            prev_page_slot: None,
            row_scope: rust_state::Scope::default(),
            prefetch_slot: None,
            preview_slot: None,
            media_resolve_slot: None,
            rerandomize_tasks: BTreeMap::new(),
            rerandomize_seq: 0,
            applied_rerandomize_seq: 0,
            resolved_media: None,
            media_error: None,
            last_refresh_error: None,
            deferred_batch_run: None,
            batch_context: None,
            search_debounce: rust_state::DebounceSlot::new(DEFAULT_SEARCH_DEBOUNCE_MS),
            pending_column_restore: None,
            closed: false,
        }
    }

    pub(super) fn evaluate_pending_column_restore(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.search.is_active || matches!(self.phase, ViewPhase::Loading) {
            return;
        }
        let Some(nav) = &self.column_navigator else {
            return;
        };
        if nav.columns.iter().any(|c| c.loading) {
            return;
        }
        let Some(mut pending) = self.pending_column_restore.take() else {
            return;
        };
        let mut columns_to_page_forward: Vec<usize> = Vec::new();
        let mut newly_ready: Vec<ReadyColumnAnchor> = Vec::new();

        for col in &nav.columns {
            let key = column_directory_identity_key(col);
            let matched_key = if pending.targets.contains_key(&key) {
                Some(key.clone())
            } else {
                pending
                    .targets
                    .iter()
                    .find(|(_, target)| target.column_index == Some(col.column_index))
                    .map(|(k, _)| k.clone())
            };
            let Some(target_key) = matched_key else {
                continue;
            };
            let saved = pending.targets.get(&target_key).cloned().expect("present");
            match saved.row_id.as_deref().filter(|id| !id.is_empty()) {
                None => {
                    pending.targets.remove(&target_key);
                    pending.last_requested_by_column.remove(&col.column_index);
                    let anchor = ReadyColumnAnchor {
                        column_index: col.column_index,
                        directory_identity_key: key,
                        row_id: None,
                        pixel_offset_px: saved.pixel_offset_px,
                        fallback: false,
                    };
                    pending.ready.insert(col.column_index, anchor.clone());
                    newly_ready.push(anchor);
                }
                Some(target_row_id) => {
                    if col.rows.iter().any(|r| r.row_id == target_row_id) {
                        pending.targets.remove(&target_key);
                        pending.last_requested_by_column.remove(&col.column_index);
                        let anchor = ReadyColumnAnchor {
                            column_index: col.column_index,
                            directory_identity_key: key,
                            row_id: Some(target_row_id.to_owned()),
                            pixel_offset_px: saved.pixel_offset_px,
                            fallback: false,
                        };
                        pending.ready.insert(col.column_index, anchor.clone());
                        newly_ready.push(anchor);
                    } else if col.has_more && pending.rounds_used < MAX_COLUMN_ANCHOR_RESTORE_ROUNDS
                    {
                        let first_id = col
                            .rows
                            .first()
                            .map(|r| r.row_id.clone())
                            .unwrap_or_default();
                        let last_id = col
                            .rows
                            .last()
                            .map(|r| r.row_id.clone())
                            .unwrap_or_default();
                        let fingerprint = (col.generation, first_id, last_id, col.rows.len());
                        if pending.last_requested_by_column.get(&col.column_index)
                            != Some(&fingerprint)
                        {
                            pending
                                .last_requested_by_column
                                .insert(col.column_index, fingerprint);
                            pending.rounds_used = pending.rounds_used.saturating_add(1);
                            columns_to_page_forward.push(col.column_index);
                        } else {
                            // No-progress page load (identical fingerprint): terminate explicitly
                            // with deterministic fallback so recovery never hangs indefinitely!
                            pending.targets.remove(&target_key);
                            pending.last_requested_by_column.remove(&col.column_index);
                            let anchor = ReadyColumnAnchor {
                                column_index: col.column_index,
                                directory_identity_key: key,
                                row_id: Some(target_row_id.to_owned()),
                                pixel_offset_px: saved.pixel_offset_px,
                                fallback: true,
                            };
                            pending.ready.insert(col.column_index, anchor.clone());
                            newly_ready.push(anchor);
                        }
                    } else {
                        pending.targets.remove(&target_key);
                        pending.last_requested_by_column.remove(&col.column_index);
                        let anchor = ReadyColumnAnchor {
                            column_index: col.column_index,
                            directory_identity_key: key,
                            row_id: Some(target_row_id.to_owned()),
                            pixel_offset_px: saved.pixel_offset_px,
                            fallback: true,
                        };
                        pending.ready.insert(col.column_index, anchor.clone());
                        newly_ready.push(anchor);
                    }
                }
            }
        }

        // Terminate exhausted or unmatched targets explicitly when no paging or shallower
        // progress occurred, preventing `pending_column_restore` from remaining pending forever.
        if columns_to_page_forward.is_empty() && !pending.targets.is_empty() {
            let exhausted = pending.rounds_used >= MAX_COLUMN_ANCHOR_RESTORE_ROUNDS;
            let no_active_progress = newly_ready.is_empty();
            if exhausted || no_active_progress {
                let remaining = std::mem::take(&mut pending.targets);
                pending.last_requested_by_column.clear();
                for (target_key, saved) in remaining {
                    let col_index = saved.column_index.unwrap_or(0);
                    let anchor = ReadyColumnAnchor {
                        column_index: col_index,
                        directory_identity_key: target_key,
                        row_id: saved.row_id,
                        pixel_offset_px: saved.pixel_offset_px,
                        fallback: true,
                    };
                    pending.ready.insert(col_index, anchor.clone());
                    newly_ready.push(anchor);
                }
            }
        }

        let keep = !pending.targets.is_empty() || !pending.ready.is_empty();
        if keep {
            self.pending_column_restore = Some(pending);
        }
        for anchor in newly_ready {
            cx.fact(ViewFact::ColumnAnchorReady {
                session_id: self.session_id.clone(),
                anchor,
            });
        }
        for col_idx in columns_to_page_forward {
            self.request_column_page(&col_idx, cx);
        }
    }

    pub fn batch_context(&self) -> Option<&BatchViewOpenContext> {
        self.batch_context.as_ref()
    }

    pub fn with_batch_context(mut self, context: BatchViewOpenContext) -> Self {
        self.batch_context = Some(context);
        self
    }

    pub fn with_read_only_ceiling(mut self, read_only: bool) -> Self {
        self.read_only_ceiling = read_only;
        self
    }

    pub fn with_write_views(mut self, can_write_views: bool) -> Self {
        self.can_write_views = can_write_views;
        self
    }

    pub fn read_only_ceiling(&self) -> bool {
        self.read_only_ceiling
    }

    pub fn can_write_views(&self) -> bool {
        self.can_write_views
    }

    fn batch_member_ids(&self) -> Vec<String> {
        self.batch_context
            .as_ref()
            .map(|c| c.batch_member_ids.clone())
            .unwrap_or_default()
    }

    pub fn directory_mount(&self) -> Option<&DirectoryMountContext> {
        self.directory_mount.as_ref()
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn spec(&self) -> &ViewSpec {
        &self.spec
    }

    pub fn list_column_preferences(&self) -> &ListColumnPreferences {
        &self.list_column_prefs
    }

    fn editable_list_columns(&mut self) -> &mut Vec<ListColumnSpec> {
        if self.search.is_active {
            return &mut self.search_column_prefs.columns;
        }
        self.list_column_prefs = self
            .list_column_prefs
            .normalized_for_spec(&self.effective_spec());
        &mut self.list_column_prefs.columns
    }

    pub fn with_list_column_preferences(mut self, prefs: ListColumnPreferences) -> Self {
        self.list_column_prefs = prefs;
        self
    }

    pub fn with_scope(mut self, scope: ItemQueryScope) -> Self {
        self.scope = scope;
        self
    }

    pub fn with_definition_version(mut self, version: Option<ItemVersion>) -> Self {
        self.definition_version = version;
        self
    }

    pub fn definition_version(&self) -> Option<&ItemVersion> {
        self.definition_version.as_ref()
    }

    pub fn effective_spec(&self) -> ViewSpec {
        let mut spec = self.spec.clone();
        if let Some(override_q) = &self.query_override {
            spec.query = override_q.clone();
        }
        spec
    }

    fn playback_source(&self, spec: ViewSpec) -> Option<MediaSequenceSource> {
        if self.pages.is_empty() || self.phase == ViewPhase::PermissionDenied {
            return None;
        }
        let scope = self.scope.clone();
        Some(if self.search.is_active {
            MediaSequenceSource::Search {
                query_text: self.search.query_text.clone(),
                scope,
            }
        } else if let Some(context) = &self.batch_context {
            MediaSequenceSource::Batch {
                context: Box::new(context.clone()),
                spec: Box::new(spec),
                scope,
                read_version: self.read_version.clone(),
            }
        } else if matches!(spec.source, ViewSource::Directory { .. }) {
            let mount = self.directory_mount.as_ref()?;
            MediaSequenceSource::Directory {
                view_id: self.view_id.clone(),
                mount: Box::new(mount.clone()),
                directory_key: self
                    .active_directory_key
                    .clone()
                    .unwrap_or_else(|| mount.effective_root.clone()),
                scope,
            }
        } else {
            MediaSequenceSource::View {
                view_id: self.view_id.clone(),
                spec: Box::new(spec),
                scope,
                read_version: self.read_version.clone(),
                batch_member_ids: Vec::new(),
            }
        })
    }

    fn cancel_page_slots(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        self.recovery = None;
        self.directory_retries = 0;
        self.column_recovery = None;
        self.browsing_start = None;
        if let Some((_, id)) = self.next_page_slot.take() {
            cx.cancel(id);
        }
        if let Some((_, id)) = self.prev_page_slot.take() {
            cx.cancel(id);
        }
    }

    // Heads are ordered only within one library epoch.
    fn covers(version: &ItemReadVersion, observed: &ItemReadVersion) -> bool {
        version.epoch == observed.epoch && version.change_head >= observed.change_head
    }

    fn observe_change(&mut self, observed: &ItemReadVersion) {
        if observed.epoch.trim().is_empty()
            || matches!(self.phase, ViewPhase::PermissionDenied)
            || self
                .read_version
                .iter()
                .chain(&self.pending_observation)
                .any(|version| Self::covers(version, observed))
        {
            return;
        }

        // A watch emits its initial state before the first page may have arrived.
        self.pending_observation = Some(observed.clone());
        if self.read_version.is_some()
            && matches!(
                self.refresh_notice,
                None | Some(RefreshNotice::NewItemsAvailable { .. })
            )
        {
            self.refresh_notice = Some(RefreshNotice::NewItemsAvailable {
                version: observed.clone(),
            });
            self.revision = self.revision.saturating_add(1);
        }
    }

    fn accept_read_version(&mut self, version: &ItemReadVersion) {
        self.read_version = Some(version.clone());
        self.reconcile_pending_observation();
    }

    fn reconcile_pending_observation(&mut self) {
        let (Some(version), Some(observed)) = (&self.read_version, &self.pending_observation)
        else {
            return;
        };
        if Self::covers(version, observed) {
            self.pending_observation = None;
        } else if self.refresh_notice.is_none() {
            self.refresh_notice = Some(RefreshNotice::NewItemsAvailable {
                version: observed.clone(),
            });
        }
    }

    fn retire_row_scope(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        self.row_scope.transition(None, cx);
        self.prefetch_slot = None;
        self.media_resolve_slot = None;
    }

    fn bump_generation(&mut self, cx: &mut Context<ViewWork, ViewFact>) -> u64 {
        self.retire_row_scope(cx);
        self.generation = self.generation.saturating_add(1);
        self.revision = self.revision.saturating_add(1);
        self.generation
    }

    fn find_row(&self, row_id: &str) -> Option<&ViewRow> {
        for page in &self.pages {
            if let Some(row) = page.rows.iter().find(|r| r.row_id == row_id) {
                return Some(row);
            }
        }
        if let Some(nav) = &self.column_navigator {
            if let Some(insp) = &nav.inspector_file
                && insp.row_id == row_id
            {
                return Some(insp);
            }
            for col in &nav.columns {
                if let Some(row) = col.rows.iter().find(|r| r.row_id == row_id) {
                    return Some(row);
                }
            }
        }
        None
    }

    fn requested_display_fields(&self, spec: &ViewSpec) -> Vec<String> {
        let registry = FieldRegistry::builtin();
        let source_kind = spec.source.kind();
        let mut keys = BTreeSet::new();
        for f in &spec.presentation.fields {
            if registry.get(source_kind, &f.key).is_some() {
                keys.insert(f.key.clone());
            }
        }
        for key in &spec.presentation.inspector {
            if registry.get(source_kind, key).is_some() {
                keys.insert(key.clone());
            }
        }
        // Only fall back to device-local default columns when the view definition omits
        // an explicit `presentation.fields` list; otherwise strictly honor custom view columns (A05).
        if spec.presentation.fields.is_empty() {
            for col in &self.list_column_prefs.columns {
                if registry.get(source_kind, &col.field_key).is_some() {
                    keys.insert(col.field_key.clone());
                }
            }
        }
        keys.into_iter().collect()
    }

    fn handle_authorization_revoked(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let mut cleared_row_ids = Vec::new();
        for page in &self.pages {
            cleared_row_ids.extend(page.rows.iter().map(|r| r.row_id.clone()));
        }
        if let Some(nav) = &mut self.column_navigator {
            if let Some(insp) = nav.inspector_file.take() {
                cleared_row_ids.push(insp.row_id);
            }
            for col in &mut nav.columns {
                if let Some(task) = col.pending_task.take() {
                    cx.cancel(task);
                }
                if let Some(task) = col.pending_prev_task.take() {
                    cx.cancel(task);
                }
                cleared_row_ids.extend(col.rows.iter().map(|r| r.row_id.clone()));
            }
            nav.columns.clear();
        }
        self.search_saved_column_navigator = None;
        self.search_saved_directory_key = None;
        self.active_directory_key = None;
        cx.cancel_slot(&mut self.primary_query_slot);
        self.cancel_page_slots(cx);
        cx.cancel_slot(&mut self.preview_slot);
        self.search_debounce.cancel(cx);
        self.pending_column_restore = None;
        for (cmd_id, (_, task)) in std::mem::take(&mut self.rerandomize_tasks) {
            cx.cancel(task);
            self.pending_actions.retain(|id| id != &cmd_id);
        }

        let generation = self.bump_generation(cx);
        self.pages.clear();
        self.selection = None;
        self.anchor = None;
        self.visible_row_ids.clear();
        self.total_rows = 0;
        self.read_version = None;
        self.pending_observation = None;
        self.refresh_notice = None;
        self.directory_mount = None;
        self.resolved_media = None;
        self.media_error = None;
        self.search.restore_context = None;
        self.reset_search_checkpoints();
        self.phase = ViewPhase::PermissionDenied;

        cx.fact(ViewFact::AuthorizationRevoked {
            session_id: self.session_id.clone(),
            generation,
            cleared_row_ids,
        });
    }

    fn active_sort_rule(&self) -> (Option<String>, Option<SortDirection>) {
        let effective = self.effective_spec();
        if let Some(root_field) = effective.query.orders.iter().find_map(|order| {
            if order.scope.is_empty()
                && let OrderKind::Field { field, direction } = &order.kind
            {
                Some((field.clone(), *direction))
            } else {
                None
            }
        }) {
            return (Some(root_field.0), Some(root_field.1));
        }
        effective
            .query
            .orders
            .iter()
            .find_map(|order| match &order.kind {
                OrderKind::Field { field, direction } => {
                    Some((Some(field.clone()), Some(*direction)))
                }
                OrderKind::Random { .. } => None,
            })
            .unwrap_or((None, None))
    }

    fn current_path(&self) -> Vec<String> {
        if self.search.is_active {
            return Vec::new();
        }
        if let Some(nav) = &self.column_navigator {
            let nav_path = nav.current_path();
            if !nav_path.is_empty() {
                return nav_path;
            }
        }
        self.restored_path.clone()
    }

    fn has_random_order(&self) -> bool {
        let spec = self.effective_spec();
        spec.query
            .orders
            .iter()
            .any(|o| matches!(o.kind, trove_core::library::views::OrderKind::Random { .. }))
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_rerandomize_rule(
        &mut self,
        command_id: String,
        action_key: String,
        row_id: Option<String>,
        requested_rule_key: Option<String>,
        requested_scope: Option<Vec<String>>,
        requested_index: Option<usize>,
        requested_seed: Option<String>,
        explicit_expected_version: Option<ItemVersion>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        if self.read_only_ceiling || !self.can_write_views {
            cx.fact(ViewFact::ActionFailed {
                session_id: self.session_id.clone(),
                command_id,
                action_key,
                error: UiError::permission_denied(if self.read_only_ceiling {
                    "cannot re-randomize view while read-only ceiling is active"
                } else {
                    "view write authorization is required to re-randomize"
                }),
            });
            return;
        }
        if self.rerandomize_tasks.contains_key(&command_id) {
            return;
        }
        let effective = self.effective_spec();
        let rules = random_order_rules_for_spec(&effective);
        let explicit_target =
            requested_rule_key.is_some() || requested_scope.is_some() || requested_index.is_some();
        if !explicit_target && rules.len() > 1 {
            cx.fact(ViewFact::ActionFailed {
                session_id: self.session_id.clone(),
                command_id,
                action_key,
                error: UiError::invalid_argument(
                    "view has multiple random order rules; specify target rule_key, scope, or order_index",
                ),
            });
            return;
        }
        let selected_rule = if let Some(rule_key) = requested_rule_key.as_deref() {
            rules.iter().find(|r| r.rule_key == rule_key).cloned()
        } else if let Some(scope) = requested_scope.as_ref() {
            rules.iter().find(|r| r.scope == *scope).cloned()
        } else if let Some(idx) = requested_index {
            rules.iter().find(|r| r.order_index == idx).cloned()
        } else {
            rules.first().cloned()
        };

        let Some(selected) = selected_rule else {
            let error = if explicit_target {
                UiError::conflict(
                    "requested random order rule no longer matches current view definition; reload before re-randomizing",
                )
            } else {
                UiError::invalid_argument("view has no random order rule to re-randomize")
            };
            cx.fact(ViewFact::ActionFailed {
                session_id: self.session_id.clone(),
                command_id,
                action_key,
                error,
            });
            return;
        };

        let order_index = selected.order_index;
        let existing_seed = match &effective.query.orders[order_index].kind {
            OrderKind::Random { seed } => seed.clone(),
            _ => String::new(),
        };
        let Some(new_seed) = requested_seed
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != existing_seed)
            .map(str::to_owned)
        else {
            cx.fact(ViewFact::ActionFailed {
                session_id: self.session_id.clone(),
                command_id,
                action_key,
                error: UiError::invalid_argument("re-randomization requires a new seed"),
            });
            return;
        };
        let expected_version =
            explicit_expected_version.or_else(|| self.definition_version.clone());

        if !self.pending_actions.contains(&command_id) {
            self.pending_actions.push(command_id.clone());
        }
        self.revision = self.revision.saturating_add(1);
        cx.fact(ViewFact::ActionRequested {
            session_id: self.session_id.clone(),
            command_id: command_id.clone(),
            action_key,
            row_id,
        });

        self.cancel_page_slots(cx);
        cx.cancel_slot(&mut self.primary_query_slot);
        let generation = self.bump_generation(cx);
        let display_fields = self.requested_display_fields(&effective);
        // Spawn as a NON-REPLACEABLE durable command so rapid re-clicks NEVER
        // cancel or strand an earlier durable write in `pending_actions`!
        self.rerandomize_seq = self.rerandomize_seq.saturating_add(1);
        let seq = self.rerandomize_seq;
        let task = cx.run(ViewWork::ReRandomizeView {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            generation,
            command_id: command_id.clone(),
            spec: Box::new(effective),
            order_index,
            target_rule_key: Some(selected.rule_key),
            target_scope: Some(selected.scope),
            expected_seed: Some(existing_seed),
            expected_version,
            new_seed,
            scope: self.scope.clone(),
            limit: VIEW_PAGE_SIZE,
            display_fields,
        });
        self.rerandomize_tasks.insert(command_id, (seq, task));
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViewExpected {
    Page(u64, PageRequestDirection),
    Search(u64, PageRequestDirection),
    Column(usize, u64, PageRequestDirection),
    Rerandomize(u64, String),
    Prefetch(u64),
    Media(u64, String),
    Preview(u64),
    SearchDebounce(u64),
}
impl Feature for ViewSession {
    type ExpectedReply = ViewExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ViewExpected as E;
        use ViewWork as W;
        match work {
            W::QueryPage {
                generation,
                direction,
                ..
            } => E::Page(*generation, direction.clone()),
            W::ExecuteSearch {
                generation,
                direction,
                ..
            } => E::Search(*generation, direction.clone()),
            W::LoadColumnPage {
                column_index,
                column_generation,
                direction,
                ..
            } => E::Column(*column_index, *column_generation, direction.clone()),
            W::ReRandomizeView {
                generation,
                command_id,
                ..
            } => E::Rerandomize(*generation, command_id.clone()),
            W::PrefetchWindow { generation, .. } => E::Prefetch(*generation),
            W::ResolveOpenMedia {
                generation, row_id, ..
            } => E::Media(*generation, row_id.clone()),
            W::PreviewDefinition { generation, .. } => E::Preview(*generation),
            W::SearchDebounceTimer { generation, .. } => E::SearchDebounce(*generation),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ViewExpected as E;
        use ViewReply as R;
        match (expected, reply) {
            (
                E::Page(g, d),
                R::PageLoaded {
                    generation,
                    direction,
                    ..
                },
            )
            | (
                E::Search(g, d),
                R::SearchLoaded {
                    generation,
                    direction,
                    ..
                },
            )
            | (
                E::Page(g, d) | E::Search(g, d),
                R::Failed {
                    generation,
                    direction: Some(direction),
                    ..
                },
            ) => g == generation && d == direction,
            (
                E::Column(index, g, d),
                R::ColumnPageLoaded {
                    column_index,
                    column_generation,
                    direction: Some(direction),
                    append,
                    ..
                },
            ) => {
                index == column_index
                    && g == column_generation
                    && d == direction
                    && *append == matches!(d, PageRequestDirection::Next)
            }
            (
                E::Column(index, g, _),
                R::ColumnFailed {
                    column_index,
                    column_generation,
                    ..
                },
            ) => index == column_index && g == column_generation,
            (
                E::Rerandomize(g, cmd),
                R::ReRandomized {
                    generation,
                    command_id,
                    ..
                }
                | R::ReRandomizeFailed {
                    generation,
                    command_id,
                    ..
                },
            ) => g == generation && cmd == command_id,
            (E::Media(g, row), R::MediaResolved { generation, target }) => {
                g == generation
                    && target.row_id == *row
                    && target.query_generation == *g
                    && target.session_id == self.session_id
            }
            (
                E::Media(g, row),
                R::MediaResolveFailed {
                    generation, row_id, ..
                },
            ) => g == generation && row == row_id,
            (E::Prefetch(g), R::PrefetchCompleted { generation })
            | (
                E::Preview(g),
                R::PreviewCompleted { generation, .. }
                | R::Failed {
                    generation,
                    direction: None,
                    ..
                },
            ) => g == generation,
            (E::SearchDebounce(g), R::SearchDebounceFired { generation }) => {
                g == generation && self.search_debounce.is_active(id)
            }
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.view_session/v2";

    type Intent = ViewIntent;
    type Reply = ViewReply;
    type Work = ViewWork;
    type Fact = ViewFact;
    type View = ViewSnapshot;
    type Metric = ViewMetric;

    fn view(&self) -> Self::View {
        let (sections, mut rows) = self.stitched_sections_and_rows();
        let has_previous = self.pages.front().is_some_and(|p| p.has_previous);
        let has_next = self.pages.back().is_some_and(|p| p.has_more);
        let effective = self.effective_spec();
        let effective_source = if self.search.is_active {
            ViewSourceKind::Search
        } else {
            self.spec.source.kind()
        };
        let (active_sort_field, active_sort_direction) = self.active_sort_rule();
        let path = self.current_path();
        let mut capabilities =
            ViewCapabilities::for_source(effective_source, self.has_random_order());
        if self.read_only_ceiling {
            capabilities.can_rate = false;
            capabilities.can_edit_view = false;
            capabilities.can_rerandomize = false;
        }
        if !self.can_write_views {
            capabilities.can_edit_view = false;
            capabilities.can_rerandomize = false;
        }
        let apply_action_caps = |row: &mut ViewRow| {
            use crate::action_center::canonical_category_for_action_key;
            for action in &mut row.available_actions {
                if !action.enabled {
                    continue;
                }
                let is_write = canonical_category_for_action_key(&action.key)
                    .is_none_or(|category| category.is_write());
                if self.read_only_ceiling && is_write {
                    action.enabled = false;
                    action.disabled_reason = Some("read_only_ceiling".into());
                } else if matches!(
                    action.key.as_str(),
                    "work.rate"
                        | "work.clearRating"
                        | "work.clear_rating"
                        | "work.undoRating"
                        | "work.undo_rating"
                        | "rate_work"
                ) && !capabilities.can_rate
                {
                    action.enabled = false;
                    action.disabled_reason = Some("rating_not_allowed".into());
                } else if matches!(
                    action.key.as_str(),
                    "view.save" | "view.write" | "view.delete"
                ) && !capabilities.can_edit_view
                {
                    action.enabled = false;
                    action.disabled_reason = Some("view_write_not_allowed".into());
                } else if action.key == "view.rerandomize" && !capabilities.can_rerandomize {
                    action.enabled = false;
                    action.disabled_reason = Some("rerandomize_not_allowed".into());
                }
            }
        };
        for row in &mut rows {
            apply_action_caps(row);
        }
        let random_order_rules = random_order_rules_for_spec(&effective);
        let list_columns = if self.search.is_active {
            self.search_column_prefs
                .layout_for_width(self.available_width)
        } else {
            self.list_column_prefs
                .layout_for_spec_and_width(&effective, self.available_width)
        };
        let mut column_navigator = if self.uses_projected_column()
            && (self.layout == ViewLayout::Column || self.column_navigator.is_some())
        {
            Some(self.projected_column_navigator(&rows, has_previous, has_next))
        } else {
            self.column_navigator
                .as_ref()
                .map(|nav| nav.snapshot(self.available_width))
        };
        if let Some(nav) = &mut column_navigator {
            for col in &mut nav.columns {
                if self.column_recovery.is_some() {
                    col.loading = true;
                }
                for row in &mut col.rows {
                    apply_action_caps(row);
                }
            }
            if let Some(insp) = &mut nav.inspector_file {
                apply_action_caps(insp);
            }
        }
        let rendered_groups = compute_rendered_groups(&sections, &rows);
        let column_anchor_restore =
            self.pending_column_restore
                .as_ref()
                .map(|pending| ColumnAnchorRestoreSnapshot {
                    pending_count: pending.targets.len(),
                    rounds_used: pending.rounds_used,
                    max_rounds: MAX_COLUMN_ANCHOR_RESTORE_ROUNDS,
                    ready_anchors: pending.ready.values().cloned().collect(),
                });
        ViewSnapshot {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            title: self.spec.name.clone(),
            source_kind: effective_source,
            generation: self.generation,
            revision: self.revision,
            read_version: self.read_version.clone(),
            definition_version: self.definition_version.clone(),
            phase: self.phase.clone(),
            capabilities,
            read_only_ceiling: self.read_only_ceiling,
            layout: self.layout,
            path,
            active_sort_field,
            active_sort_direction,
            sections,
            rendered_groups,
            rows,
            selection: self.selection.clone(),
            anchor: self.anchor.clone(),
            has_previous,
            has_next,
            resident_page_count: self.pages.len(),
            total_rows: self.total_rows,
            pending_actions: self.pending_actions.clone(),
            refresh_notice: self.refresh_notice.clone(),
            search: self.search.clone(),
            column_navigator,
            column_anchor_restore,
            list_columns,
            resolved_media: self.resolved_media.clone(),
            media_source: self.playback_source(effective).map(Box::new),
            media_error: self.media_error.clone(),
            last_refresh_error: self.last_refresh_error.clone(),
            batch_context: self.batch_context.clone(),
            random_order_rules,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: ViewReply::PageLoaded { generation, .. },
                ..
            } if *generation == self.generation => vec![ViewMetric::PageLoaded],
            Input::Receive {
                reply: ViewReply::SearchLoaded { generation, .. },
                ..
            } if *generation == self.generation => vec![ViewMetric::SearchCompleted],
            Input::Send(ViewIntent::SetLayout { .. })
                if step
                    .facts
                    .iter()
                    .any(|f| matches!(f, ViewFact::LayoutChanged { .. })) =>
            {
                vec![ViewMetric::LayoutSwitched]
            }
            Input::Send(ViewIntent::ColumnSelectEntry { .. })
                if step.effects.iter().any(|e| {
                    matches!(
                        e,
                        rust_state::Effect::Run {
                            work: ViewWork::LoadColumnPage { .. },
                            ..
                        }
                    )
                }) =>
            {
                vec![ViewMetric::ColumnDrilled]
            }
            _ => Vec::new(),
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed {
            return;
        }
        if self.batch_context.is_none()
            && self.deferred_batch_run.is_some()
            && let Input::Send(intent) = input
            && !matches!(
                intent,
                ViewIntent::SetBatchContext { .. }
                    | ViewIntent::SetReadOnlyCeiling { .. }
                    | ViewIntent::SetWriteAuthorization { .. }
                    | ViewIntent::RevokeAuthorization { .. }
                    | ViewIntent::Close
            )
        {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ViewIntent::ChangeQuery {
                    spec,
                    query_override,
                } => {
                    self.spec = (**spec).clone();
                    self.query_override = query_override.clone();
                    self.refresh_notice = None;
                    let dir = match self.anchor.clone() {
                        Some(anchor) => PageRequestDirection::Relocate { anchor },
                        None => PageRequestDirection::Initial,
                    };
                    self.dispatch_primary_query(dir, cx);
                }
                ViewIntent::SortByField {
                    field_key,
                    direction,
                } => {
                    let effective_source = if self.search.is_active {
                        ViewSourceKind::Search
                    } else {
                        self.spec.source.kind()
                    };
                    let registry = FieldRegistry;
                    let Some(desc) = registry.get(effective_source, field_key) else {
                        let error = UiError::invalid_argument(format!(
                            "field `{field_key}` is not registered for source `{effective_source:?}`"
                        ));
                        cx.fact(ViewFact::SortRejected {
                            session_id: self.session_id.clone(),
                            field_key: field_key.clone(),
                            error,
                        });
                        return;
                    };
                    if desc.origin == FieldOrigin::Live {
                        let error = UiError::invalid_argument(format!(
                            "live field `{field_key}` is not sortable"
                        ));
                        cx.fact(ViewFact::SortRejected {
                            session_id: self.session_id.clone(),
                            field_key: field_key.clone(),
                            error,
                        });
                        return;
                    }
                    if !desc.capabilities.sort {
                        let error = UiError::invalid_argument(format!(
                            "field `{field_key}` does not support sorting"
                        ));
                        cx.fact(ViewFact::SortRejected {
                            session_id: self.session_id.clone(),
                            field_key: field_key.clone(),
                            error,
                        });
                        return;
                    }
                    let current = self.effective_spec();
                    let next_direction = match direction {
                        Some(explicit) => *explicit,
                        None => {
                            let same_root_dir = current.query.orders.iter().find_map(|order| {
                                if order.scope.is_empty()
                                    && let OrderKind::Field { field, direction } = &order.kind
                                    && field == field_key
                                {
                                    Some(*direction)
                                } else {
                                    None
                                }
                            });
                            match same_root_dir {
                                Some(SortDirection::Asc) => SortDirection::Desc,
                                Some(SortDirection::Desc) | None => SortDirection::Asc,
                            }
                        }
                    };
                    let mut next_query = current.query.clone();
                    // Root column sort flattens group partitions so `validate_view_spec`
                    // accepts any sortable member field (e.g. `work.rating100` on `recent_imports`).
                    next_query.groups.clear();
                    next_query.orders = vec![ScopedOrder::field(
                        Vec::<String>::new(),
                        field_key.clone(),
                        next_direction,
                    )];
                    let mut candidate_spec = self.spec.clone();
                    candidate_spec.query = next_query.clone();
                    if let Err(err) = validate_view_spec(&candidate_spec) {
                        cx.fact(ViewFact::SortRejected {
                            session_id: self.session_id.clone(),
                            field_key: field_key.clone(),
                            error: UiError::invalid_argument(err.to_string()),
                        });
                        return;
                    }
                    self.query_override = Some(next_query);
                    self.refresh_notice = None;
                    let dir = match self.anchor.clone() {
                        Some(mut anchor) => {
                            // Clear stale sort keys from the previous ordering so relocation
                            // matches `row_id` cleanly under the new sort order.
                            anchor.last_known_keys = None;
                            self.anchor = Some(anchor.clone());
                            PageRequestDirection::Relocate { anchor }
                        }
                        None => PageRequestDirection::Initial,
                    };
                    self.dispatch_primary_query(dir, cx);
                }
                ViewIntent::RestoreContext {
                    layout,
                    path,
                    query_override,
                    selection,
                    anchor,
                    list_column_prefs,
                } => {
                    let supported = ViewCapabilities::for_source(
                        self.spec.source.kind(),
                        self.has_random_order(),
                    )
                    .supported_layouts;
                    if supported.contains(layout) {
                        self.layout = *layout;
                    }
                    self.restored_path = path.clone();
                    self.active_directory_key = None;
                    if let Some(prefs) = list_column_prefs {
                        self.list_column_prefs = prefs.clone();
                    }
                    if let Some(override_q) = query_override {
                        let mut candidate = self.spec.clone();
                        candidate.query = (**override_q).clone();
                        if validate_view_spec(&candidate).is_ok() {
                            self.query_override = Some((**override_q).clone());
                        }
                    } else {
                        self.query_override = None;
                    }
                    if matches!(self.spec.source, ViewSource::Directory { .. })
                        && (self.layout == ViewLayout::Column || !path.is_empty())
                    {
                        let title = path
                            .last()
                            .cloned()
                            .unwrap_or_else(|| self.spec.name.clone());
                        if let Some(nav) = &mut self.column_navigator {
                            if let Some(root) = nav.columns.first_mut() {
                                root.path = path.clone();
                                root.title = title;
                            }
                            nav.columns.truncate(1);
                            nav.inspector_file = None;
                        } else if self.layout == ViewLayout::Column {
                            self.column_navigator =
                                Some(ColumnNavigator::new(title, path.clone(), None));
                        }
                    }
                    self.selection = selection.clone();
                    self.anchor = anchor.as_ref().map(|row_id| ViewAnchor {
                        row_id: row_id.clone(),
                        last_known_keys: self
                            .find_row(row_id)
                            .filter(|row| !row.sort_keys.is_empty())
                            .map(|row| row.sort_keys.clone()),
                    });
                    self.refresh_notice = None;
                    let dir = match self.anchor.clone() {
                        Some(anchor) => PageRequestDirection::Relocate { anchor },
                        None => PageRequestDirection::Initial,
                    };
                    self.dispatch_primary_query(dir, cx);
                }
                ViewIntent::SetListColumnPreferences { prefs } => {
                    self.list_column_prefs = prefs.clone();
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::RequestPage { direction } => match direction {
                    PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                        if self.search.is_active {
                            self.dispatch_search(None, cx);
                        } else {
                            self.dispatch_primary_query(direction.clone(), cx);
                        }
                    }
                    PageRequestDirection::Next => {
                        self.request_next_page(cx);
                    }
                    PageRequestDirection::Prev => {
                        self.request_prev_page(cx);
                    }
                },
                ViewIntent::Select { row_id } => {
                    self.selection = row_id.clone();
                    if let Some(id) = row_id
                        && let Some(row) = self.find_row(id)
                    {
                        self.anchor = Some(ViewAnchor {
                            row_id: row.row_id.clone(),
                            last_known_keys: (!row.sort_keys.is_empty())
                                .then(|| row.sort_keys.clone()),
                        });
                    }
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::SetVisible {
                    first_visible_row_id,
                    visible_row_ids,
                } => {
                    self.visible_row_ids = visible_row_ids.clone();
                    if let Some(first_id) = first_visible_row_id
                        && let Some(row) = self.find_row(first_id)
                    {
                        self.anchor = Some(ViewAnchor {
                            row_id: row.row_id.clone(),
                            last_known_keys: (!row.sort_keys.is_empty())
                                .then(|| row.sort_keys.clone()),
                        });
                    }
                    if let Some(id) = self.prefetch_slot {
                        self.row_scope.retire(id);
                    }
                    if !visible_row_ids.is_empty() {
                        self.row_scope.transition(Some(self.generation), cx);
                        let id = cx.run_latest(
                            &mut self.prefetch_slot,
                            ViewWork::PrefetchWindow {
                                session_id: self.session_id.clone(),
                                generation: self.generation,
                                row_ids: visible_row_ids.clone(),
                            },
                        );
                        self.row_scope.track(id);
                    } else {
                        cx.cancel_slot(&mut self.prefetch_slot);
                    }
                }
                ViewIntent::OpenMedia {
                    row_id,
                    member_index,
                } => {
                    if let Some(id) = self.media_resolve_slot.take() {
                        self.row_scope.retire(id);
                        cx.cancel(id);
                    }
                    self.resolved_media = None;
                    self.media_error = None;
                    let Some(row) = self.find_row(row_id).cloned() else {
                        let error = UiError::not_found(format!(
                            "row `{row_id}` is not present in the current view snapshot"
                        ));
                        self.media_error = Some(error.clone());
                        self.revision = self.revision.saturating_add(1);
                        cx.fact(ViewFact::MediaOpenFailed {
                            session_id: self.session_id.clone(),
                            generation: self.generation,
                            row_id: row_id.clone(),
                            error,
                        });
                        return;
                    };
                    self.row_scope.transition(Some(self.generation), cx);
                    let id = cx.run_latest(
                        &mut self.media_resolve_slot,
                        ViewWork::ResolveOpenMedia {
                            session_id: self.session_id.clone(),
                            generation: self.generation,
                            row_id: row.row_id,
                            row_title: row.title,
                            work_id: row.work_id,
                            item_id: row.item_id,
                            binding: row.binding.map(Box::new),
                            member_index: *member_index,
                            scope: self.scope.clone(),
                            // When a rating mutated in place during active search, verify live
                            // binding/file identity without rejecting solely on library head advance (A06/F02).
                            read_version: if self.search.is_active && self.search_rating_mutated {
                                None
                            } else {
                                self.read_version.clone()
                            },
                        },
                    );
                    self.row_scope.track(id);
                }
                ViewIntent::SetLayout { layout } => self.switch_layout(layout, cx),
                ViewIntent::EnterSearch => self.enter_search(cx),
                ViewIntent::UpdateSearchText { text } => {
                    self.search_debounce.cancel(cx);
                    self.update_search_text(text, cx);
                }
                ViewIntent::UpdateSearchTextDebounced { text, delay_ms } => {
                    if let Some(delay) = delay_ms {
                        self.search_debounce.set_delay_ms(*delay);
                    }
                    if self.search.restore_context.is_none() {
                        let path = self.current_path();
                        self.search.restore_context = Some(SearchRestoreContext {
                            path,
                            query_override: self.query_override.clone(),
                            selection: self.selection.clone(),
                            anchor: self.anchor.clone(),
                            layout: self.layout,
                        });
                        self.cancel_column_tasks(cx);
                        self.search_saved_column_navigator = self.column_navigator.clone();
                        self.search_saved_directory_key = self.active_directory_key.clone();
                    }
                    self.search.input_expanded = true;
                    self.search.query_text = text.clone();
                    self.revision = self.revision.saturating_add(1);
                    let session_id = self.session_id.clone();
                    let generation = self.generation;
                    self.search_debounce.schedule(text.clone(), cx, |deadline| {
                        ViewWork::SearchDebounceTimer {
                            session_id,
                            generation,
                            deadline: deadline.into(),
                        }
                    });
                }
                ViewIntent::FlushSearchDebounce => {
                    if let Some(pending_text) = self.search_debounce.flush(cx) {
                        self.update_search_text(&pending_text, cx);
                    }
                }
                ViewIntent::SubmitSearch => {
                    if let Some(pending_text) = self.search_debounce.flush(cx) {
                        self.search.query_text = pending_text;
                    }
                    if !self.search.query_text.trim().is_empty() {
                        self.search.is_active = true;
                        self.dispatch_search(None, cx);
                    }
                }
                ViewIntent::CollapseSearchInput => {
                    // Blur hides the input field while keeping active query, results, selection, and anchor (B08)!
                    self.search.input_expanded = false;
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::ExitSearch => {
                    self.search_debounce.cancel(cx);
                    self.exit_search(cx);
                }
                ViewIntent::ColumnSelectEntry {
                    column_index,
                    row_id,
                } => self.select_column_entry(column_index, row_id, cx),
                ViewIntent::ColumnBack => self.column_back(cx),
                ViewIntent::ColumnRequestPage { column_index } => {
                    self.request_column_page(column_index, cx)
                }
                ViewIntent::ColumnRequestPrevPage { column_index } => {
                    self.request_prev_column_page(column_index, cx)
                }
                ViewIntent::BeginColumnAnchorRestore { targets } => {
                    let mut map = BTreeMap::new();
                    for target in targets {
                        if !target.directory_identity_key.trim().is_empty() {
                            map.insert(target.directory_identity_key.clone(), target.clone());
                        }
                    }
                    self.pending_column_restore = if map.is_empty() {
                        None
                    } else {
                        Some(PendingColumnAnchorRestore {
                            targets: map,
                            ready: BTreeMap::new(),
                            last_requested_by_column: BTreeMap::new(),
                            rounds_used: 0,
                        })
                    };
                    self.revision = self.revision.saturating_add(1);
                    self.evaluate_pending_column_restore(cx);
                }
                ViewIntent::AcknowledgeColumnAnchorApplied { column_index } => {
                    if let Some(pending) = &mut self.pending_column_restore {
                        pending.ready.remove(column_index);
                        if pending.targets.is_empty() && pending.ready.is_empty() {
                            self.pending_column_restore = None;
                        }
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::CancelColumnAnchorRestore => {
                    if self.pending_column_restore.take().is_some() {
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::SetAvailableWidth { width } => {
                    if width.is_finite() && *width > 0.0 {
                        // NEVER mutates `self.list_column_prefs` (A08)!
                        self.available_width = *width;
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::ReorderListColumn {
                    from_index,
                    to_index,
                } => {
                    let columns = self.editable_list_columns();
                    let len = columns.len();
                    if *from_index < len && *to_index < len && from_index != to_index {
                        let col = columns.remove(*from_index);
                        columns.insert(*to_index, col);
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::ResizeListColumn { field_key, width } => {
                    if width.is_finite()
                        && let Some(col) = self
                            .editable_list_columns()
                            .iter_mut()
                            .find(|c| c.field_key == *field_key)
                    {
                        col.width = width.max(col.min_width);
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::ExternalChangeObserved { new_version } => {
                    self.observe_change(new_version);
                }
                ViewIntent::TargetedWorkInvalidated {
                    work_id,
                    new_rating100,
                    removed_from_filter,
                }
                | ViewIntent::TargetedWorkInvalidatedVersioned {
                    work_id,
                    new_rating100,
                    removed_from_filter,
                    ..
                } => {
                    let new_version = match intent {
                        ViewIntent::TargetedWorkInvalidatedVersioned { new_version, .. } => {
                            new_version.as_ref()
                        }
                        _ => None,
                    };
                    // When full-library search is active, search hits do NOT inherit the underlying
                    // view's rating filter predicate (A06/F02). Update matching rows in place
                    // without dropping rows or changing search order, and mark the underlying view
                    // stale so exiting search cleanly refreshes it against its own query.
                    let spec_shows_rating = self.spec.presentation.fields.is_empty()
                        || self.spec.presentation.fields.iter().any(|f| {
                            matches!(
                                f.key.as_str(),
                                "work.rating100" | "dir.rating100" | "search.rating100"
                            )
                        });
                    if self.search.is_active {
                        let mut touched = false;
                        for page in &mut self.pages {
                            for row in &mut page.rows {
                                if update_row_rating_in_place(
                                    row,
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    true,
                                ) {
                                    touched = true;
                                }
                            }
                        }
                        if let Some(nav) = &mut self.search_saved_column_navigator {
                            for col in &mut nav.columns {
                                col.update_work_rating_in_place(
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    spec_shows_rating,
                                );
                            }
                            if let Some(insp) = &mut nav.inspector_file {
                                update_row_rating_in_place(
                                    insp,
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    spec_shows_rating,
                                );
                            }
                        }
                        self.underlying_view_stale = true;
                        self.search_rating_mutated = true;
                        if touched {
                            self.revision = self.revision.saturating_add(1);
                        }
                        return;
                    }

                    // Authoritatively evaluate this view's filter predicate & sort rules for rating
                    // changes while preserving neighbor anchor and active playback (A06, F02).
                    let effective = self.effective_spec();
                    let rating_sensitive = query_depends_on_rating(&effective.query);
                    let predicate_match = evaluate_rating_predicate_match(
                        effective.query.predicate.as_ref(),
                        *new_rating100,
                    );
                    let excluded = *removed_from_filter || predicate_match == Some(false);

                    let flat_rows: Vec<(String, Option<String>, Vec<CursorSortKey>)> = self
                        .pages
                        .iter()
                        .flat_map(|p| {
                            p.rows
                                .iter()
                                .map(|r| (r.row_id.clone(), r.work_id.clone(), r.sort_keys.clone()))
                        })
                        .collect();
                    let present_index = flat_rows
                        .iter()
                        .position(|(_, wid, _)| wid.as_deref() == Some(work_id.as_str()));

                    let mut touched = false;
                    if excluded {
                        if let Some(removed_idx) = present_index {
                            touched = true;
                            // Preserve a surviving neighbor anchor if anchor/selection pointed at the excluded work.
                            let anchor_points_to_removed = self.anchor.as_ref().is_some_and(|a| {
                                flat_rows.iter().any(|(rid, wid, _)| {
                                    rid == &a.row_id && wid.as_deref() == Some(work_id.as_str())
                                })
                            });
                            if anchor_points_to_removed {
                                let neighbor = flat_rows
                                    .iter()
                                    .skip(removed_idx + 1)
                                    .find(|(_, wid, _)| wid.as_deref() != Some(work_id.as_str()))
                                    .or_else(|| {
                                        flat_rows.iter().take(removed_idx).rev().find(
                                            |(_, wid, _)| wid.as_deref() != Some(work_id.as_str()),
                                        )
                                    });
                                self.anchor = neighbor.map(|(rid, _, keys)| ViewAnchor {
                                    row_id: rid.clone(),
                                    last_known_keys: (!keys.is_empty()).then(|| keys.clone()),
                                });
                            }
                            if self.selection.as_ref().is_some_and(|sel| {
                                flat_rows.iter().any(|(rid, wid, _)| {
                                    rid == sel && wid.as_deref() == Some(work_id.as_str())
                                })
                            }) {
                                self.selection = None;
                            }

                            let mut removed_count: u64 = 0;
                            for page in &mut self.pages {
                                let before = page.rows.len();
                                page.rows
                                    .retain(|row| row.work_id.as_deref() != Some(work_id.as_str()));
                                removed_count = removed_count
                                    .saturating_add(before.saturating_sub(page.rows.len()) as u64);
                            }
                            self.pages.retain(|p| !p.rows.is_empty());
                            self.total_rows = self.total_rows.saturating_sub(removed_count);
                            if self.pages.is_empty() && matches!(self.phase, ViewPhase::Ready) {
                                self.phase = ViewPhase::Empty;
                            }
                            cx.fact(ViewFact::WorkExcludedByFilter {
                                session_id: self.session_id.clone(),
                                work_id: work_id.clone(),
                                retain_playback: true,
                            });
                        }
                    } else {
                        for page in &mut self.pages {
                            for row in &mut page.rows {
                                if update_row_rating_in_place(
                                    row,
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    spec_shows_rating,
                                ) {
                                    touched = true;
                                }
                            }
                        }
                        if let Some(nav) = &mut self.column_navigator {
                            for col in &mut nav.columns {
                                if col.update_work_rating_in_place(
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    spec_shows_rating,
                                ) {
                                    touched = true;
                                }
                            }
                            if let Some(insp) = &mut nav.inspector_file
                                && update_row_rating_in_place(
                                    insp,
                                    work_id,
                                    *new_rating100,
                                    new_version,
                                    spec_shows_rating,
                                )
                            {
                                touched = true;
                            }
                        }
                    }

                    // If this view filters, groups, or sorts by rating (e.g. `unrated`, `rated`,
                    // top-rated), authoritatively re-query so insertions, exclusions, and rank
                    // changes settle cleanly against the store while keeping anchor stable.
                    let can_requery = matches!(
                        effective.source.kind(),
                        ViewSourceKind::Works | ViewSourceKind::Similar
                    ) && !matches!(
                        self.phase,
                        ViewPhase::Idle | ViewPhase::Closed | ViewPhase::PermissionDenied
                    );
                    if (rating_sensitive || excluded) && can_requery {
                        let dir = match self.anchor.clone() {
                            Some(anchor) => PageRequestDirection::Relocate {
                                anchor: ViewAnchor {
                                    row_id: anchor.row_id,
                                    last_known_keys: None,
                                },
                            },
                            None => PageRequestDirection::Initial,
                        };
                        self.dispatch_primary_query(dir, cx);
                    } else if touched {
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::ApplyRefresh => {
                    if self.read_version.is_none() && self.primary_query_slot.is_some() {
                        return;
                    }
                    self.refresh_notice = None;
                    let dir = match self.anchor.clone() {
                        Some(anchor) => PageRequestDirection::Relocate { anchor },
                        None => PageRequestDirection::Initial,
                    };
                    if self.search.is_active {
                        self.dispatch_search(None, cx);
                    } else {
                        self.dispatch_primary_query(dir, cx);
                    }
                }
                ViewIntent::PreviewDefinition { draft } => {
                    let generation = self.generation;
                    cx.run_latest(
                        &mut self.preview_slot,
                        ViewWork::PreviewDefinition {
                            session_id: self.session_id.clone(),
                            generation,
                            draft: draft.clone(),
                        },
                    );
                }
                ViewIntent::SaveDefinition { spec } => {
                    self.spec = (**spec).clone();
                    self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                        view_id: self.view_id.clone(),
                    });
                    let dir = match self.anchor.clone() {
                        Some(anchor) => PageRequestDirection::Relocate { anchor },
                        None => PageRequestDirection::Initial,
                    };
                    self.dispatch_primary_query(dir, cx);
                }
                ViewIntent::DefinitionRefreshed {
                    view_id,
                    spec,
                    rerandomized_scope,
                } => {
                    if !view_id.trim().is_empty() {
                        self.view_id = view_id.clone();
                    }
                    self.spec = (**spec).clone();
                    if rerandomized_scope.is_some() {
                        self.query_override = None;
                    }
                    self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                        view_id: self.view_id.clone(),
                    });
                    // Old cursors are invalid under the new definition/seed; reload initial page
                    // while preserving any active playback in `MediaStageSession`.
                    if !self.search.is_active {
                        self.dispatch_primary_query(PageRequestDirection::Initial, cx);
                    } else {
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::DefinitionVersionedRefreshed {
                    view_id,
                    spec,
                    rerandomized_scope,
                    definition_version,
                } => {
                    if !view_id.trim().is_empty() {
                        self.view_id = view_id.clone();
                    }
                    self.spec = (**spec).clone();
                    self.definition_version = definition_version.clone();
                    if rerandomized_scope.is_some() {
                        self.query_override = None;
                    }
                    self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                        view_id: self.view_id.clone(),
                    });
                    if !self.search.is_active {
                        self.dispatch_primary_query(PageRequestDirection::Initial, cx);
                    } else {
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::SetDefinitionVersion { version } => {
                    self.definition_version = version.clone();
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::ReRandomizeRule {
                    command_id,
                    rule_key,
                    scope,
                    order_index,
                    new_seed,
                    expected_version,
                } => {
                    self.dispatch_rerandomize_rule(
                        command_id.clone(),
                        "view.rerandomize".into(),
                        None,
                        rule_key.clone(),
                        scope.clone(),
                        *order_index,
                        new_seed.clone(),
                        expected_version.clone(),
                        cx,
                    );
                }
                ViewIntent::SetBatchContext { context } => {
                    if let Some(run_id) = self.deferred_batch_run.as_deref() {
                        if matches!(self.phase, ViewPhase::PermissionDenied) {
                            return;
                        }
                        let Some(ctx) = context.as_ref().filter(|ctx| ctx.run_command_id == run_id)
                        else {
                            return;
                        };
                        match build_batch_view_context(
                            run_id,
                            &ctx.work_ids,
                            &ctx.batch_member_ids,
                            &ctx.pending_sync_file_ids,
                        ) {
                            Ok((spec, context)) => {
                                self.batch_context = Some(context);
                                self.spec = spec;
                                self.query_override = None;
                                self.dispatch_primary_query(PageRequestDirection::Initial, cx);
                            }
                            Err(error) => {
                                self.phase = ViewPhase::Error { error };
                                self.revision = self.revision.saturating_add(1);
                            }
                        }
                    } else {
                        self.batch_context = context.clone();
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewIntent::SetReadOnlyCeiling { read_only } => {
                    self.read_only_ceiling = *read_only;
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::SetWriteAuthorization { can_write_views } => {
                    self.can_write_views = *can_write_views;
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::RunAction {
                    action_key,
                    row_id,
                    command_id,
                    payload,
                } => {
                    let is_rerandomize =
                        matches!(action_key.as_str(), "view.rerandomize" | "rerandomize");
                    if is_rerandomize {
                        #[derive(Deserialize)]
                        struct VersionWrapper(
                            #[serde(with = "crate::item_version_serde")] ItemVersion,
                        );
                        let requested_rule_key = payload
                            .get("rule_key")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned);
                        let requested_index = payload
                            .get("order_index")
                            .and_then(|v| v.as_u64())
                            .map(|idx| idx as usize);
                        let requested_scope: Option<Vec<String>> =
                            payload.get("scope").and_then(|v| v.as_array()).map(|arr| {
                                arr.iter()
                                    .filter_map(|v| v.as_str().map(str::to_owned))
                                    .collect()
                            });
                        let requested_seed = payload
                            .get("new_seed")
                            .and_then(|v| v.as_str())
                            .map(str::to_owned);
                        let explicit_expected_version =
                            payload.get("expected_version").and_then(|v| {
                                serde_json::from_value::<VersionWrapper>(v.clone())
                                    .ok()
                                    .map(|w| w.0)
                            });
                        self.dispatch_rerandomize_rule(
                            command_id.clone(),
                            action_key.clone(),
                            row_id.clone(),
                            requested_rule_key,
                            requested_scope,
                            requested_index,
                            requested_seed,
                            explicit_expected_version,
                            cx,
                        );
                        return;
                    }

                    if self.read_only_ceiling
                        && crate::action_center::canonical_category_for_action_key(action_key)
                            .is_some_and(crate::action_center::ActionCategory::is_write)
                    {
                        cx.fact(ViewFact::ActionFailed {
                            session_id: self.session_id.clone(),
                            command_id: command_id.clone(),
                            action_key: action_key.clone(),
                            error: UiError::permission_denied(format!(
                                "action `{action_key}` rejected: read-only ceiling is active"
                            )),
                        });
                        return;
                    }

                    if !self.pending_actions.contains(command_id) {
                        self.pending_actions.push(command_id.clone());
                    }
                    self.revision = self.revision.saturating_add(1);
                    cx.fact(ViewFact::ActionRequested {
                        session_id: self.session_id.clone(),
                        command_id: command_id.clone(),
                        action_key: action_key.clone(),
                        row_id: row_id.clone(),
                    });
                }
                ViewIntent::ActionSettled { command_id } => {
                    self.pending_actions.retain(|id| id != command_id);
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::Reconcile => {
                    let dir = match self.anchor.clone() {
                        Some(anchor) => PageRequestDirection::Relocate { anchor },
                        None => PageRequestDirection::Initial,
                    };
                    if self.search.is_active {
                        self.dispatch_search(None, cx);
                    } else {
                        self.dispatch_primary_query(dir, cx);
                    }
                }
                ViewIntent::RevokeAuthorization { .. } => {
                    self.handle_authorization_revoked(cx);
                }
                ViewIntent::Close => {
                    self.closed = true;
                    self.phase = ViewPhase::Closed;
                    cx.cancel_slot(&mut self.primary_query_slot);
                    self.cancel_page_slots(cx);
                    cx.cancel_slot(&mut self.preview_slot);
                    self.search_debounce.cancel(cx);
                    self.pending_column_restore = None;
                    self.retire_row_scope(cx);
                    for (_, task) in std::mem::take(&mut self.rerandomize_tasks).into_values() {
                        cx.cancel(task);
                    }
                    if let Some(nav) = &mut self.column_navigator {
                        for col in &mut nav.columns {
                            if let Some(task) = col.pending_task.take() {
                                cx.cancel(task);
                            }
                            if let Some(task) = col.pending_prev_task.take() {
                                cx.cancel(task);
                            }
                        }
                    }
                    self.search_saved_column_navigator = None;
                    self.search_saved_directory_key = None;
                    self.pages.clear();
                    self.resolved_media = None;
                    self.media_error = None;
                    self.reset_search_checkpoints();
                    cx.fact(ViewFact::Closed {
                        session_id: self.session_id.clone(),
                    });
                }
            },
            Input::Receive { id, reply } => {
                self.row_scope.retire(*id);
                match reply {
                    ViewReply::PageLoaded { .. }
                    | ViewReply::SearchLoaded { .. }
                    | ViewReply::Failed { .. } => self.finish_page(id, reply, cx),
                    ViewReply::ColumnPageLoaded { .. } | ViewReply::ColumnFailed { .. } => {
                        self.finish_column(id, reply, cx)
                    }
                    ViewReply::PrefetchCompleted { .. } => {
                        if self.prefetch_slot == Some(*id) {
                            self.prefetch_slot = None;
                        }
                    }
                    ViewReply::MediaResolved { generation, target } => {
                        if self.media_resolve_slot == Some(*id) {
                            self.media_resolve_slot = None;
                        }
                        if *generation != self.generation {
                            return;
                        }
                        self.resolved_media = Some((**target).clone());
                        self.media_error = None;
                        self.revision = self.revision.saturating_add(1);
                        cx.fact(ViewFact::MediaOpenReady {
                            target: target.clone(),
                        });
                    }
                    ViewReply::MediaResolveFailed {
                        generation,
                        row_id,
                        error,
                    } => {
                        if self.media_resolve_slot == Some(*id) {
                            self.media_resolve_slot = None;
                        }
                        if *generation != self.generation {
                            return;
                        }
                        if matches!(
                            error.code,
                            UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                        ) {
                            self.handle_authorization_revoked(cx);
                        } else {
                            self.resolved_media = None;
                            self.media_error = Some(error.clone());
                            self.revision = self.revision.saturating_add(1);
                        }
                        cx.fact(ViewFact::MediaOpenFailed {
                            session_id: self.session_id.clone(),
                            generation: *generation,
                            row_id: row_id.clone(),
                            error: error.clone(),
                        });
                    }
                    ViewReply::PreviewCompleted { .. } => {
                        if self.preview_slot == Some(*id) {
                            self.preview_slot = None;
                        }
                    }
                    ViewReply::SearchDebounceFired { .. } => {
                        let session_id = self.session_id.clone();
                        let generation = self.generation;
                        if let Some(text) = self.search_debounce.fire(*id, cx, |deadline| {
                            ViewWork::SearchDebounceTimer {
                                session_id,
                                generation,
                                deadline: deadline.into(),
                            }
                        }) {
                            self.update_search_text(&text, cx);
                        }
                    }
                    ViewReply::ReRandomized {
                        generation: _,
                        command_id,
                        persisted_view_id,
                        updated_spec,
                        rerandomized_scope,
                        new_seed,
                        new_version,
                        read_version,
                        page,
                        total_rows,
                        refresh_error,
                    } => {
                        let cmd_seq = self
                            .rerandomize_tasks
                            .remove(command_id)
                            .map(|(seq, _)| seq)
                            .unwrap_or_else(|| self.rerandomize_seq.saturating_add(1));
                        self.pending_actions.retain(|cid| cid != command_id);

                        // NEVER drop a committed durable receipt even if `self.generation` moved on!
                        // Only skip overwriting `self.spec` if a strictly newer re-randomize already applied.
                        let is_latest_commit = cmd_seq >= self.applied_rerandomize_seq;
                        if is_latest_commit {
                            self.applied_rerandomize_seq = cmd_seq;
                            if let Some(vid) = persisted_view_id
                                && !vid.trim().is_empty()
                            {
                                self.view_id = vid.clone();
                            }
                            self.spec = (**updated_spec).clone();
                            self.query_override = None;
                            self.definition_version = Some(new_version.clone());
                        }

                        cx.fact(ViewFact::ViewReRandomized {
                            session_id: self.session_id.clone(),
                            view_id: persisted_view_id
                                .clone()
                                .filter(|v| !v.trim().is_empty())
                                .unwrap_or_else(|| self.view_id.clone()),
                            command_id: command_id.clone(),
                            scope: rerandomized_scope.clone(),
                            new_seed: new_seed.clone(),
                            new_version: new_version.clone(),
                        });

                        if !is_latest_commit {
                            self.revision = self.revision.saturating_add(1);
                            return;
                        }

                        if let Some(err) = refresh_error {
                            // Durable write SUCCEEDED; report post-persist refresh failure separately!
                            self.last_refresh_error = Some(err.clone());
                            self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                                view_id: self.view_id.clone(),
                            });
                            self.revision = self.revision.saturating_add(1);
                            cx.fact(ViewFact::RefreshFailed {
                                session_id: self.session_id.clone(),
                                command_id: Some(command_id.clone()),
                                error: err.clone(),
                            });
                            return;
                        }

                        self.last_refresh_error = None;
                        if self.search.is_active {
                            self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                                view_id: self.view_id.clone(),
                            });
                            self.revision = self.revision.saturating_add(1);
                            return;
                        }

                        if let (Some(rv), Some(loaded_page)) = (read_version, page) {
                            self.cancel_page_slots(cx);
                            cx.cancel_slot(&mut self.primary_query_slot);
                            // Advance generation so any stale cursors from the old seed are strictly rejected.
                            let _ = self.bump_generation(cx);
                            self.total_rows = total_rows.unwrap_or(loaded_page.rows.len() as u64);
                            self.refresh_notice = None;
                            self.accept_read_version(rv);
                            self.pages.clear();
                            if !loaded_page.rows.is_empty() {
                                self.pages.push_back(loaded_page.clone());
                            }
                            self.phase = if self.pages.is_empty() {
                                ViewPhase::Empty
                            } else {
                                ViewPhase::Ready
                            };
                        } else {
                            self.refresh_notice = Some(RefreshNotice::DefinitionUpdated {
                                view_id: self.view_id.clone(),
                            });
                            self.revision = self.revision.saturating_add(1);
                        }
                    }
                    ViewReply::ReRandomizeFailed {
                        generation: _,
                        command_id,
                        error,
                    } => {
                        self.rerandomize_tasks.remove(command_id);
                        self.pending_actions.retain(|cid| cid != command_id);
                        if matches!(
                            error.code,
                            UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                        ) {
                            self.handle_authorization_revoked(cx);
                        } else if matches!(
                            error.code,
                            UiErrorCode::VersionChanged | UiErrorCode::Conflict
                        ) {
                            self.refresh_notice = Some(RefreshNotice::CursorInvalidated);
                            self.revision = self.revision.saturating_add(1);
                        } else {
                            self.revision = self.revision.saturating_add(1);
                        }
                        cx.fact(ViewFact::ActionFailed {
                            session_id: self.session_id.clone(),
                            command_id: command_id.clone(),
                            action_key: "view.rerandomize".into(),
                            error: error.clone(),
                        });
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod test_store_tests {
    use super::*;
    use rust_state::TestStore;
    use trove_core::library::views::presets::app_builtin_views;

    #[test]
    fn test_store_exhaustive_search_run_latest_and_late_drop() {
        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;
        let initial = ViewSession::new("ts-search", "recent_imports", spec.clone());
        let initial_view = ViewSnapshot {
            session_id: "ts-search".into(),
            view_id: "recent_imports".into(),
            title: "Recent Imports".into(),
            source_kind: ViewSourceKind::Works,
            generation: 1,
            revision: 0,
            read_version: None,
            definition_version: None,
            phase: ViewPhase::Idle,
            capabilities: ViewCapabilities {
                can_search: true,
                can_rate: true,
                can_edit_view: true,
                can_rerandomize: false,
                supported_layouts: vec![ViewLayout::List, ViewLayout::Gallery, ViewLayout::Column],
            },
            read_only_ceiling: false,
            layout: ViewLayout::List,
            path: vec![],
            active_sort_field: Some("work.importDay".into()),
            active_sort_direction: Some(SortDirection::Desc),
            sections: vec![],
            rendered_groups: vec![],
            rows: vec![],
            selection: None,
            anchor: None,
            has_previous: false,
            has_next: false,
            resident_page_count: 0,
            total_rows: 0,
            pending_actions: vec![],
            refresh_notice: None,
            search: SearchUiState::default(),
            column_navigator: None,
            column_anchor_restore: None,
            list_columns: ListColumnPreferences::for_spec(&spec)
                .layout_for_spec_and_width(&spec, 1000.0),
            resolved_media: None,
            media_source: None,
            media_error: None,
            last_refresh_error: None,
            batch_context: None,
            random_order_rules: vec![],
        };
        let mut s = TestStore::new(initial, initial_view);

        s.send(ViewIntent::EnterSearch, |e| {
            e.state.search.input_expanded = true;
            e.state.search.restore_context = Some(SearchRestoreContext {
                path: Vec::new(),
                query_override: None,
                selection: None,
                anchor: None,
                layout: spec.presentation.layout,
            });
            e.state.revision = 1;
            e.view.search.input_expanded = true;
            e.view.search.restore_context = Some(SearchRestoreContext {
                path: vec![],
                query_override: None,
                selection: None,
                anchor: None,
                layout: ViewLayout::List,
            });
            e.view.revision = 1;
        });

        let t1 = s.send(ViewIntent::UpdateSearchText { text: "a".into() }, |e| {
            e.state.search.is_active = true;
            e.state.search.input_expanded = true;
            e.state.search.query_text = "a".into();
            e.state.generation = 2;
            e.state.revision = 2;
            e.state.phase = ViewPhase::Loading;
            let id = e.run_latest(
                |st| &mut st.primary_query_slot,
                ViewWork::ExecuteSearch {
                    session_id: "ts-search".into(),
                    generation: 2,
                    text: "a".into(),
                    scope: ItemQueryScope::All,
                    direction: PageRequestDirection::Initial,
                    cursor: None,
                    limit: VIEW_PAGE_SIZE,
                    reanchor_after_row_id: None,
                    reanchor_page_index: None,
                },
            );
            e.view.search.query_text = "a".into();
            e.view.search.is_active = true;
            e.view.source_kind = ViewSourceKind::Search;
            e.view.phase = ViewPhase::Loading;
            e.view.generation = 2;
            e.view.revision = 2;
            e.view.capabilities.can_edit_view = false;
            e.view.capabilities.supported_layouts = vec![ViewLayout::List, ViewLayout::Gallery];
            e.view.list_columns = ListColumnPreferences::search_results().layout_for_width(1000.0);
            id
        });

        let t2 = s.send(ViewIntent::UpdateSearchText { text: "ab".into() }, |e| {
            e.state.search.query_text = "ab".into();
            e.state.generation = 3;
            e.state.revision = 3;
            e.state.phase = ViewPhase::Loading;
            let id = e.run_latest(
                |st| &mut st.primary_query_slot,
                ViewWork::ExecuteSearch {
                    session_id: "ts-search".into(),
                    generation: 3,
                    text: "ab".into(),
                    scope: ItemQueryScope::All,
                    direction: PageRequestDirection::Initial,
                    cursor: None,
                    limit: VIEW_PAGE_SIZE,
                    reanchor_after_row_id: None,
                    reanchor_page_index: None,
                },
            );
            e.view.search.query_text = "ab".into();
            e.view.generation = 3;
            e.view.revision = 3;
            id
        });

        s.late(
            t1,
            ViewReply::SearchLoaded {
                generation: 2,
                direction: PageRequestDirection::Initial,
                readiness: SearchReadinessPhase::Ready,
                read_version: None,
                page: ResidentPage {
                    sections: Vec::new(),
                    rows: Vec::new(),
                    next_cursor: None,
                    prev_cursor: None,
                    has_more: false,
                    has_previous: false,
                    verified_definition_version: None,
                },
                total_rows: 0,
            },
        );

        s.receive(
            t2,
            ViewReply::SearchLoaded {
                generation: 3,
                direction: PageRequestDirection::Initial,
                readiness: SearchReadinessPhase::Ready,
                read_version: None,
                page: ResidentPage {
                    sections: Vec::new(),
                    rows: Vec::new(),
                    next_cursor: None,
                    prev_cursor: None,
                    has_more: false,
                    has_previous: false,
                    verified_definition_version: None,
                },
                total_rows: 0,
            },
            |e| {
                e.state.primary_query_slot = None;
                e.state.pages.clear();
                e.state.search_checkpoints.push_back(None);
                e.state.phase = ViewPhase::Empty;
                e.state.search.readiness = SearchReadinessPhase::Ready;
                e.state.total_rows = 0;
                e.state.revision = 4;
                e.metric(ViewMetric::SearchCompleted);
                e.view.phase = ViewPhase::Empty;
                e.view.revision = 4;
            },
        );

        s.finish();
    }

    #[test]
    fn build_row_action_intent_enforces_view_read_only_ceiling_and_capabilities() {
        use rust_state::{Effect, Store};

        let spec = app_builtin_views()
            .into_iter()
            .find(|p| p.id == "recent_imports")
            .unwrap()
            .spec;
        let mut store = Store::new(ViewSession::new("sess-ro-row", "recent_imports", spec));
        let tx_load = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        let task_id = tx_load
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run { id, .. } => Some(*id),
                _ => None,
            })
            .expect("refresh emits page load");
        let row = ViewRow {
            row_id: "w-ro-1".into(),
            item_id: Some("w-ro-1".into()),
            work_id: Some("w-ro-1".into()),
            binding: None,
            group_path: Vec::new(),
            sort_keys: Vec::new(),
            title: "Work RO".into(),
            subtitle: None,
            fields: Vec::new(),
            badges: Vec::new(),
            media_ref: None,
            available_actions: vec![
                AvailableAction {
                    key: "work.rate".into(),
                    scope: ActionScope::Row,
                    input: Some("stars".into()),
                    enabled: true,
                    disabled_reason: None,
                },
                AvailableAction {
                    key: "work.open".into(),
                    scope: ActionScope::Row,
                    input: None,
                    enabled: true,
                    disabled_reason: None,
                },
            ],
            highlighted_member_ids: Vec::new(),
            current_rating100: Some(60),
            work_version: Some(vec![trove_core::ItemPeerVersion {
                peer_id: 1,
                counter: 1,
            }]),
        };
        let tx_ready = store.receive(
            task_id,
            ViewReply::PageLoaded {
                generation: tx_load.view.generation,
                direction: PageRequestDirection::Initial,
                read_version: ItemReadVersion {
                    epoch: "ep-ro".into(),
                    change_head: 1,
                },
                page: ResidentPage {
                    sections: Vec::new(),
                    rows: vec![row],
                    next_cursor: None,
                    prev_cursor: None,
                    has_more: false,
                    has_previous: false,
                    verified_definition_version: None,
                },
                total_rows: 1,
                anchor_row_id: None,
                directory_mount: None,
            },
        );
        // Writable view allows work.rate
        assert!(
            tx_ready
                .view
                .build_row_action_intent(
                    "w-ro-1",
                    "work.rate",
                    "cmd-ok".into(),
                    Some(serde_json::json!({ "stars": 4 })),
                    None,
                    false,
                )
                .is_ok()
        );

        // Read-only ceiling rejects work.rate with PermissionDenied and disables mutating actions
        let tx_ro = store.send(ViewIntent::SetReadOnlyCeiling { read_only: true });
        assert!(tx_ro.view.read_only_ceiling);
        assert!(!tx_ro.view.capabilities.can_rate);
        let rate_action = tx_ro.view.rows[0]
            .available_actions
            .iter()
            .find(|a| a.key == "work.rate")
            .unwrap();
        assert!(!rate_action.enabled);
        let err = tx_ro
            .view
            .build_row_action_intent(
                "w-ro-1",
                "work.rate",
                "cmd-blocked".into(),
                Some(serde_json::json!({ "stars": 4 })),
                None,
                false,
            )
            .expect_err("read-only view must deny mutating row action");
        assert_eq!(err.code, UiErrorCode::PermissionDenied);

        // Read-only view still allows ReadNav action
        assert!(
            tx_ro
                .view
                .build_row_action_intent(
                    "w-ro-1",
                    "work.open",
                    "cmd-open".into(),
                    None,
                    None,
                    false
                )
                .is_ok()
        );

        // Writable snapshot with capabilities.can_rate == false ALSO denies rating with PermissionDenied
        let mut no_rate_snap = tx_ready.view.clone();
        no_rate_snap.capabilities.can_rate = false;
        let err2 = no_rate_snap
            .build_row_action_intent(
                "w-ro-1",
                "work.rate",
                "cmd-no-cap".into(),
                Some(serde_json::json!({ "stars": 4 })),
                None,
                false,
            )
            .expect_err("view without can_rate must deny work.rate");
        assert_eq!(err2.code, UiErrorCode::PermissionDenied);
    }

    #[test]
    fn p1_18_column_anchor_recovery_terminates_on_no_progress_and_unmatched_targets() {
        use rust_state::{Effect, Store};
        use trove_core::library::views::presets::app_builtin_views;

        let dir_spec = app_builtin_views()
            .into_iter()
            .find(|p| p.spec.source.kind() == ViewSourceKind::Directory)
            .expect("builtin directory view")
            .spec;

        let make_row = |id: &str| ViewRow {
            row_id: id.into(),
            item_id: None,
            work_id: None,
            binding: None,
            group_path: Vec::new(),
            sort_keys: Vec::new(),
            title: id.into(),
            subtitle: None,
            fields: Vec::new(),
            badges: Vec::new(),
            media_ref: None,
            available_actions: Vec::new(),
            highlighted_member_ids: Vec::new(),
            current_rating100: None,
            work_version: None,
        };

        // 1. No-progress page load (identical page fingerprint) terminates cleanly with fallback!
        let mut store = Store::new(ViewSession::new(
            "vs-col-noprog",
            "native",
            dir_spec.clone(),
        ));
        let tx_init = store.send(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        });
        let init_task = tx_init
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run { id, .. } => Some(*id),
                _ => None,
            })
            .expect("initial load task");
        let tx_loaded = store.receive(
            init_task,
            ViewReply::PageLoaded {
                generation: tx_init.view.generation,
                direction: PageRequestDirection::Initial,
                read_version: ItemReadVersion {
                    epoch: "ep-1".into(),
                    change_head: 1,
                },
                page: ResidentPage {
                    sections: Vec::new(),
                    rows: vec![make_row("row-1")],
                    next_cursor: Some("cur-1".into()),
                    prev_cursor: None,
                    has_more: true,
                    has_previous: false,
                    verified_definition_version: None,
                },
                total_rows: 2,
                anchor_row_id: None,
                directory_mount: None,
            },
        );
        let col0 = &tx_loaded.view.column_navigator.as_ref().unwrap().columns[0];
        let dir_key = col0.directory_identity_key.clone();
        assert!(!dir_key.is_empty());
        assert_eq!(dir_key, column_directory_identity_key(col0));

        // Submit target for row-missing: round 1 issues LoadColumnPage!
        let tx_restore = store.send(ViewIntent::BeginColumnAnchorRestore {
            targets: vec![ColumnAnchorRestoreTarget {
                directory_identity_key: dir_key.clone(),
                column_index: Some(0),
                row_id: Some("row-never-appears".into()),
                pixel_offset_px: 48,
            }],
        });
        let col_task = tx_restore
            .step
            .effects
            .iter()
            .find_map(|e| match e {
                Effect::Run {
                    id,
                    work: ViewWork::LoadColumnPage { .. },
                } => Some(*id),
                _ => None,
            })
            .expect("column page forward task");
        assert_eq!(
            tx_restore
                .view
                .column_anchor_restore
                .as_ref()
                .unwrap()
                .pending_count,
            1
        );

        // Return an empty page with has_more=true (no progress: column fingerprint identical!).
        let tx_noprog = store.receive(
            col_task,
            ViewReply::ColumnPageLoaded {
                column_index: 0,
                column_generation: col0.generation,
                direction: Some(PageRequestDirection::Next),
                rows: Vec::new(),
                next_cursor: Some("cur-1".into()),
                has_more: true,
                append: true,
            },
        );
        let restore_snap = tx_noprog
            .view
            .column_anchor_restore
            .as_ref()
            .expect("ready fallback anchor emitted");
        assert_eq!(
            restore_snap.pending_count, 0,
            "no-progress column load MUST terminate pending recovery cleanly"
        );
        assert_eq!(restore_snap.ready_anchors.len(), 1);
        assert!(restore_snap.ready_anchors[0].fallback);
        assert_eq!(
            restore_snap.ready_anchors[0].directory_identity_key,
            dir_key
        );

        // 2. Unmatched target (no column matches key or column_index) terminates immediately with fallback!
        let tx_unmatched = store.send(ViewIntent::BeginColumnAnchorRestore {
            targets: vec![ColumnAnchorRestoreTarget {
                directory_identity_key: "dir:ghost-deleted-folder".into(),
                column_index: Some(5),
                row_id: Some("row-ghost".into()),
                pixel_offset_px: 12,
            }],
        });
        let unmatched_snap = tx_unmatched
            .view
            .column_anchor_restore
            .as_ref()
            .expect("fallback emitted for unmatched target");
        assert_eq!(
            unmatched_snap.pending_count, 0,
            "unmatched target MUST NOT remain pending indefinitely"
        );
        assert_eq!(unmatched_snap.ready_anchors.len(), 1);
        assert!(unmatched_snap.ready_anchors[0].fallback);
        assert_eq!(unmatched_snap.ready_anchors[0].column_index, 5);
    }
}
