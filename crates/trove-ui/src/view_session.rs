//! Portable `ViewSession` state machine covering §06 snapshots & intents, bounded 3-page
//! sliding windows, independent forward/backward pagination slots, search lifecycle with
//! readiness awareness, multi-mode switching, `ColumnNavigator`, and device-local List columns.

use crate::{
    error::{MediaItemKind, UiError, UiErrorCode, ViewSessionId},
    media_stage::MediaOpenTarget,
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
        ViewSpec, generate_random_seed, validate_view_spec,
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
    let spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name,
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate: Some(predicate),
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
    };
    validate_view_spec(&spec).map_err(|err| UiError::invalid_argument(err.to_string()))?;
    Ok(spec)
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
    NewItemsAvailable { version: ItemReadVersion },
    DefinitionUpdated { view_id: String },
    SeedUpdated { scope: Vec<String> },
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

/// Device-local List column definition (persisted per device, NEVER overwritten by narrow collapse).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnSpec {
    pub field_key: String,
    pub label: String,
    pub width: f64,
    pub min_width: f64,
    pub sortable: bool,
    /// Lower priority number stays visible longer in compact mode:
    /// 0 = title, 1 = rating, 2 = mediaCount, 3 = latestImport/time, 4+ = secondary.
    pub compact_priority: u8,
}

/// Persisted device-local List column preferences (A08).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnPreferences {
    pub columns: Vec<ListColumnSpec>,
}

impl Default for ListColumnPreferences {
    fn default() -> Self {
        Self::default_works_list()
    }
}

impl ListColumnPreferences {
    pub fn default_works_list() -> Self {
        Self {
            columns: vec![
                ListColumnSpec {
                    field_key: "work.title".into(),
                    label: "Title".into(),
                    width: 240.0,
                    min_width: 160.0,
                    sortable: true,
                    compact_priority: 0,
                },
                ListColumnSpec {
                    field_key: "work.rating100".into(),
                    label: "Rating".into(),
                    width: 96.0,
                    min_width: 80.0,
                    sortable: true,
                    compact_priority: 1,
                },
                ListColumnSpec {
                    field_key: "work.mediaCount".into(),
                    label: "Items".into(),
                    width: 72.0,
                    min_width: 60.0,
                    sortable: true,
                    compact_priority: 2,
                },
                ListColumnSpec {
                    field_key: "work.latestImport".into(),
                    label: "Imported".into(),
                    width: 132.0,
                    min_width: 110.0,
                    sortable: true,
                    compact_priority: 3,
                },
                ListColumnSpec {
                    field_key: "work.source".into(),
                    label: "Source".into(),
                    width: 100.0,
                    min_width: 84.0,
                    sortable: true,
                    compact_priority: 4,
                },
            ],
        }
    }

    fn search_results() -> Self {
        Self {
            columns: [
                ("search.title", "Title", 240.0, 160.0, 0),
                ("search.rating100", "Rating", 110.0, 88.0, 1),
                ("search.kind", "Kind", 110.0, 88.0, 2),
                ("search.snippet", "Snippet", 240.0, 120.0, 3),
            ]
            .into_iter()
            .map(
                |(key, label, width, min_width, compact_priority)| ListColumnSpec {
                    field_key: key.into(),
                    label: label.into(),
                    width,
                    min_width,
                    sortable: false,
                    compact_priority,
                },
            )
            .collect(),
        }
    }

    pub fn min_wide_width(&self) -> f64 {
        self.columns.iter().map(|c| c.min_width).sum()
    }

    /// Compute effective wide vs compact column layout for `available_width` without
    /// mutating `self.columns` order or widths (A08).
    pub fn layout_for_width(&self, available_width: f64) -> ListColumnsLayoutSnapshot {
        let min_wide = self.min_wide_width();
        if available_width + 1e-6 >= min_wide {
            return ListColumnsLayoutSnapshot {
                is_compact: false,
                show_sticky_header: true,
                available_width,
                min_wide_width: min_wide,
                visible_columns: self.columns.clone(),
                overflow_to_inspector: Vec::new(),
            };
        }

        // Compact single-row mode: preserve title + rating first, then count, then time.
        let mut by_priority: Vec<(usize, &ListColumnSpec)> =
            self.columns.iter().enumerate().collect();
        by_priority.sort_by_key(|(idx, col)| (col.compact_priority, *idx));

        let mut used = 0.0;
        let mut chosen_indices = Vec::new();
        let mut overflow = Vec::new();
        for (idx, col) in by_priority {
            if col.compact_priority <= 1 || used + col.min_width <= available_width {
                used += col.min_width;
                chosen_indices.push(idx);
            } else {
                overflow.push(col.field_key.clone());
            }
        }
        chosen_indices.sort_unstable();
        let visible_columns = chosen_indices
            .into_iter()
            .map(|idx| self.columns[idx].clone())
            .collect();

        ListColumnsLayoutSnapshot {
            is_compact: true,
            show_sticky_header: false,
            available_width,
            min_wide_width: min_wide,
            visible_columns,
            overflow_to_inspector: overflow,
        }
    }

    /// Build default list column preferences tailored to `spec.presentation.fields` (A05).
    pub fn for_spec(spec: &ViewSpec) -> Self {
        Self::default_works_list().normalized_for_spec(spec)
    }

    /// Normalize column preferences against `spec.presentation.fields` (A05):
    /// - When `spec.presentation.fields` is non-empty, ONLY fields declared on the view
    ///   definition are kept, preserving device-local widths and relative ordering for allowed columns.
    /// - When `spec.presentation.fields` is empty, returns `self` unchanged.
    pub fn normalized_for_spec(&self, spec: &ViewSpec) -> Self {
        if spec.presentation.fields.is_empty() {
            return self.clone();
        }

        let allowed_keys: BTreeSet<&str> = spec
            .presentation
            .fields
            .iter()
            .map(|f| f.key.as_str())
            .collect();
        let registry = FieldRegistry::builtin();
        let source_kind = spec.source.kind();

        let mut columns: Vec<ListColumnSpec> = self
            .columns
            .iter()
            .filter(|col| allowed_keys.contains(col.field_key.as_str()))
            .cloned()
            .collect();
        let mut present: BTreeSet<String> =
            columns.iter().map(|col| col.field_key.clone()).collect();

        for (idx, field) in spec.presentation.fields.iter().enumerate() {
            if !present.insert(field.key.clone()) {
                continue;
            }
            let desc = registry.get(source_kind, &field.key);
            let label = match field.key.as_str() {
                "work.title" | "file.title" => "Title".to_owned(),
                "dir.name" => "Name".to_owned(),
                "work.rating100" | "dir.rating100" | "search.rating100" => "Rating".to_owned(),
                "work.mediaCount" => "Items".to_owned(),
                "work.latestImport" => "Imported".to_owned(),
                "work.publishedAt" => "Published".to_owned(),
                "work.contentCreated" => "Created".to_owned(),
                "work.source" | "work.sourceProvider" => "Source".to_owned(),
                "dir.kind" => "Kind".to_owned(),
                "dir.mtime" => "Modified".to_owned(),
                "dir.fileSize" => "Size".to_owned(),
                _ => field.key.clone(),
            };
            let sortable = desc.is_some_and(|d| d.capabilities.sort);
            let (width, min_width, compact_priority) = match field.key.as_str() {
                "work.title" | "file.title" | "dir.name" => (240.0, 160.0, 0),
                "work.rating100" | "dir.rating100" | "search.rating100" => (110.0, 88.0, 1),
                "work.mediaCount" => (90.0, 72.0, 2),
                "dir.kind" => (110.0, 88.0, 2),
                "work.latestImport" | "work.publishedAt" | "work.contentCreated" | "dir.mtime" => {
                    (140.0, 100.0, 3)
                }
                _ => (120.0, 88.0, u8::try_from(4 + idx).unwrap_or(u8::MAX)),
            };
            columns.push(ListColumnSpec {
                field_key: field.key.clone(),
                label,
                width,
                min_width,
                sortable,
                compact_priority,
            });
        }

        Self { columns }
    }

    /// Project the effective List column layout honoring `spec.presentation.fields` (A05).
    pub fn layout_for_spec_and_width(
        &self,
        spec: &ViewSpec,
        available_width: f64,
    ) -> ListColumnsLayoutSnapshot {
        self.normalized_for_spec(spec)
            .layout_for_width(available_width)
    }
}

/// Computed List header/column layout for the current pane width.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnsLayoutSnapshot {
    pub is_compact: bool,
    pub show_sticky_header: bool,
    pub available_width: f64,
    pub min_wide_width: f64,
    pub visible_columns: Vec<ListColumnSpec>,
    pub overflow_to_inspector: Vec<String>,
}

/// One column inside `ColumnNavigator` with an independent bounded 3-page sliding window (A02/E02).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnState {
    pub column_index: usize,
    pub title: String,
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_key: Option<DirectoryKey>,
    pub generation: u64,
    pub rows: Vec<ViewRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    /// Forward pagination cursor (`next_cursor`) of the trailing resident page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub has_more: bool,
    /// Backward pagination cursor (`prev_cursor`) for reloading an evicted top page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_cursor: Option<String>,
    #[serde(default)]
    pub has_prev: bool,
    /// Zero-based page index of the first page currently resident in this column's 3-page window.
    #[serde(default)]
    pub window_start_index: usize,
    /// Number of resident pages currently retained in this column (`<= MAX_RESIDENT_PAGES`).
    #[serde(default)]
    pub resident_page_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ViewAnchor>,
    pub loading: bool,
    #[serde(skip)]
    pub pending_task: Option<TaskId>,
    #[serde(skip)]
    pub pending_prev_task: Option<TaskId>,
    /// Expected `(task_id, new_page_index, start_cursor)` for the in-flight forward page request
    /// so stale-boundary replies from concurrent Next+Prev fetches are safely discarded (A02/E02).
    #[serde(skip)]
    pending_next_expected: Option<(TaskId, usize, Option<String>)>,
    /// Expected `(task_id, target_page_index, start_cursor)` for the in-flight backward page request.
    #[serde(skip)]
    pending_prev_expected: Option<(TaskId, usize, Option<String>)>,
    #[serde(skip)]
    pages: VecDeque<ResidentPage>,
    #[serde(skip)]
    page_checkpoints: VecDeque<Option<String>>,
    #[serde(skip)]
    checkpoint_base_index: usize,
}

impl ColumnState {
    fn new_empty(
        column_index: usize,
        title: String,
        path: Vec<String>,
        directory_key: Option<DirectoryKey>,
        generation: u64,
        loading: bool,
    ) -> Self {
        Self {
            column_index,
            title,
            path,
            directory_key,
            generation,
            rows: Vec::new(),
            selection: None,
            cursor: None,
            has_more: false,
            prev_cursor: None,
            has_prev: false,
            window_start_index: 0,
            resident_page_count: 0,
            anchor: None,
            loading,
            pending_task: None,
            pending_prev_task: None,
            pending_next_expected: None,
            pending_prev_expected: None,
            pages: VecDeque::new(),
            page_checkpoints: VecDeque::new(),
            checkpoint_base_index: 0,
        }
    }

    fn clear_pending_tasks(&mut self) {
        self.pending_task = None;
        self.pending_prev_task = None;
        self.pending_next_expected = None;
        self.pending_prev_expected = None;
        self.loading = false;
    }

    // Late successes and failures must agree on which boundary is still current.
    fn take_page_task(&mut self, id: TaskId, generation: u64) -> Option<PageRequestDirection> {
        if self.generation != generation {
            return None;
        }
        if self.pending_prev_task == Some(id) {
            self.pending_prev_task = None;
            self.loading = self.pending_task.is_some();
            let (task, target, cursor) = self.pending_prev_expected.take()?;
            return (task == id
                && self.window_start_index > self.checkpoint_base_index
                && self.window_start_index - 1 == target
                && self.checkpoint(target) == Some(cursor))
            .then_some(PageRequestDirection::Prev);
        }
        if self.pending_task != Some(id) {
            return None;
        }
        self.pending_task = None;
        self.loading = self.pending_prev_task.is_some();
        match self.pending_next_expected.take() {
            None => Some(PageRequestDirection::Initial),
            Some((task, end, cursor)) => (task == id
                && self.window_start_index.saturating_add(self.pages.len()) == end
                && self.cursor == cursor)
                .then_some(PageRequestDirection::Next),
        }
    }

    fn record_checkpoint(&mut self, page_index: usize, start_cursor: Option<String>) {
        if page_index < self.checkpoint_base_index {
            return;
        }
        let rel = page_index - self.checkpoint_base_index;
        if rel < self.page_checkpoints.len() {
            self.page_checkpoints[rel] = start_cursor;
            return;
        }
        while self.page_checkpoints.len() < rel {
            self.page_checkpoints.push_back(None);
        }
        self.page_checkpoints.push_back(start_cursor);
        while self.page_checkpoints.len() > MAX_COLUMN_CHECKPOINTS {
            self.page_checkpoints.pop_front();
            self.checkpoint_base_index = self.checkpoint_base_index.saturating_add(1);
        }
    }

    fn checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.checkpoint_base_index {
            return None;
        }
        self.page_checkpoints
            .get(page_index - self.checkpoint_base_index)
            .cloned()
    }

    fn sync_from_pages(&mut self) {
        self.rows = self
            .pages
            .iter()
            .flat_map(|p| p.rows.iter().cloned())
            .collect();
        self.resident_page_count = self.pages.len();
        self.has_prev = self.window_start_index > self.checkpoint_base_index;
        self.prev_cursor = if self.has_prev {
            self.checkpoint(self.window_start_index - 1).flatten()
        } else {
            None
        };
        if let Some(back) = self.pages.back() {
            self.cursor = back.next_cursor.clone();
            self.has_more = back.has_more;
        } else {
            self.cursor = None;
            self.has_more = false;
        }
    }

    fn apply_loaded_page(
        &mut self,
        direction: PageRequestDirection,
        mut page: ResidentPage,
    ) -> Vec<String> {
        let mut evicted_row_ids = Vec::new();
        match direction {
            PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                self.pages.clear();
                self.page_checkpoints.clear();
                self.checkpoint_base_index = 0;
                self.window_start_index = 0;
                self.record_checkpoint(0, None);
                page.has_previous = false;
                page.prev_cursor = None;
                if !page.rows.is_empty() {
                    self.pages.push_back(page);
                }
            }
            PageRequestDirection::Next => {
                let new_page_idx = self.window_start_index.saturating_add(self.pages.len());
                let start_cursor = self
                    .pages
                    .back()
                    .and_then(|p| p.next_cursor.clone())
                    .or_else(|| self.cursor.clone());
                self.record_checkpoint(new_page_idx, start_cursor);
                self.pages.push_back(page);
                while self.pages.len() > MAX_RESIDENT_PAGES {
                    if let Some(evicted) = self.pages.pop_front() {
                        self.window_start_index = self.window_start_index.saturating_add(1);
                        evicted_row_ids.extend(evicted.rows.into_iter().map(|r| r.row_id));
                    }
                }
                let has_prev = self.window_start_index > self.checkpoint_base_index;
                let prev_cursor = if has_prev {
                    self.checkpoint(self.window_start_index - 1).flatten()
                } else {
                    None
                };
                if let Some(front) = self.pages.front_mut() {
                    front.has_previous = has_prev;
                    front.prev_cursor = prev_cursor;
                }
            }
            PageRequestDirection::Prev => {
                if self.window_start_index > self.checkpoint_base_index {
                    self.window_start_index -= 1;
                }
                page.has_previous = self.window_start_index > self.checkpoint_base_index;
                page.prev_cursor = if page.has_previous {
                    self.checkpoint(self.window_start_index - 1).flatten()
                } else {
                    None
                };
                page.has_more = true;
                self.pages.push_front(page);
                while self.pages.len() > MAX_RESIDENT_PAGES {
                    if let Some(evicted) = self.pages.pop_back() {
                        evicted_row_ids.extend(evicted.rows.into_iter().map(|r| r.row_id));
                    }
                }
                if let Some(back) = self.pages.back_mut() {
                    back.has_more = true;
                }
            }
        }
        self.sync_from_pages();
        evicted_row_ids
    }

    fn restore_pages_window(
        &mut self,
        pages: VecDeque<ResidentPage>,
        window_start_index: usize,
        page_checkpoints: VecDeque<Option<String>>,
        checkpoint_base_index: usize,
    ) {
        self.pages = pages;
        self.window_start_index = window_start_index;
        self.page_checkpoints = page_checkpoints;
        self.checkpoint_base_index = checkpoint_base_index;
        if self.page_checkpoints.is_empty() {
            self.checkpoint_base_index = 0;
            self.window_start_index = 0;
            self.record_checkpoint(0, None);
            let next_cursors: Vec<(usize, String)> = self
                .pages
                .iter()
                .enumerate()
                .filter_map(|(idx, p)| p.next_cursor.clone().map(|next| (idx + 1, next)))
                .collect();
            for (page_idx, next) in next_cursors {
                self.record_checkpoint(page_idx, Some(next));
            }
        }
        self.sync_from_pages();
    }

    fn update_work_rating_in_place(
        &mut self,
        work_id: &str,
        new_rating100: Option<i64>,
        new_version: Option<&ItemVersion>,
        show_rating_field: bool,
    ) -> bool {
        let mut touched = false;
        for page in &mut self.pages {
            for row in &mut page.rows {
                if update_row_rating_in_place(
                    row,
                    work_id,
                    new_rating100,
                    new_version,
                    show_rating_field,
                ) {
                    touched = true;
                }
            }
        }
        for row in &mut self.rows {
            if update_row_rating_in_place(
                row,
                work_id,
                new_rating100,
                new_version,
                show_rating_field,
            ) {
                touched = true;
            }
        }
        touched
    }
}

fn update_row_rating_in_place(
    row: &mut ViewRow,
    work_id: &str,
    new_rating100: Option<i64>,
    new_version: Option<&ItemVersion>,
    show_rating_field: bool,
) -> bool {
    if row.work_id.as_deref() != Some(work_id) {
        return false;
    }
    row.current_rating100 = new_rating100;
    if let Some(ver) = new_version {
        row.work_version = Some(ver.clone());
    }
    let mut updated_rating = false;
    for field in &mut row.fields {
        if field.key == "work.rating100"
            || field.key == "dir.rating100"
            || field.key == "search.rating100"
        {
            updated_rating = true;
            field.value = match new_rating100 {
                Some(v) => FieldDisplayValue::Rating100 { value: v },
                None => FieldDisplayValue::Empty,
            };
        }
    }
    // Only project a rating display field when the active view/search displays rating;
    // NEVER inject a hidden `work.rating100` column into custom views that hide it!
    if !updated_rating
        && show_rating_field
        && let Some(v) = new_rating100
    {
        let key = if row.row_id.starts_with("search:") {
            "search.rating100"
        } else {
            "work.rating100"
        };
        row.fields.push(RowFieldValue {
            key: key.into(),
            format: FieldFormat::Rating,
            value: FieldDisplayValue::Rating100 { value: v },
        });
    }
    true
}

/// Snapshot of `ColumnNavigator` including narrow-mode breadcrumb collapse.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnNavigatorSnapshot {
    pub breadcrumb_collapsed_ancestors: Vec<String>,
    pub visible_column_indices: Vec<usize>,
    pub columns: Vec<ColumnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspector_file: Option<Box<ViewRow>>,
}

/// Parameters for loading a newly opened Miller column.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenedColumnRequest {
    pub column_index: usize,
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_key: Option<DirectoryKey>,
}

/// Result of selecting an entry inside a `ColumnNavigator`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ColumnSelectOutcome {
    pub cancelled_tasks: Vec<TaskId>,
    pub opened_column: Option<OpenedColumnRequest>,
}

/// Multi-column Miller-columns navigation state (A02).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnNavigator {
    pub columns: Vec<ColumnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspector_file: Option<Box<ViewRow>>,
    pub min_column_width: f64,
    pub inspector_column_width: f64,
}

impl ColumnNavigator {
    pub fn new(
        root_title: impl Into<String>,
        root_path: Vec<String>,
        root_key: Option<DirectoryKey>,
    ) -> Self {
        Self {
            columns: vec![ColumnState::new_empty(
                0,
                root_title.into(),
                root_path,
                root_key,
                1,
                false,
            )],
            inspector_file: None,
            min_column_width: 220.0,
            inspector_column_width: 280.0,
        }
    }

    pub fn current_path(&self) -> Vec<String> {
        self.columns
            .last()
            .map(|c| c.path.clone())
            .unwrap_or_default()
    }

    /// Select an entry inside `column_index`.
    /// - Directory: truncates ONLY right descendants (`> column_index`), cancelling their tasks,
    ///   and appends a new child column with bumped generation.
    /// - File: truncates right descendants and shows the file in the right inspector column.
    ///
    /// Returns cancelled descendant tasks and any newly opened child column request.
    pub fn select_entry(
        &mut self,
        column_index: usize,
        row_id: &str,
        next_generation: u64,
    ) -> ColumnSelectOutcome {
        if column_index >= self.columns.len() {
            return ColumnSelectOutcome::default();
        }
        let chosen = self.columns[column_index]
            .rows
            .iter()
            .find(|r| r.row_id == row_id)
            .cloned();
        let Some(row) = chosen else {
            return ColumnSelectOutcome::default();
        };

        self.columns[column_index].selection = Some(row.row_id.clone());
        self.columns[column_index].anchor = Some(ViewAnchor {
            row_id: row.row_id.clone(),
            last_known_keys: (!row.sort_keys.is_empty()).then(|| row.sort_keys.clone()),
        });

        let mut cancelled_tasks = Vec::new();
        while self.columns.len() > column_index + 1 {
            if let Some(popped) = self.columns.pop() {
                if let Some(task) = popped.pending_task {
                    cancelled_tasks.push(task);
                }
                if let Some(task) = popped.pending_prev_task {
                    cancelled_tasks.push(task);
                }
            }
        }

        let is_dir = row.binding.as_ref().is_some_and(|b| b.is_directory);
        if is_dir {
            self.inspector_file = None;
            let mut next_path = self.columns[column_index].path.clone();
            next_path.push(row.title.clone());
            let dir_key = row.binding.as_ref().and_then(|b| b.directory_key.clone());
            let new_idx = column_index + 1;
            self.columns.push(ColumnState::new_empty(
                new_idx,
                row.title,
                next_path.clone(),
                dir_key.clone(),
                next_generation,
                true,
            ));
            ColumnSelectOutcome {
                cancelled_tasks,
                opened_column: Some(OpenedColumnRequest {
                    column_index: new_idx,
                    path: next_path,
                    directory_key: dir_key,
                }),
            }
        } else {
            // File selected: show in adjacent right inspector column without replacing parent columns.
            self.inspector_file = Some(Box::new(row));
            ColumnSelectOutcome {
                cancelled_tasks,
                opened_column: None,
            }
        }
    }

    /// Navigate back one column, restoring the parent column's selection and anchor (A02).
    pub fn go_back(&mut self) -> (Option<TaskId>, Option<ViewAnchor>) {
        let (cancelled, anchor) = self.go_back_all_cancelled();
        (cancelled.into_iter().next(), anchor)
    }

    fn go_back_all_cancelled(&mut self) -> (Vec<TaskId>, Option<ViewAnchor>) {
        if self.inspector_file.take().is_some() {
            let anchor = self.columns.last().and_then(|c| c.anchor.clone());
            return (Vec::new(), anchor);
        }
        if self.columns.len() <= 1 {
            return (
                Vec::new(),
                self.columns.first().and_then(|c| c.anchor.clone()),
            );
        }
        let mut cancelled = Vec::new();
        if let Some(popped) = self.columns.pop() {
            if let Some(task) = popped.pending_task {
                cancelled.push(task);
            }
            if let Some(task) = popped.pending_prev_task {
                cancelled.push(task);
            }
        }
        let parent_anchor = self.columns.last().and_then(|c| c.anchor.clone());
        (cancelled, parent_anchor)
    }

    /// Compute visible columns and collapsed ancestor breadcrumbs for `available_width`.
    /// Collapses farthest ancestors first while ALWAYS keeping the active column + inspector!
    pub fn snapshot(&self, available_width: f64) -> ColumnNavigatorSnapshot {
        let inspector_reserve = if self.inspector_file.is_some() {
            self.inspector_column_width
        } else {
            0.0
        };
        let remaining_for_cols = (available_width - inspector_reserve).max(self.min_column_width);
        let max_visible_cols =
            ((remaining_for_cols / self.min_column_width).floor() as usize).max(1);
        let total = self.columns.len();
        let collapsed_count = total.saturating_sub(max_visible_cols);

        let breadcrumb_collapsed_ancestors = self.columns[..collapsed_count]
            .iter()
            .map(|c| c.title.clone())
            .collect();
        let visible_column_indices = (collapsed_count..total).collect();

        ColumnNavigatorSnapshot {
            breadcrumb_collapsed_ancestors,
            visible_column_indices,
            columns: self.columns.clone(),
            inspector_file: self.inspector_file.clone(),
        }
    }
}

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
    pub generation: u64,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
    pub list_columns: ListColumnsLayoutSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_media: Option<MediaOpenTarget>,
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

/// Asynchronous work emitted by `ViewSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewWork {
    QueryPage {
        session_id: ViewSessionId,
        view_id: String,
        generation: u64,
        spec: Box<ViewSpec>,
        scope: ItemQueryScope,
        direction: PageRequestDirection,
        cursor: Option<String>,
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
        generation: u64,
        row_ids: Vec<String>,
    },
    ResolveOpenMedia {
        session_id: ViewSessionId,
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
        read_version: Option<ItemReadVersion>,
    },
    PreviewDefinition {
        session_id: ViewSessionId,
        generation: u64,
        draft: Box<ViewSpec>,
    },
}

/// Asynchronous replies returned to `ViewSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewReply {
    PageLoaded {
        generation: u64,
        direction: PageRequestDirection,
        read_version: ItemReadVersion,
        page: ResidentPage,
        total_rows: u64,
        anchor_row_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        directory_mount: Option<Box<DirectoryMountContext>>,
    },
    SearchLoaded {
        generation: u64,
        #[serde(default = "default_initial_direction")]
        direction: PageRequestDirection,
        readiness: SearchReadinessPhase,
        read_version: Option<ItemReadVersion>,
        page: ResidentPage,
        total_rows: u64,
    },
    ColumnPageLoaded {
        column_index: usize,
        column_generation: u64,
        rows: Vec<ViewRow>,
        next_cursor: Option<String>,
        has_more: bool,
        append: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direction: Option<PageRequestDirection>,
    },
    Failed {
        generation: u64,
        direction: Option<PageRequestDirection>,
        error: UiError,
    },
    ColumnFailed {
        column_index: usize,
        column_generation: u64,
        error: UiError,
    },
    PrefetchCompleted {
        generation: u64,
    },
    MediaResolved {
        generation: u64,
        target: Box<MediaOpenTarget>,
    },
    MediaResolveFailed {
        generation: u64,
        row_id: String,
        error: UiError,
    },
    PreviewCompleted {
        generation: u64,
        row_count: usize,
    },
    /// Durable re-randomize commit succeeded. Post-persist refresh success/failure is reported
    /// separately (`page` vs `refresh_error`) so a refresh error NEVER misreports the durable write!
    ReRandomized {
        generation: u64,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        persisted_view_id: Option<String>,
        updated_spec: Box<ViewSpec>,
        rerandomized_scope: Vec<String>,
        new_seed: String,
        #[serde(with = "crate::item_version_serde")]
        new_version: ItemVersion,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_version: Option<ItemReadVersion>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<ResidentPage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        total_rows: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refresh_error: Option<UiError>,
    },
    ReRandomizeFailed {
        generation: u64,
        command_id: String,
        error: UiError,
    },
}

/// Business facts emitted by `ViewSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewFact {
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
        generation: u64,
        row_id: String,
        error: UiError,
    },
    /// Published on `PermissionDenied`/`Unauthenticated` so sibling inspector/media/thumbnail
    /// sessions immediately drop revoked references (P1-16).
    AuthorizationRevoked {
        session_id: ViewSessionId,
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
#[derive(Clone, Debug, PartialEq)]
struct PageRecovery {
    forward: bool,
    attempts: u8,
    version: Option<ItemReadVersion>,
    pages: VecDeque<ResidentPage>,
    neighbor: Option<String>,
}

// A mount cursor belongs to one generation. Stage all visible directories together
// so a parent can never resume with a cursor from the previous mount.
#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
struct PreviousPage {
    cursor: Option<String>,
    // Search and directory page zero have a valid checkpoint with no cursor.
    checkpoint: Option<usize>,
}

/// Portable `rust-state` feature owning one independent view session instance.
#[derive(Clone, Debug, PartialEq)]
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
    batch_context: Option<BatchViewOpenContext>,
    closed: bool,
}

impl ViewSession {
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
            prefetch_slot: None,
            preview_slot: None,
            media_resolve_slot: None,
            rerandomize_tasks: BTreeMap::new(),
            rerandomize_seq: 0,
            applied_rerandomize_seq: 0,
            resolved_media: None,
            media_error: None,
            last_refresh_error: None,
            batch_context: None,
            closed: false,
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

    fn bump_generation(&mut self) -> u64 {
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

    fn reset_search_checkpoints(&mut self) {
        self.search_checkpoints.clear();
        self.search_checkpoint_base_index = 0;
        self.search_window_start_index = 0;
    }

    fn record_search_checkpoint(&mut self, page_index: usize, start_cursor: Option<String>) {
        if page_index < self.search_checkpoint_base_index {
            return;
        }
        let rel = page_index - self.search_checkpoint_base_index;
        if rel < self.search_checkpoints.len() {
            self.search_checkpoints[rel] = start_cursor;
            return;
        }
        while self.search_checkpoints.len() < rel {
            self.search_checkpoints.push_back(None);
        }
        self.search_checkpoints.push_back(start_cursor);
        while self.search_checkpoints.len() > MAX_SEARCH_CHECKPOINTS {
            self.search_checkpoints.pop_front();
            self.search_checkpoint_base_index = self.search_checkpoint_base_index.saturating_add(1);
        }
    }

    fn search_checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.search_checkpoint_base_index {
            return None;
        }
        self.search_checkpoints
            .get(page_index - self.search_checkpoint_base_index)
            .cloned()
    }

    fn reset_directory_checkpoints(&mut self) {
        self.directory_checkpoints.clear();
        self.directory_checkpoint_base_index = 0;
        self.directory_window_start_index = 0;
    }

    fn record_directory_checkpoint(&mut self, page_index: usize, start_cursor: Option<String>) {
        if page_index < self.directory_checkpoint_base_index {
            return;
        }
        let rel = page_index - self.directory_checkpoint_base_index;
        if rel < self.directory_checkpoints.len() {
            self.directory_checkpoints[rel] = start_cursor;
            return;
        }
        while self.directory_checkpoints.len() < rel {
            self.directory_checkpoints.push_back(None);
        }
        self.directory_checkpoints.push_back(start_cursor);
        while self.directory_checkpoints.len() > MAX_COLUMN_CHECKPOINTS {
            self.directory_checkpoints.pop_front();
            self.directory_checkpoint_base_index =
                self.directory_checkpoint_base_index.saturating_add(1);
        }
    }

    fn directory_checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.directory_checkpoint_base_index {
            return None;
        }
        self.directory_checkpoints
            .get(page_index - self.directory_checkpoint_base_index)
            .cloned()
    }

    fn cancel_column_tasks(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        for col in &mut nav.columns {
            let had_in_flight = col.pending_task.is_some() || col.pending_prev_task.is_some();
            if let Some(task) = col.pending_task.take() {
                cx.cancel(task);
            }
            if let Some(task) = col.pending_prev_task.take() {
                cx.cancel(task);
            }
            col.clear_pending_tasks();
            if had_in_flight {
                col.generation = col.generation.saturating_add(1);
            }
        }
    }

    fn uses_view_cursor(&self) -> bool {
        !self.search.is_active
            && matches!(self.spec.source, ViewSource::Works | ViewSource::Similar)
    }

    fn continuation_blocked(&self) -> bool {
        self.column_recovery.is_some()
            || self.uses_view_cursor()
                && (self.primary_query_slot.is_some() || matches!(self.phase, ViewPhase::Stale))
    }

    fn next_cursor(&self) -> Option<&str> {
        self.pages
            .back()
            .filter(|p| p.has_more)?
            .next_cursor
            .as_deref()
    }

    fn request_next_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.continuation_blocked() {
            return;
        }
        let Some(cursor) = self.next_cursor().map(str::to_owned) else {
            return;
        };
        // Dedup identical `(Next, cursor)` and NEVER cancel `prev_page_slot`!
        if self
            .next_page_slot
            .as_ref()
            .is_some_and(|(existing, _)| *existing == cursor)
        {
            return;
        }
        if let Some((_, old_next)) = self.next_page_slot.take() {
            cx.cancel(old_next);
        }
        let work = if self.search.is_active {
            let reanchor_after_row_id = self
                .pages
                .back()
                .and_then(|p| p.rows.last())
                .map(|r| r.row_id.clone());
            ViewWork::ExecuteSearch {
                session_id: self.session_id.clone(),
                generation: self.generation,
                text: self.search.query_text.clone(),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Next,
                cursor: Some(cursor.clone()),
                limit: VIEW_PAGE_SIZE,
                reanchor_after_row_id,
                reanchor_page_index: None,
            }
        } else {
            self.page_work(
                PageRequestDirection::Next,
                Some(cursor.clone()),
                self.read_version.clone(),
            )
        };
        let id = cx.run(work);
        self.next_page_slot = Some((cursor, id));
    }

    fn previous_page(&self) -> Option<PreviousPage> {
        if self.search.is_active {
            let index = self.search_window_start_index.checked_sub(1)?;
            Some(PreviousPage {
                cursor: self.search_checkpoint(index)?,
                checkpoint: Some(index),
            })
        } else if matches!(self.spec.source, ViewSource::Directory { .. }) {
            let index = self.directory_window_start_index.checked_sub(1)?;
            Some(PreviousPage {
                cursor: self.directory_checkpoint(index)?,
                checkpoint: Some(index),
            })
        } else {
            let first = self.pages.front().filter(|p| p.has_previous)?;
            Some(PreviousPage {
                cursor: Some(first.prev_cursor.clone()?),
                checkpoint: None,
            })
        }
    }

    fn request_prev_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.continuation_blocked() {
            return;
        }
        let Some(target) = self.previous_page() else {
            return;
        };
        if self
            .prev_page_slot
            .as_ref()
            .is_some_and(|(pending, _)| *pending == target)
        {
            return;
        }
        if let Some((_, old_prev)) = self.prev_page_slot.take() {
            cx.cancel(old_prev);
        }
        let work = if self.search.is_active {
            ViewWork::ExecuteSearch {
                session_id: self.session_id.clone(),
                generation: self.generation,
                text: self.search.query_text.clone(),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Prev,
                cursor: target.cursor.clone(),
                limit: VIEW_PAGE_SIZE,
                reanchor_after_row_id: None,
                reanchor_page_index: target.checkpoint,
            }
        } else {
            self.page_work(
                PageRequestDirection::Prev,
                target.cursor.clone(),
                self.read_version.clone(),
            )
        };
        self.prev_page_slot = Some((target, cx.run(work)));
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
        cx.cancel_slot(&mut self.prefetch_slot);
        cx.cancel_slot(&mut self.preview_slot);
        cx.cancel_slot(&mut self.media_resolve_slot);
        for (cmd_id, (_, task)) in std::mem::take(&mut self.rerandomize_tasks) {
            cx.cancel(task);
            self.pending_actions.retain(|id| id != &cmd_id);
        }

        let generation = self.bump_generation();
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

    fn stitched_sections_and_rows(&self) -> (Vec<SectionSnapshot>, Vec<ViewRow>) {
        let mut sections = Vec::new();
        let mut rows = Vec::new();
        let mut last_section_paths: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for (page_idx, page) in self.pages.iter().enumerate() {
            for sec in &page.sections {
                // Stitch adjacent pages cleanly without duplicating a continuing section header!
                let duplicate_continuation = page_idx > 0
                    && sec.continued_from_previous
                    && last_section_paths
                        .get(&sec.level)
                        .is_some_and(|prev| *prev == sec.path);
                if !duplicate_continuation {
                    sections.push(sec.clone());
                }
                last_section_paths.insert(sec.level, sec.path.clone());
            }
            rows.extend(page.rows.iter().cloned());
        }
        (sections, rows)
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

    fn dispatch_primary_query(
        &mut self,
        direction: PageRequestDirection,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        self.cancel_page_slots(cx);
        self.cancel_column_tasks(cx);
        self.reset_search_checkpoints();
        self.bump_generation();
        self.phase = ViewPhase::Loading;
        self.run_primary_page(direction, None, None, cx);
    }

    fn run_primary_page(
        &mut self,
        direction: PageRequestDirection,
        cursor: Option<String>,
        expected_read_version: Option<ItemReadVersion>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let work = self.page_work(direction, cursor, expected_read_version);
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    fn page_work(
        &self,
        direction: PageRequestDirection,
        cursor: Option<String>,
        expected_read_version: Option<ItemReadVersion>,
    ) -> ViewWork {
        let effective = self.effective_spec();
        let display_fields = self.requested_display_fields(&effective);
        let batch_member_ids = self.batch_member_ids();
        ViewWork::QueryPage {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            generation: self.generation,
            spec: Box::new(effective),
            scope: self.scope.clone(),
            direction,
            cursor,
            expected_read_version,
            limit: VIEW_PAGE_SIZE,
            display_fields,
            directory_mount: self.directory_mount.clone().map(Box::new),
            directory_key: self.active_directory_key.clone(),
            batch_member_ids,
        }
    }

    fn take_page_slot(&mut self, id: TaskId, direction: &PageRequestDirection) -> bool {
        // Always release the completed task, even across generations. The
        // opposite direction may have evicted its boundary at the same version.
        match direction {
            PageRequestDirection::Next => self
                .next_page_slot
                .take_if(|(_, task)| *task == id)
                .is_some_and(|(cursor, _)| self.next_cursor() == Some(cursor.as_str())),
            PageRequestDirection::Prev => self
                .prev_page_slot
                .take_if(|(_, task)| *task == id)
                .is_some_and(|(target, _)| self.previous_page() == Some(target)),
            _ => false,
        }
    }

    fn reopen_directory(
        &mut self,
        column_index: Option<usize>,
        direction: PageRequestDirection,
        cx: &mut Context<ViewWork, ViewFact>,
    ) -> bool {
        if self.directory_retries >= 3 {
            return false;
        }
        let attempt = self.directory_retries + 1;
        self.cancel_page_slots(cx);
        self.cancel_column_tasks(cx);
        self.bump_generation();
        self.directory_retries = attempt;
        // A child refresh replaces the mount used by every ancestor, including
        // page-zero checkpoints with no cursor to detect an obsolete generation.
        if let Some(nav) = &self.column_navigator
            && let Some(active) = nav.columns.last()
            && (column_index.is_some() || active.column_index > 0)
        {
            let requested = column_index.unwrap_or(active.column_index);
            let columns = nav
                .columns
                .iter()
                .map(|old| {
                    ColumnState::new_empty(
                        old.column_index,
                        old.title.clone(),
                        old.path.clone(),
                        old.directory_key.clone(),
                        self.generation,
                        false,
                    )
                })
                .collect();
            self.run_column_recovery(
                ColumnRecovery {
                    requested,
                    direction,
                    mount: None,
                    columns,
                    index: 0,
                    target_end: None,
                },
                cx,
            );
        } else {
            self.run_primary_page(direction, None, None, cx);
        }
        true
    }

    fn run_column_recovery(
        &mut self,
        recovery: ColumnRecovery,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let col = &recovery.columns[recovery.index];
        // Only the first read opens the mount. Even the first page of each subsequent
        // directory must use that exact generation, with an empty start cursor.
        let direction = if recovery.mount.is_none() {
            PageRequestDirection::Initial
        } else {
            PageRequestDirection::Next
        };
        let version = recovery.mount.as_ref().map(|mount| ItemReadVersion {
            epoch: mount.generation.epoch.clone(),
            change_head: mount.generation.change_head,
        });
        let mut work = self.page_work(direction, col.cursor.clone(), version);
        if let ViewWork::QueryPage {
            directory_mount,
            directory_key,
            ..
        } = &mut work
        {
            *directory_mount = recovery.mount.clone().map(Box::new);
            *directory_key = col.directory_key.clone();
        }
        self.column_recovery = Some(recovery);
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    fn receive_column_recovery(
        &mut self,
        mut recovery: ColumnRecovery,
        page: &ResidentPage,
        version: &ItemReadVersion,
        mount: Option<&DirectoryMountContext>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let Some(mount) = mount.filter(|m| {
            m.generation.change_head == version.change_head
                && m.generation.epoch == version.epoch
                && recovery
                    .mount
                    .as_ref()
                    .is_none_or(|expected| expected == *m)
        }) else {
            self.directory_retries = 0;
            self.phase = ViewPhase::Stale;
            self.last_refresh_error =
                Some(UiError::version_changed("inconsistent directory mount"));
            self.refresh_notice = Some(RefreshNotice::CursorInvalidated);
            self.revision = self.revision.saturating_add(1);
            return;
        };
        recovery.mount.get_or_insert_with(|| mount.clone());
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let index = recovery.index;
        let col = &mut recovery.columns[index];
        let old = &nav.columns[index];
        let direction = if col.pages.is_empty() {
            PageRequestDirection::Initial
        } else {
            PageRequestDirection::Next
        };
        col.apply_loaded_page(direction, page.clone());

        // Directory pages are forward-only. Rebuild checkpoints from the start and
        // follow the old window's leading row if inserts have shifted its page.
        let end = col.window_start_index + col.pages.len();
        let mut count = old.pages.len();
        if index == recovery.requested {
            match recovery.direction {
                PageRequestDirection::Next => count += 1,
                PageRequestDirection::Prev => count = count.saturating_sub(1),
                _ => {}
            }
        }
        let requested_end = old.window_start_index + count.max(1);
        let target = recovery.target_end.get_or_insert(requested_end);
        if let Some(first) = old.rows.first()
            && page.rows.iter().any(|row| row.row_id == first.row_id)
        {
            // Never chase a moving boundary beyond one additional resident window.
            *target =
                (end.saturating_sub(1) + count.max(1)).min(requested_end + MAX_RESIDENT_PAGES);
        }
        // A selected parent is also the route back into the child. A prepend
        // can move it past the old window even when the leading row stayed put.
        let seek_parent = index < recovery.requested
            && end >= *target
            && end < requested_end + MAX_RESIDENT_PAGES
            && old.selection.as_ref().is_some_and(|selected| {
                old.rows.iter().any(|row| &row.row_id == selected)
                    && !col.rows.iter().any(|row| &row.row_id == selected)
            });
        if col.has_more && (end < *target || seek_parent) {
            self.run_column_recovery(recovery, cx);
            return;
        }
        col.selection = old.selection.clone();
        col.anchor = old.anchor.clone();
        if index + 1 < recovery.columns.len() {
            recovery.index += 1;
            recovery.target_end = None;
            self.run_column_recovery(recovery, cx);
            return;
        }
        let retained: BTreeSet<_> = recovery
            .columns
            .iter()
            .flat_map(|col| col.rows.iter().map(|r| &r.row_id))
            .collect();
        let evicted_row_ids: Vec<_> = nav
            .columns
            .iter()
            .flat_map(|col| &col.rows)
            .filter(|row| !retained.contains(&row.row_id))
            .map(|row| row.row_id.clone())
            .collect();
        nav.columns = recovery.columns;
        let active = &nav.columns[index];
        if let Some(file) = &nav.inspector_file {
            nav.inspector_file = active
                .rows
                .iter()
                .find(|r| r.row_id == file.row_id)
                .cloned()
                .map(Box::new);
        }
        self.pages = active.pages.clone();
        self.directory_window_start_index = active.window_start_index;
        self.directory_checkpoints = active.page_checkpoints.clone();
        self.directory_checkpoint_base_index = active.checkpoint_base_index;
        self.total_rows = active.rows.len() as u64;
        self.directory_mount = recovery.mount;
        self.directory_retries = 0;
        self.last_refresh_error = None;
        if matches!(self.refresh_notice, Some(RefreshNotice::CursorInvalidated)) {
            self.refresh_notice = None;
        }
        self.accept_read_version(version);
        self.phase = if self.pages.is_empty() {
            ViewPhase::Empty
        } else {
            ViewPhase::Ready
        };
        self.revision = self.revision.saturating_add(1);
        if !evicted_row_ids.is_empty() {
            cx.fact(ViewFact::PagesEvicted {
                session_id: self.session_id.clone(),
                evicted_row_ids,
            });
        }
    }

    fn recover_page(
        &mut self,
        forward: bool,
        attempts: u8,
        cx: &mut Context<ViewWork, ViewFact>,
    ) -> bool {
        if attempts > 3 {
            return false;
        }
        let edge = if forward {
            self.pages.back().and_then(|p| p.rows.last())
        } else {
            self.pages.front().and_then(|p| p.rows.first())
        };
        let Some(anchor) = edge.map(row_anchor) else {
            return false;
        };
        let start = self.browsing_start.take();
        self.cancel_page_slots(cx);
        self.browsing_start = start;
        self.bump_generation();
        self.recovery = Some(PageRecovery {
            forward,
            attempts,
            version: None,
            pages: VecDeque::new(),
            neighbor: None,
        });
        self.run_primary_page(PageRequestDirection::Relocate { anchor }, None, None, cx);
        true
    }

    fn trim_before_start(&self, page: &mut ResidentPage) {
        let Some(start) = &self.browsing_start else {
            return;
        };
        let offset = page
            .rows
            .iter()
            .position(|r| r.row_id == start.row_id)
            .or_else(|| {
                let keys = start.last_known_keys.as_ref()?;
                let index = page.rows.partition_point(|r| r.sort_keys < *keys);
                (index > 0).then_some(index)
            });
        if let Some(offset) = offset {
            page.rows.drain(..offset);
            page.sections
                .retain(|s| page.rows.iter().any(|r| r.group_path.starts_with(&s.path)));
            page.has_previous = false;
            page.prev_cursor = None;
        }
    }

    fn receive_recovery_page(
        &mut self,
        mut recovery: PageRecovery,
        reply: &ViewReply,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let ViewReply::PageLoaded {
            direction,
            read_version: version,
            page,
            anchor_row_id,
            total_rows,
            ..
        } = reply
        else {
            unreachable!()
        };
        let anchor_id = anchor_row_id.as_deref();
        let mut page = page.clone();
        if recovery.version.as_ref().is_some_and(|v| v != version) {
            if self.recover_page(recovery.forward, recovery.attempts + 1, cx) {
                return;
            }
            self.refresh_notice
                .get_or_insert(RefreshNotice::CursorInvalidated);
            self.phase = ViewPhase::Stale;
            self.revision = self.revision.saturating_add(1);
            return;
        }
        recovery.version = Some(version.clone());
        self.trim_before_start(&mut page);
        // Keep the whole relocated page, including the unvisited suffix/prefix.
        // Only cross the next cursor immediately if the boundary is at the edge.
        let mut follow = None;
        if let PageRequestDirection::Relocate { anchor } = direction {
            recovery.neighbor = anchor_id.map(str::to_owned);
            if recovery.forward {
                if page.rows.last().is_some_and(|r| r.row_id == anchor.row_id) {
                    follow = page
                        .next_cursor
                        .clone()
                        .map(|c| (PageRequestDirection::Next, c));
                }
            } else if page
                .rows
                .first()
                .is_some_and(|r| Some(r.row_id.as_str()) == anchor_id)
            {
                follow = page
                    .prev_cursor
                    .clone()
                    .map(|c| (PageRequestDirection::Prev, c));
            }
        }
        if !page.rows.is_empty() {
            if matches!(direction, PageRequestDirection::Prev) {
                recovery.pages.push_front(page);
            } else {
                recovery.pages.push_back(page);
            }
        } else if let Some(front) = recovery.pages.front_mut() {
            front.has_previous = false;
            front.prev_cursor = None;
        }
        // Restore context on the other side of the boundary for scroll compensation.
        if follow.is_none() && recovery.pages.len() < MAX_RESIDENT_PAGES {
            let far = if recovery.forward {
                self.pages.front().and_then(|p| p.rows.first())
            } else {
                self.pages.back().and_then(|p| p.rows.last())
            };
            if far.is_some_and(|old| {
                !recovery
                    .pages
                    .iter()
                    .flat_map(|p| &p.rows)
                    .any(|r| r.row_id == old.row_id)
            }) {
                follow = if recovery.forward {
                    recovery
                        .pages
                        .front()
                        .and_then(|p| p.prev_cursor.clone())
                        .map(|c| (PageRequestDirection::Prev, c))
                } else {
                    recovery
                        .pages
                        .back()
                        .and_then(|p| p.next_cursor.clone())
                        .map(|c| (PageRequestDirection::Next, c))
                };
            }
        }
        if let Some((dir, cursor)) = follow {
            self.recovery = Some(recovery);
            self.run_primary_page(dir, Some(cursor), Some(version.clone()), cx);
            return;
        }

        let old = std::mem::replace(&mut self.pages, recovery.pages);
        let retained: BTreeSet<_> = self
            .pages
            .iter()
            .flat_map(|p| &p.rows)
            .map(|r| r.row_id.as_str())
            .collect();
        let evicted_row_ids: Vec<_> = old
            .into_iter()
            .flat_map(|p| p.rows)
            .filter(|r| !retained.contains(r.row_id.as_str()))
            .map(|r| r.row_id)
            .collect();
        if !evicted_row_ids.is_empty() {
            cx.fact(ViewFact::PagesEvicted {
                session_id: self.session_id.clone(),
                evicted_row_ids,
            });
        }
        self.anchor = self
            .anchor
            .as_ref()
            .and_then(|a| self.find_row(&a.row_id))
            .or_else(|| self.visible_row_ids.iter().find_map(|id| self.find_row(id)))
            .or_else(|| {
                recovery
                    .neighbor
                    .as_deref()
                    .and_then(|id| self.find_row(id))
            })
            .map(row_anchor);
        if self.refresh_notice.is_none() {
            self.refresh_notice = Some(RefreshNotice::NewItemsAvailable {
                version: version.clone(),
            });
        }
        self.accept_read_version(version);
        self.total_rows = *total_rows;
        self.phase = if self.pages.is_empty() {
            ViewPhase::Empty
        } else {
            ViewPhase::Ready
        };
        self.last_refresh_error = None;
        self.revision = self.revision.saturating_add(1);
    }

    fn dispatch_search(&mut self, cursor: Option<String>, cx: &mut Context<ViewWork, ViewFact>) {
        self.cancel_page_slots(cx);
        self.reset_search_checkpoints();
        self.search_rating_mutated = false;
        let generation = self.bump_generation();
        self.phase = ViewPhase::Loading;
        let work = ViewWork::ExecuteSearch {
            session_id: self.session_id.clone(),
            generation,
            text: self.search.query_text.clone(),
            scope: self.scope.clone(),
            direction: PageRequestDirection::Initial,
            cursor,
            limit: VIEW_PAGE_SIZE,
            reanchor_after_row_id: None,
            reanchor_page_index: None,
        };
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    fn evict_front_if_needed(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let is_directory =
            !self.search.is_active && matches!(self.spec.source, ViewSource::Directory { .. });
        while self.pages.len() > MAX_RESIDENT_PAGES {
            if let Some(evicted) = self.pages.pop_front() {
                if self.search.is_active {
                    self.search_window_start_index =
                        self.search_window_start_index.saturating_add(1);
                } else if is_directory {
                    self.directory_window_start_index =
                        self.directory_window_start_index.saturating_add(1);
                }
                let dir_has_prev =
                    self.directory_window_start_index > self.directory_checkpoint_base_index;
                let dir_prev_cursor = if is_directory && dir_has_prev {
                    self.directory_checkpoint(self.directory_window_start_index - 1)
                        .flatten()
                } else {
                    None
                };
                if let Some(first) = self.pages.front_mut() {
                    if self.search.is_active {
                        first.has_previous =
                            self.search_window_start_index > self.search_checkpoint_base_index;
                    } else if is_directory {
                        first.has_previous = dir_has_prev;
                        first.prev_cursor = dir_prev_cursor;
                    } else {
                        first.has_previous = true;
                    }
                }
                let evicted_row_ids = evicted.rows.into_iter().map(|r| r.row_id).collect();
                cx.fact(ViewFact::PagesEvicted {
                    session_id: self.session_id.clone(),
                    evicted_row_ids,
                });
            }
        }
    }

    fn evict_back_if_needed(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        while self.pages.len() > MAX_RESIDENT_PAGES {
            if let Some(evicted) = self.pages.pop_back() {
                if let Some(last) = self.pages.back_mut() {
                    last.has_more = true;
                }
                let evicted_row_ids = evicted.rows.into_iter().map(|r| r.row_id).collect();
                cx.fact(ViewFact::PagesEvicted {
                    session_id: self.session_id.clone(),
                    evicted_row_ids,
                });
            }
        }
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
        let mut new_seed = requested_seed
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(generate_random_seed);
        if new_seed == existing_seed {
            new_seed = generate_random_seed();
        }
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
        let generation = self.bump_generation();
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

    // Flat sources share the session's resident window across layouts. Only
    // directories have independent ancestor columns and mount checkpoints.
    fn uses_projected_column(&self) -> bool {
        self.search.is_active || matches!(self.spec.source, ViewSource::Works)
    }

    fn projected_column_navigator(
        &self,
        rows: &[ViewRow],
        has_previous: bool,
        has_next: bool,
    ) -> ColumnNavigatorSnapshot {
        let mut col = ColumnState::new_empty(
            0,
            if self.search.is_active {
                format!("Search: {}", self.search.query_text)
            } else {
                self.spec.name.clone()
            },
            Vec::new(),
            None,
            self.generation,
            matches!(self.phase, ViewPhase::Loading) || self.recovery.is_some(),
        );
        col.rows = rows.to_vec();
        col.selection = self.selection.clone();
        col.anchor = self.anchor.clone();
        col.has_prev = has_previous;
        col.has_more = has_next;
        col.prev_cursor = self.pages.front().and_then(|p| p.prev_cursor.clone());
        col.cursor = self.pages.back().and_then(|p| p.next_cursor.clone());
        if self.search.is_active {
            col.window_start_index = self.search_window_start_index;
        }
        col.resident_page_count = self.pages.len();
        let inspector_file = self
            .selection
            .as_deref()
            .and_then(|sel| rows.iter().find(|r| r.row_id == sel))
            .filter(|r| !r.binding.as_ref().is_some_and(|b| b.is_directory))
            .cloned()
            .map(Box::new);
        ColumnNavigatorSnapshot {
            breadcrumb_collapsed_ancestors: Vec::new(),
            visible_column_indices: vec![0],
            columns: vec![col],
            inspector_file,
        }
    }
}

impl Feature for ViewSession {
    const SCHEMA: &'static str = "trove.ui.view_session/v1";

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
            list_columns,
            resolved_media: self.resolved_media.clone(),
            media_error: self.media_error.clone(),
            last_refresh_error: self.last_refresh_error.clone(),
            batch_context: self.batch_context.clone(),
            random_order_rules,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        _step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: ViewReply::PageLoaded { .. },
                ..
            } => vec![ViewMetric::PageLoaded],
            Input::Receive {
                reply: ViewReply::SearchLoaded { .. },
                ..
            } => vec![ViewMetric::SearchCompleted],
            Input::Send(ViewIntent::SetLayout { .. }) => vec![ViewMetric::LayoutSwitched],
            Input::Send(ViewIntent::ColumnSelectEntry { .. }) => vec![ViewMetric::ColumnDrilled],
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
                    if !visible_row_ids.is_empty() {
                        cx.run_latest(
                            &mut self.prefetch_slot,
                            ViewWork::PrefetchWindow {
                                session_id: self.session_id.clone(),
                                generation: self.generation,
                                row_ids: visible_row_ids.clone(),
                            },
                        );
                    } else {
                        cx.cancel_slot(&mut self.prefetch_slot);
                    }
                }
                ViewIntent::OpenMedia {
                    row_id,
                    member_index,
                } => {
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
                    cx.run_latest(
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
                }
                ViewIntent::SetLayout { layout } => {
                    // Preserves scope, groups, orders, active directory scope, ancestor columns,
                    // selection, and anchor across List / Gallery / Column switches (A02/A07)!
                    let supported = ViewCapabilities::for_source(
                        self.spec.source.kind(),
                        self.has_random_order(),
                    )
                    .supported_layouts;
                    if !supported.contains(layout) {
                        return;
                    }
                    let prev_layout = self.layout;
                    self.layout = *layout;
                    if self.uses_projected_column() {
                        self.revision = self.revision.saturating_add(1);
                        return;
                    }
                    if *layout == ViewLayout::Column {
                        if self.column_navigator.is_none() {
                            let root_path = if !self.restored_path.is_empty() {
                                self.restored_path.clone()
                            } else {
                                match &self.spec.source {
                                    trove_core::library::views::ViewSource::Directory {
                                        subroot,
                                        ..
                                    } => subroot.clone(),
                                    _ => Vec::new(),
                                }
                            };
                            let root_key = self.active_directory_key.clone().or_else(|| {
                                self.directory_mount
                                    .as_ref()
                                    .map(|m| m.effective_root.clone())
                            });
                            let mut nav =
                                ColumnNavigator::new(self.spec.name.clone(), root_path, root_key);
                            if !self.pages.is_empty()
                                && let Some(root) = nav.columns.first_mut()
                            {
                                root.restore_pages_window(
                                    self.pages.clone(),
                                    self.directory_window_start_index,
                                    self.directory_checkpoints.clone(),
                                    self.directory_checkpoint_base_index,
                                );
                                root.selection = self.selection.clone();
                                root.anchor = self.anchor.clone();
                            }
                            self.column_navigator = Some(nav);
                        } else if let Some(nav) = &mut self.column_navigator
                            && let Some(active) = nav.columns.last_mut()
                        {
                            if !self.pages.is_empty()
                                && (active.pages.is_empty() || prev_layout != ViewLayout::Column)
                            {
                                active.restore_pages_window(
                                    self.pages.clone(),
                                    self.directory_window_start_index,
                                    self.directory_checkpoints.clone(),
                                    self.directory_checkpoint_base_index,
                                );
                            }
                            if self.selection.is_some() {
                                active.selection = self.selection.clone();
                            }
                            if self.anchor.is_some() {
                                active.anchor = self.anchor.clone();
                            }
                            if let Some(sel) = active.selection.as_deref()
                                && let Some(row) = active.rows.iter().find(|r| r.row_id == sel)
                                && !row.binding.as_ref().is_some_and(|b| b.is_directory)
                            {
                                nav.inspector_file = Some(Box::new(row.clone()));
                            }
                        }
                    } else if prev_layout == ViewLayout::Column
                        && let Some(nav) = &self.column_navigator
                        && let Some(active) = nav.columns.last()
                    {
                        // Leaving Column -> List / Gallery: preserve full ancestor chain AND
                        // bounded 3-page window checkpoints (`window_start_index`, `prev_cursor`,
                        // `has_prev`) so returning to Column or scrolling up NEVER loses evicted pages!
                        self.active_directory_key = active.directory_key.clone();
                        self.restored_path = active.path.clone();
                        self.directory_window_start_index = active.window_start_index;
                        self.directory_checkpoints = active.page_checkpoints.clone();
                        self.directory_checkpoint_base_index = active.checkpoint_base_index;
                        if active.selection.is_some() {
                            self.selection = active.selection.clone();
                        }
                        if active.anchor.is_some() {
                            self.anchor = active.anchor.clone();
                        }
                        if !active.pages.is_empty() {
                            self.pages = active.pages.clone();
                            if let Some(front) = self.pages.front_mut() {
                                front.has_previous = active.has_prev;
                                front.prev_cursor = active.prev_cursor.clone();
                            }
                            self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                                ViewPhase::Empty
                            } else {
                                ViewPhase::Ready
                            };
                        } else if !active.rows.is_empty() {
                            self.pages.clear();
                            self.pages.push_back(ResidentPage {
                                sections: Vec::new(),
                                rows: active.rows.clone(),
                                next_cursor: active.cursor.clone(),
                                prev_cursor: active.prev_cursor.clone(),
                                has_more: active.has_more,
                                has_previous: active.has_prev,
                                verified_definition_version: None,
                            });
                            self.phase = ViewPhase::Ready;
                        } else if active.directory_key.is_some() && self.directory_mount.is_some() {
                            let dir = match self.anchor.clone() {
                                Some(anchor) => PageRequestDirection::Relocate { anchor },
                                None => PageRequestDirection::Initial,
                            };
                            self.dispatch_primary_query(dir, cx);
                            return;
                        }
                    }
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::EnterSearch => {
                    if !self.search.is_active && self.search.restore_context.is_none() {
                        let path = self.current_path();
                        self.search.restore_context = Some(SearchRestoreContext {
                            path,
                            query_override: self.query_override.clone(),
                            selection: self.selection.clone(),
                            anchor: self.anchor.clone(),
                            layout: self.layout,
                        });
                        // Cancel & clear any in-flight column page tasks BEFORE saving so exiting
                        // search NEVER resurrects stale `pending_task`/`pending_prev_task` handles!
                        self.cancel_column_tasks(cx);
                        self.search_saved_column_navigator = self.column_navigator.clone();
                        self.search_saved_directory_key = self.active_directory_key.clone();
                    }
                    self.search.input_expanded = true;
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::UpdateSearchText { text } => {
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
                    self.search.is_active = true;
                    self.search.input_expanded = true;
                    self.search.query_text = text.clone();
                    if text.trim().is_empty() {
                        cx.cancel_slot(&mut self.primary_query_slot);
                        self.cancel_page_slots(cx);
                        self.reset_search_checkpoints();
                        self.pages.clear();
                        self.total_rows = 0;
                        self.phase = ViewPhase::Idle;
                        self.bump_generation();
                    } else {
                        self.dispatch_search(None, cx);
                    }
                }
                ViewIntent::SubmitSearch => {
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
                    cx.cancel_slot(&mut self.primary_query_slot);
                    self.cancel_page_slots(cx);
                    self.reset_search_checkpoints();
                    self.search.is_active = false;
                    self.search.input_expanded = false;
                    self.search.query_text.clear();
                    self.search.readiness = SearchReadinessPhase::Ready;
                    self.search_rating_mutated = false;
                    let was_stale = std::mem::take(&mut self.underlying_view_stale);
                    if let Some(mut saved_nav) = self.search_saved_column_navigator.take() {
                        for col in &mut saved_nav.columns {
                            col.clear_pending_tasks();
                        }
                        self.column_navigator = Some(saved_nav);
                    }
                    self.active_directory_key = self.search_saved_directory_key.take();
                    let restored = self.search.restore_context.take();
                    if let Some(ctx) = restored {
                        self.query_override = ctx.query_override;
                        self.restored_path = ctx.path;
                        self.selection = ctx.selection.clone();
                        self.anchor = ctx.anchor.clone();
                        self.layout = ctx.layout;
                        let dir = match ctx.anchor {
                            Some(mut anchor) => {
                                if was_stale {
                                    anchor.last_known_keys = None;
                                }
                                PageRequestDirection::Relocate { anchor }
                            }
                            None => PageRequestDirection::Initial,
                        };
                        self.dispatch_primary_query(dir, cx);
                        cx.fact(ViewFact::SearchExitedRestored {
                            session_id: self.session_id.clone(),
                            restored_selection: ctx.selection,
                        });
                    } else {
                        self.dispatch_primary_query(PageRequestDirection::Initial, cx);
                        cx.fact(ViewFact::SearchExitedRestored {
                            session_id: self.session_id.clone(),
                            restored_selection: self.selection.clone(),
                        });
                    }
                }
                ViewIntent::ColumnSelectEntry {
                    column_index,
                    row_id,
                } => {
                    if self.uses_projected_column() {
                        if *column_index == 0
                            && let Some(row) = self.find_row(row_id).cloned()
                        {
                            self.selection = Some(row.row_id.clone());
                            self.anchor = Some(ViewAnchor {
                                row_id: row.row_id,
                                last_known_keys: (!row.sort_keys.is_empty())
                                    .then_some(row.sort_keys),
                            });
                            self.revision = self.revision.saturating_add(1);
                        }
                        return;
                    }
                    if self.column_recovery.take().is_some() {
                        cx.cancel_slot(&mut self.primary_query_slot);
                        self.directory_retries = 0;
                    }
                    let next_gen = self.bump_generation();
                    let directory_mount = self.directory_mount.clone().map(Box::new);
                    let Some(nav) = &mut self.column_navigator else {
                        return;
                    };
                    let outcome = nav.select_entry(*column_index, row_id, next_gen);
                    for task_id in outcome.cancelled_tasks {
                        cx.cancel(task_id);
                    }
                    if let Some(opened) = outcome.opened_column {
                        let new_idx = opened.column_index;
                        self.active_directory_key = opened.directory_key.clone();
                        self.restored_path = opened.path.clone();
                        let task = cx.run(ViewWork::LoadColumnPage {
                            session_id: self.session_id.clone(),
                            column_index: new_idx,
                            column_generation: next_gen,
                            path: opened.path,
                            directory_key: opened.directory_key,
                            directory_mount,
                            direction: PageRequestDirection::Initial,
                            cursor: None,
                            limit: VIEW_PAGE_SIZE,
                        });
                        if let Some(col) = nav.columns.get_mut(new_idx) {
                            col.pending_task = Some(task);
                        }
                    } else if let Some(col) = nav.columns.get(*column_index) {
                        self.active_directory_key = col.directory_key.clone();
                        self.restored_path = col.path.clone();
                        self.selection = col.selection.clone();
                        self.anchor = col.anchor.clone();
                        self.directory_window_start_index = col.window_start_index;
                        self.directory_checkpoints = col.page_checkpoints.clone();
                        self.directory_checkpoint_base_index = col.checkpoint_base_index;
                        if !col.pages.is_empty() {
                            self.pages = col.pages.clone();
                        }
                    }
                }
                ViewIntent::ColumnBack => {
                    if self.search.is_active {
                        return;
                    }
                    let cancelled_recovery = self.column_recovery.take().is_some();
                    if cancelled_recovery {
                        cx.cancel_slot(&mut self.primary_query_slot);
                        self.directory_retries = 0;
                        self.bump_generation();
                    }
                    let Some(nav) = &mut self.column_navigator else {
                        return;
                    };
                    let (cancelled, parent_anchor) = nav.go_back_all_cancelled();
                    for task_id in cancelled {
                        cx.cancel(task_id);
                    }
                    if let Some(anchor) = parent_anchor {
                        self.selection = Some(anchor.row_id.clone());
                        self.anchor = Some(anchor);
                    }
                    if let Some(active) = nav.columns.last() {
                        self.active_directory_key = active.directory_key.clone();
                        self.restored_path = active.path.clone();
                        self.directory_window_start_index = active.window_start_index;
                        self.directory_checkpoints = active.page_checkpoints.clone();
                        self.directory_checkpoint_base_index = active.checkpoint_base_index;
                        if !active.pages.is_empty() {
                            self.pages = active.pages.clone();
                            self.total_rows = active.rows.len() as u64;
                            if cancelled_recovery && self.phase == ViewPhase::Loading {
                                self.phase = ViewPhase::Ready;
                            }
                        }
                    }
                    self.revision = self.revision.saturating_add(1);
                }
                ViewIntent::ColumnRequestPage { column_index } => {
                    if self.column_recovery.is_some() {
                        return;
                    }
                    if self.uses_projected_column() {
                        if *column_index == 0 {
                            self.request_next_page(cx);
                        }
                        return;
                    }
                    let directory_mount = self.directory_mount.clone().map(Box::new);
                    let Some(nav) = &mut self.column_navigator else {
                        return;
                    };
                    let Some(col) = nav.columns.get_mut(*column_index) else {
                        return;
                    };
                    if !col.has_more || col.pending_task.is_some() {
                        return;
                    }
                    let expected_end = col.window_start_index.saturating_add(col.pages.len());
                    let expected_cursor = col.cursor.clone();
                    col.loading = true;
                    let task = cx.run(ViewWork::LoadColumnPage {
                        session_id: self.session_id.clone(),
                        column_index: *column_index,
                        column_generation: col.generation,
                        path: col.path.clone(),
                        directory_key: col.directory_key.clone(),
                        directory_mount,
                        direction: PageRequestDirection::Next,
                        cursor: expected_cursor.clone(),
                        limit: VIEW_PAGE_SIZE,
                    });
                    col.pending_task = Some(task);
                    col.pending_next_expected = Some((task, expected_end, expected_cursor));
                }
                ViewIntent::ColumnRequestPrevPage { column_index } => {
                    if self.column_recovery.is_some() {
                        return;
                    }
                    if self.uses_projected_column() {
                        if *column_index == 0 {
                            self.request_prev_page(cx);
                        }
                        return;
                    }
                    let directory_mount = self.directory_mount.clone().map(Box::new);
                    let Some(nav) = &mut self.column_navigator else {
                        return;
                    };
                    let Some(col) = nav.columns.get_mut(*column_index) else {
                        return;
                    };
                    if !col.has_prev
                        || col.pending_prev_task.is_some()
                        || col.window_start_index <= col.checkpoint_base_index
                    {
                        return;
                    }
                    let target_page_idx = col.window_start_index - 1;
                    let Some(start_cursor) = col.checkpoint(target_page_idx) else {
                        return;
                    };
                    col.loading = true;
                    let task = cx.run(ViewWork::LoadColumnPage {
                        session_id: self.session_id.clone(),
                        column_index: *column_index,
                        column_generation: col.generation,
                        path: col.path.clone(),
                        directory_key: col.directory_key.clone(),
                        directory_mount,
                        direction: PageRequestDirection::Prev,
                        cursor: start_cursor.clone(),
                        limit: VIEW_PAGE_SIZE,
                    });
                    col.pending_prev_task = Some(task);
                    col.pending_prev_expected = Some((task, target_page_idx, start_cursor));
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
                    self.batch_context = context.clone();
                    self.revision = self.revision.saturating_add(1);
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
                    cx.cancel_slot(&mut self.prefetch_slot);
                    cx.cancel_slot(&mut self.preview_slot);
                    cx.cancel_slot(&mut self.media_resolve_slot);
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
            Input::Receive { id, reply } => match reply {
                ViewReply::PageLoaded {
                    generation,
                    direction,
                    read_version,
                    page,
                    total_rows,
                    anchor_row_id,
                    directory_mount,
                } => {
                    let continuation = self.take_page_slot(*id, direction);
                    if *generation != self.generation {
                        return;
                    }
                    if self.primary_query_slot == Some(*id) {
                        self.primary_query_slot = None;
                        if let Some(recovery) = self.column_recovery.take() {
                            self.receive_column_recovery(
                                recovery,
                                page,
                                read_version,
                                directory_mount.as_deref(),
                                cx,
                            );
                            return;
                        }
                        self.directory_retries = 0;
                        if let Some(recovery) = self.recovery.take() {
                            self.receive_recovery_page(recovery, reply, cx);
                            return;
                        }
                    } else if !continuation {
                        return;
                    } else if self.uses_view_cursor()
                        && self.read_version.as_ref() != Some(read_version)
                    {
                        self.recover_page(matches!(direction, PageRequestDirection::Next), 1, cx);
                        return;
                    }
                    if self.definition_version.is_none()
                        && let Some(ver) = page.verified_definition_version.clone()
                    {
                        self.definition_version = Some(ver);
                    }
                    self.total_rows = *total_rows;
                    // Only replacing the window can satisfy a refresh notice.
                    if !continuation {
                        self.refresh_notice = None;
                    }
                    self.accept_read_version(read_version);
                    self.last_refresh_error = None;
                    self.underlying_view_stale = false;
                    if let Some(mount) = directory_mount {
                        self.directory_mount = Some((**mount).clone());
                    }
                    let is_directory = matches!(self.spec.source, ViewSource::Directory { .. });
                    match direction {
                        PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                            self.pages.clear();
                            if self.uses_view_cursor() && !page.has_previous {
                                self.browsing_start = page.rows.first().map(row_anchor);
                            }
                            if is_directory {
                                self.reset_directory_checkpoints();
                                self.record_directory_checkpoint(0, None);
                            }
                            if !page.rows.is_empty() {
                                self.pages.push_back(page.clone());
                            }
                            if let Some(nav) = &mut self.column_navigator {
                                if nav.columns.len() == 1 && self.active_directory_key.is_none() {
                                    if let Some(mount) = &self.directory_mount {
                                        nav.columns[0].directory_key =
                                            Some(mount.effective_root.clone());
                                    }
                                    nav.columns[0].apply_loaded_page(
                                        PageRequestDirection::Initial,
                                        page.clone(),
                                    );
                                    nav.columns[0].loading = false;
                                } else if let Some(active) = nav.columns.last_mut()
                                    && active.directory_key == self.active_directory_key
                                {
                                    active.apply_loaded_page(
                                        PageRequestDirection::Initial,
                                        page.clone(),
                                    );
                                    active.loading = false;
                                }
                            }
                            if let Some(anc_id) = anchor_row_id
                                && let Some(row) = self.find_row(anc_id)
                            {
                                self.anchor = Some(ViewAnchor {
                                    row_id: row.row_id.clone(),
                                    last_known_keys: (!row.sort_keys.is_empty())
                                        .then(|| row.sort_keys.clone()),
                                });
                            }
                        }
                        PageRequestDirection::Next => {
                            if is_directory {
                                let new_page_idx = self
                                    .directory_window_start_index
                                    .saturating_add(self.pages.len());
                                let start_cursor =
                                    self.pages.back().and_then(|p| p.next_cursor.clone());
                                self.record_directory_checkpoint(new_page_idx, start_cursor);
                            }
                            self.pages.push_back(page.clone());
                            self.evict_front_if_needed(cx);
                            if let Some(nav) = &mut self.column_navigator {
                                let is_root = nav.columns.len() == 1;
                                if let Some(active) = nav.columns.last_mut()
                                    && (is_root
                                        || active.directory_key == self.active_directory_key)
                                {
                                    active.restore_pages_window(
                                        self.pages.clone(),
                                        self.directory_window_start_index,
                                        self.directory_checkpoints.clone(),
                                        self.directory_checkpoint_base_index,
                                    );
                                }
                            }
                        }
                        PageRequestDirection::Prev => {
                            let mut restored_page = page.clone();
                            if is_directory {
                                if self.directory_window_start_index
                                    > self.directory_checkpoint_base_index
                                {
                                    self.directory_window_start_index -= 1;
                                }
                                restored_page.has_previous = self.directory_window_start_index
                                    > self.directory_checkpoint_base_index;
                                restored_page.prev_cursor = if restored_page.has_previous {
                                    self.directory_checkpoint(self.directory_window_start_index - 1)
                                        .flatten()
                                } else {
                                    None
                                };
                                restored_page.has_more = true;
                            }
                            self.trim_before_start(&mut restored_page);
                            if !restored_page.rows.is_empty() {
                                self.pages.push_front(restored_page);
                                self.evict_back_if_needed(cx);
                            } else if let Some(first) = self.pages.front_mut() {
                                first.has_previous = false;
                                first.prev_cursor = None;
                            }
                            if let Some(nav) = &mut self.column_navigator {
                                let is_root = nav.columns.len() == 1;
                                if let Some(active) = nav.columns.last_mut()
                                    && (is_root
                                        || active.directory_key == self.active_directory_key)
                                {
                                    active.restore_pages_window(
                                        self.pages.clone(),
                                        self.directory_window_start_index,
                                        self.directory_checkpoints.clone(),
                                        self.directory_checkpoint_base_index,
                                    );
                                }
                            }
                        }
                    }
                    self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                        ViewPhase::Empty
                    } else {
                        ViewPhase::Ready
                    };
                    self.revision = self.revision.saturating_add(1);
                }
                ViewReply::SearchLoaded {
                    generation,
                    direction,
                    readiness,
                    read_version,
                    page,
                    total_rows,
                } => {
                    if self.primary_query_slot == Some(*id) {
                        self.primary_query_slot = None;
                    } else if !self.take_page_slot(*id, direction) {
                        return;
                    }
                    // Strictly drop late replies from older search generations!
                    if *generation != self.generation || !self.search.is_active {
                        return;
                    }
                    self.search.readiness = *readiness;
                    if let Some(rv) = read_version {
                        self.accept_read_version(rv);
                    }
                    self.total_rows = *total_rows;
                    match direction {
                        PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                            self.pages.clear();
                            self.reset_search_checkpoints();
                            self.record_search_checkpoint(0, None);
                            if !page.rows.is_empty() {
                                let mut first = page.clone();
                                first.has_previous = false;
                                self.pages.push_back(first);
                            }
                        }
                        PageRequestDirection::Next => {
                            let new_page_idx = self
                                .search_window_start_index
                                .saturating_add(self.pages.len());
                            let start_cursor = self
                                .pages
                                .back()
                                .and_then(|p| p.next_cursor.clone())
                                .or_else(|| page.prev_cursor.clone());
                            self.record_search_checkpoint(new_page_idx, start_cursor);
                            self.pages.push_back(page.clone());
                            self.evict_front_if_needed(cx);
                            if let Some(front) = self.pages.front_mut() {
                                front.has_previous = self.search_window_start_index
                                    > self.search_checkpoint_base_index;
                            }
                        }
                        PageRequestDirection::Prev => {
                            if self.search_window_start_index > self.search_checkpoint_base_index {
                                self.search_window_start_index -= 1;
                            }
                            let mut restored = page.clone();
                            restored.has_previous =
                                self.search_window_start_index > self.search_checkpoint_base_index;
                            restored.has_more = true;
                            self.pages.push_front(restored);
                            self.evict_back_if_needed(cx);
                        }
                    }
                    let has_rows = self.pages.iter().any(|p| !p.rows.is_empty());
                    // Distinguish IndexPreparing / IndexCatchingUp from genuine zero hits (A04)!
                    self.phase = match (readiness, has_rows) {
                        (SearchReadinessPhase::Preparing, false) => ViewPhase::IndexPreparing,
                        (SearchReadinessPhase::CatchingUp, false) => ViewPhase::IndexCatchingUp,
                        (SearchReadinessPhase::Ready, false) => ViewPhase::Empty,
                        (_, true) => ViewPhase::Ready,
                    };
                    self.revision = self.revision.saturating_add(1);
                }
                ViewReply::ColumnPageLoaded {
                    column_index,
                    column_generation,
                    direction,
                    rows,
                    next_cursor,
                    has_more,
                    ..
                } => {
                    if self.search.is_active {
                        return;
                    }
                    if let Some(nav) = &mut self.column_navigator {
                        let is_active_column = *column_index + 1 == nav.columns.len();
                        let Some(col) = nav.columns.get_mut(*column_index) else {
                            return;
                        };
                        let Some(effective_dir) = col.take_page_task(*id, *column_generation)
                        else {
                            return;
                        };
                        if direction.as_ref().is_some_and(|dir| *dir != effective_dir) {
                            return;
                        }
                        let loaded_page = ResidentPage {
                            sections: Vec::new(),
                            rows: rows.clone(),
                            next_cursor: next_cursor.clone(),
                            prev_cursor: None,
                            has_more: *has_more,
                            has_previous: false,
                            verified_definition_version: None,
                        };
                        let evicted_row_ids = col.apply_loaded_page(effective_dir, loaded_page);
                        if !evicted_row_ids.is_empty() {
                            cx.fact(ViewFact::PagesEvicted {
                                session_id: self.session_id.clone(),
                                evicted_row_ids,
                            });
                        }
                        if is_active_column && !self.search.is_active {
                            self.pages = col.pages.clone();
                            self.directory_window_start_index = col.window_start_index;
                            self.directory_checkpoints = col.page_checkpoints.clone();
                            self.directory_checkpoint_base_index = col.checkpoint_base_index;
                            self.total_rows = col.rows.len() as u64;
                            self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                                ViewPhase::Empty
                            } else {
                                ViewPhase::Ready
                            };
                        }
                        self.revision = self.revision.saturating_add(1);
                    }
                }
                ViewReply::Failed {
                    generation,
                    direction,
                    error,
                } => {
                    let continuation = direction
                        .as_ref()
                        .is_some_and(|dir| self.take_page_slot(*id, dir));
                    if *generation != self.generation {
                        return;
                    }
                    let primary = self.primary_query_slot == Some(*id);
                    let recovery = if primary {
                        self.primary_query_slot = None;
                        self.recovery.take()
                    } else {
                        None
                    };
                    if matches!(
                        error.code,
                        UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                    ) {
                        self.handle_authorization_revoked(cx);
                        return;
                    }
                    if !primary && !continuation && direction.is_some() {
                        return;
                    }
                    if primary
                        && !self.search.is_active
                        && matches!(self.spec.source, ViewSource::Directory { .. })
                    {
                        let recovery = self.column_recovery.take();
                        if error.code == UiErrorCode::VersionChanged
                            && let Some(direction) = direction
                        {
                            let (index, original) = match recovery {
                                Some(r) => (Some(r.requested), r.direction),
                                None => (None, direction.clone()),
                            };
                            if self.reopen_directory(index, original, cx) {
                                return;
                            }
                        }
                        self.directory_retries = 0;
                        self.last_refresh_error = Some(error.clone());
                    }
                    if error.code == UiErrorCode::VersionChanged && self.uses_view_cursor() {
                        let retry = recovery.map(|r| (r.forward, r.attempts + 1)).or_else(|| {
                            continuation.then_some((
                                matches!(direction, Some(PageRequestDirection::Next)),
                                1,
                            ))
                        });
                        if let Some((forward, attempts)) = retry
                            && self.recover_page(forward, attempts, cx)
                        {
                            return;
                        }
                    }
                    self.phase = match error.code {
                        UiErrorCode::Unavailable => ViewPhase::Disconnected,
                        UiErrorCode::VersionChanged | UiErrorCode::Conflict => {
                            self.refresh_notice
                                .get_or_insert(RefreshNotice::CursorInvalidated);
                            ViewPhase::Stale
                        }
                        _ => ViewPhase::Error {
                            error: error.clone(),
                        },
                    };
                    if primary {
                        // ApplyRefresh hid the notice, but the previous page is still loaded.
                        self.reconcile_pending_observation();
                    }
                    self.revision = self.revision.saturating_add(1);
                }
                ViewReply::ColumnFailed {
                    column_index,
                    column_generation,
                    error,
                } => {
                    if self.search.is_active {
                        return;
                    }
                    let Some(col) = self
                        .column_navigator
                        .as_mut()
                        .and_then(|nav| nav.columns.get_mut(*column_index))
                    else {
                        return;
                    };
                    // A live denial still revokes access even if the opposite page moved the boundary.
                    if col.generation == *column_generation
                        && (col.pending_task == Some(*id) || col.pending_prev_task == Some(*id))
                        && matches!(
                            error.code,
                            UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                        )
                    {
                        self.handle_authorization_revoked(cx);
                        return;
                    }
                    let Some(direction) = col.take_page_task(*id, *column_generation) else {
                        return;
                    };
                    if error.code == UiErrorCode::VersionChanged
                        && matches!(self.spec.source, ViewSource::Directory { .. })
                        && self.reopen_directory(Some(*column_index), direction, cx)
                    {
                        return;
                    }
                    self.phase = ViewPhase::Error {
                        error: error.clone(),
                    };
                    self.revision = self.revision.saturating_add(1);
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
                        let _ = self.bump_generation();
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
            },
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
        let initial_view = initial.view();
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
            *e.view = e.state.view();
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
            *e.view = e.state.view();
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
            *e.view = e.state.view();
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
                *e.view = e.state.view();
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
}
