//! Unified `trove:view` data model for both app views and publishable directory mounts.

use super::{
    CompiledQuery, ProviderViewSpec, ViewDefinition, ViewPlan, codec, plan, read::ViewReadState,
    registry,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use weft_core::ConnectError;

/// Canonical Metadata Item type for all persisted Trove views.
pub const VIEW_TYPE: &str = "trove:view";
/// Schema installation ID for `trove:view`.
pub const VIEW_SCHEMA_ID: &str = "trove:view:schema:v1";
/// Atomic object property storing the encoded `ViewSpec`.
pub const VIEW_DEFINITION_PROPERTY: &str = "trove:view:definition";
/// Boolean property indicating whether this view is enabled.
pub const VIEW_ENABLED_PROPERTY: &str = "trove:view:enabled";
/// Temporary reference key returned in `ItemMutationResult::created_items` on create.
pub const CREATED_VIEW: &str = "view";
/// Current `ViewSpec` schema version.
pub const VIEW_SPEC_VERSION: u32 = 1;
/// Versioned domain tag for deterministic persistent random ordering.
pub const RANDOM_ORDER_VERSION: &str = "trove.random.v1";
/// Default bounded result window size for app view pagination.
pub const DEFAULT_PAGE_SIZE: u32 = 64;

const MOUNT_PLAN_DIGEST_CONTEXT: &str = "trove.view.mount-plan-digest.v1";
const APP_QUERY_DIGEST_CONTEXT: &str = "trove.view.app-query-digest.v1";
const APP_SEED_DIGEST_CONTEXT: &str = "trove.view.app-seed-digest.v1";

/// Built-in provider-driven mount preset template kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MountPresetKind {
    Native,
    DateType,
}

/// Sidebar pinning category for built-in app view presets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SidebarPinState {
    IconOnly,
    Normal,
    Unpinned,
}

/// Discriminant of a `ViewSource` used for field and action capability lookup.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewSourceKind {
    Items,
    Works,
    Directory,
    Search,
    Similar,
    Subscriptions,
    Jobs,
    JobTargets,
}

/// Authoritative data source evaluated by a `trove:view`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum ViewSource {
    Items {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        types: Vec<String>,
    },
    Works,
    Directory {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        view_id: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        subroot: Vec<String>,
    },
    Search,
    Similar,
    Subscriptions,
    Jobs,
    JobTargets,
}

impl ViewSource {
    pub const fn kind(&self) -> ViewSourceKind {
        match self {
            Self::Items { .. } => ViewSourceKind::Items,
            Self::Works => ViewSourceKind::Works,
            Self::Directory { .. } => ViewSourceKind::Directory,
            Self::Search => ViewSourceKind::Search,
            Self::Similar => ViewSourceKind::Similar,
            Self::Subscriptions => ViewSourceKind::Subscriptions,
            Self::Jobs => ViewSourceKind::Jobs,
            Self::JobTargets => ViewSourceKind::JobTargets,
        }
    }
}

/// Comparison operator for a typed `FieldPredicate`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    Contains,
    Missing,
    Present,
}

/// Leaf field filter predicate validated against the built-in `FieldRegistry`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldPredicate {
    pub field: String,
    pub op: FieldOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
}

/// Explicit endpoint for a half-open `[start, end)` time range filter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TimeBound {
    /// UTC epoch milliseconds.
    InstantMs { value: i64 },
    /// Local civil day midnight (`00:00:00`) in the enclosing `TimeRangePredicate::timezone`.
    CivilDay { year: i32, month: u8, day: u8 },
}

/// Explicit timezone-aware half-open `[start, end)` time range predicate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeRangePredicate {
    pub field: String,
    /// IANA timezone name resolved via the bundled TZDB (e.g. `"Asia/Shanghai"`, `"UTC"`).
    pub timezone: String,
    /// Inclusive lower bound `[start, ...)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<TimeBound>,
    /// Exclusive upper bound `(..., end)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<TimeBound>,
}

impl TimeRangePredicate {
    /// Resolve the explicit `[start_ms, end_ms)` UTC epoch millisecond bounds using the
    /// bundled IANA timezone database without consulting the host timezone.
    pub fn resolve_bounds(&self) -> Result<(Option<i64>, Option<i64>), ConnectError> {
        if self.timezone.is_empty() || self.timezone.len() > 128 {
            return Err(ConnectError::invalid_argument(
                "time_range.timezone must be a valid IANA timezone name",
            ));
        }
        let tz = jiff::tz::TimeZoneDatabase::bundled()
            .get(&self.timezone)
            .map_err(|_| {
                ConnectError::invalid_argument(format!(
                    "time_range.timezone `{}` is not a valid IANA timezone",
                    self.timezone
                ))
            })?;
        if self.start.is_none() && self.end.is_none() {
            return Err(ConnectError::invalid_argument(
                "time_range must specify at least one of start or end",
            ));
        }
        let resolve_bound = |bound: &TimeBound, label: &str| -> Result<i64, ConnectError> {
            match bound {
                TimeBound::InstantMs { value } => Ok(*value),
                TimeBound::CivilDay { year, month, day } => {
                    let y = i16::try_from(*year).map_err(|_| {
                        ConnectError::invalid_argument(format!(
                            "time_range.{label}: year out of range"
                        ))
                    })?;
                    let m = i8::try_from(*month).map_err(|_| {
                        ConnectError::invalid_argument(format!(
                            "time_range.{label}: month out of range"
                        ))
                    })?;
                    let d = i8::try_from(*day).map_err(|_| {
                        ConnectError::invalid_argument(format!(
                            "time_range.{label}: day out of range"
                        ))
                    })?;
                    let date = jiff::civil::Date::new(y, m, d).map_err(|_| {
                        ConnectError::invalid_argument(format!(
                            "time_range.{label}: invalid civil date {year:04}-{month:02}-{day:02}"
                        ))
                    })?;
                    let zoned = date.at(0, 0, 0, 0).to_zoned(tz.clone()).map_err(|_| {
                        ConnectError::invalid_argument(format!(
                            "time_range.{label}: unable to resolve midnight in timezone `{}`",
                            self.timezone
                        ))
                    })?;
                    Ok(zoned.timestamp().as_millisecond())
                }
            }
        };
        let start_ms = self
            .start
            .as_ref()
            .map(|b| resolve_bound(b, "start"))
            .transpose()?;
        let end_ms = self
            .end
            .as_ref()
            .map(|b| resolve_bound(b, "end"))
            .transpose()?;
        if let (Some(s), Some(e)) = (start_ms, end_ms)
            && s >= e
        {
            return Err(ConnectError::invalid_argument(
                "time_range requires start < end for half-open [start, end) bounds",
            ));
        }
        Ok((start_ms, end_ms))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllPredicate {
    pub all: Vec<AppPredicate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnyPredicate {
    pub any: Vec<AppPredicate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotPredicate {
    pub not: Box<AppPredicate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WrappedTimeRange {
    pub time_range: TimeRangePredicate,
}

/// Composable Boolean filter AST for `AppViewQuery`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AppPredicate {
    All(AllPredicate),
    Any(AnyPredicate),
    Not(NotPredicate),
    TimeRange(WrappedTimeRange),
    Field(FieldPredicate),
}

impl AppPredicate {
    pub fn all(predicates: Vec<Self>) -> Self {
        Self::All(AllPredicate { all: predicates })
    }

    pub fn any(predicates: Vec<Self>) -> Self {
        Self::Any(AnyPredicate { any: predicates })
    }

    pub fn negate(predicate: Self) -> Self {
        Self::Not(NotPredicate {
            not: Box::new(predicate),
        })
    }

    pub fn field(field: impl Into<String>, op: FieldOp, value: serde_json::Value) -> Self {
        Self::Field(FieldPredicate {
            field: field.into(),
            op,
            value: Some(value),
        })
    }

    pub fn present(field: impl Into<String>) -> Self {
        Self::Field(FieldPredicate {
            field: field.into(),
            op: FieldOp::Present,
            value: None,
        })
    }

    pub fn missing(field: impl Into<String>) -> Self {
        Self::Field(FieldPredicate {
            field: field.into(),
            op: FieldOp::Missing,
            value: None,
        })
    }

    pub fn time_range(range: TimeRangePredicate) -> Self {
        Self::TimeRange(WrappedTimeRange { time_range: range })
    }
}

/// Sort direction for a deterministic `OrderKind::Field` rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderDirection {
    Asc,
    Desc,
}

/// Sort rule executed within a specific group prefix scope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OrderKind {
    Field {
        field: String,
        direction: OrderDirection,
    },
    Random {
        seed: String,
    },
}

/// One scoped ordering rule. `scope` MUST be a continuous prefix of `AppViewQuery::groups`
/// (`[]` = root).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopedOrder {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scope: Vec<String>,
    pub kind: OrderKind,
}

impl ScopedOrder {
    pub fn field(
        scope: impl IntoIterator<Item = impl Into<String>>,
        field: impl Into<String>,
        direction: OrderDirection,
    ) -> Self {
        Self {
            scope: scope.into_iter().map(Into::into).collect(),
            kind: OrderKind::Field {
                field: field.into(),
                direction,
            },
        }
    }

    pub fn random(
        scope: impl IntoIterator<Item = impl Into<String>>,
        seed: impl Into<String>,
    ) -> Self {
        Self {
            scope: scope.into_iter().map(Into::into).collect(),
            kind: OrderKind::Random { seed: seed.into() },
        }
    }
}

/// Typed app-level query, grouping chain, and scoped ordering rules.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppViewQuery {
    #[serde(rename = "where", default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<AppPredicate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub orders: Vec<ScopedOrder>,
    /// Explicit IANA timezone for civil-day grouping (defaults to `"Asia/Shanghai"` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_tz: Option<String>,
}

impl AppViewQuery {
    /// Resolve the effective IANA timezone name for calendar grouping.
    pub fn effective_group_tz(&self) -> &str {
        self.group_tz
            .as_deref()
            .unwrap_or(super::date_layout::GROUP_TZ)
    }

    /// Canonical digest of the query structure (source, predicate, groups, order shape,
    /// and group timezone), excluding concrete random seeds (captured separately in
    /// `seed_digest`).
    pub fn query_digest(&self, source: &ViewSource) -> Result<String, ConnectError> {
        #[derive(Serialize)]
        struct StructuralOrder<'a> {
            scope: &'a [String],
            field: Option<(&'a str, OrderDirection)>,
            is_random: bool,
        }
        let structural_orders: Vec<StructuralOrder<'_>> = self
            .orders
            .iter()
            .map(|order| match &order.kind {
                OrderKind::Field { field, direction } => StructuralOrder {
                    scope: order.scope.as_slice(),
                    field: Some((field.as_str(), *direction)),
                    is_random: false,
                },
                OrderKind::Random { .. } => StructuralOrder {
                    scope: order.scope.as_slice(),
                    field: None,
                    is_random: true,
                },
            })
            .collect();
        let bytes = serde_json::to_vec(&(
            source,
            &self.predicate,
            &self.groups,
            &structural_orders,
            self.effective_group_tz(),
        ))
        .map_err(|_| ConnectError::invalid_argument("app view query digest encoding failed"))?;
        let mut hasher = blake3::Hasher::new_derive_key(APP_QUERY_DIGEST_CONTEXT);
        hasher.update(&bytes);
        Ok(hasher.finalize().to_hex().to_string())
    }

    /// Canonical digest of all persisted random seeds in order of declaration.
    pub fn seed_digest(&self) -> Result<String, ConnectError> {
        let seeds: Vec<(&[String], &str)> = self
            .orders
            .iter()
            .filter_map(|order| match &order.kind {
                OrderKind::Random { seed } => Some((order.scope.as_slice(), seed.as_str())),
                OrderKind::Field { .. } => None,
            })
            .collect();
        let bytes = serde_json::to_vec(&(RANDOM_ORDER_VERSION, &seeds))
            .map_err(|_| ConnectError::invalid_argument("random seed digest encoding failed"))?;
        let mut hasher = blake3::Hasher::new_derive_key(APP_SEED_DIGEST_CONTEXT);
        hasher.update(&bytes);
        Ok(hasher.finalize().to_hex().to_string())
    }
}

/// Primary visual layout mode for a view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewLayout {
    List,
    Gallery,
    Column,
}

/// Typed display format hint for a field cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldFormat {
    Text,
    Number,
    Rating,
    Date,
    Duration,
    Toggle,
    Progress,
    Badge,
}

/// One visible field column / card attribute in a `ViewPresentation`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewFieldDisplay {
    pub key: String,
    pub format: FieldFormat,
}

impl ViewFieldDisplay {
    pub fn new(key: impl Into<String>, format: FieldFormat) -> Self {
        Self {
            key: key.into(),
            format,
        }
    }
}

/// App presentation configuration (layout, visible fields, inspector fields).
/// Deliberately excluded from `mount_plan_digest()` so presentation edits never
/// rebuild derived directory mounts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewPresentation {
    pub layout: ViewLayout,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<ViewFieldDisplay>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inspector: Vec<String>,
}

/// Target scope of a configured UI action button.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionScope {
    Row,
    Group,
    View,
}

/// Declarative action binding validated against `ActionRegistry`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewActionSpec {
    pub key: String,
    pub scope: ActionScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, serde_json::Value>,
}

impl ViewActionSpec {
    pub fn new(key: impl Into<String>, scope: ActionScope) -> Self {
        Self {
            key: key.into(),
            scope,
            input: None,
            params: BTreeMap::new(),
        }
    }

    pub fn with_input(mut self, input: impl Into<String>) -> Self {
        self.input = Some(input.into());
        self
    }
}

/// Optional directory-mount specification embedded in a `trove:view`.
/// Only views with `mount: Some(...)` and `publish: true` are publishable as Finder/mount trees.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewMountSpec {
    pub definition: ViewDefinition,
    pub matching: CompiledQuery,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subroot: Vec<String>,
    #[serde(default)]
    pub publish: bool,
}

impl ViewMountSpec {
    /// Identify whether this mount wraps a built-in provider-driven preset
    /// template (`Native` or `DateType`). Inline mounts return `None`.
    pub fn preset_kind(&self) -> Option<MountPresetKind> {
        plan::detect_preset_kind(&self.definition)
    }

    /// Underlying `ViewPlan` compiled hash covering the directory definition,
    /// expanded matching query, renderer version, and provider rules.
    pub fn plan_hash(&self) -> Result<String, ConnectError> {
        ViewPlan::compiled_hash(&self.definition, &self.matching)
    }

    /// Dedicated mount-only digest computed strictly from `definition`, `matching`,
    /// `subroot`, and `publish`. Completely independent of app `name`, `presentation`,
    /// `actions`, or app-level `query` / random seeds.
    pub fn mount_plan_digest(&self) -> Result<String, ConnectError> {
        let plan_hash = self.plan_hash()?;
        let subroot_bytes = serde_json::to_vec(&self.subroot)
            .map_err(|_| ConnectError::invalid_argument("mount subroot encoding failed"))?;
        let mut hasher = blake3::Hasher::new_derive_key(MOUNT_PLAN_DIGEST_CONTEXT);
        hasher.update(&(plan_hash.len() as u64).to_be_bytes());
        hasher.update(plan_hash.as_bytes());
        hasher.update(&(subroot_bytes.len() as u64).to_be_bytes());
        hasher.update(&subroot_bytes);
        hasher.update(&[u8::from(self.publish)]);
        Ok(hasher.finalize().to_hex().to_string())
    }

    /// Re-expand a preset mount against current runtime plugin manifests in canonical
    /// provider-id order while preserving persisted overrides. Performs zero CRDT writes.
    pub fn with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<Self, ConnectError> {
        let definition = codec::apply_runtime_providers(&self.definition, runtime_providers)?;
        ViewPlan::compiled_hash(&definition, &self.matching)?;
        Ok(Self {
            definition,
            matching: self.matching.clone(),
            subroot: self.subroot.clone(),
            publish: self.publish,
        })
    }

    /// Compile this mount against runtime plugin manifests and one local read version
    /// with zero CRDT writes.
    pub fn compile_with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
        state: &ViewReadState,
    ) -> Result<ViewPlan, ConnectError> {
        let resolved = self.with_runtime_providers(runtime_providers)?;
        ViewPlan::from_compiled(resolved.definition, resolved.matching, state)
    }
}

/// Unified `trove:view` specification stored inside `trove:view:definition`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSpec {
    pub version: u32,
    pub name: String,
    pub source: ViewSource,
    #[serde(default)]
    pub query: AppViewQuery,
    pub presentation: ViewPresentation,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<ViewActionSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mount: Option<ViewMountSpec>,
}

impl ViewSpec {
    /// Construct a directory-backed `ViewSpec` wrapping an existing `ViewDefinition` + `CompiledQuery`.
    pub fn for_mount(
        name: impl Into<String>,
        definition: ViewDefinition,
        matching: CompiledQuery,
        subroot: Vec<String>,
        publish: bool,
    ) -> Self {
        Self {
            version: VIEW_SPEC_VERSION,
            name: name.into(),
            source: ViewSource::Directory {
                view_id: None,
                subroot: subroot.clone(),
            },
            query: AppViewQuery::default(),
            presentation: ViewPresentation {
                layout: ViewLayout::Column,
                fields: vec![
                    ViewFieldDisplay::new("dir.name", FieldFormat::Text),
                    ViewFieldDisplay::new("dir.kind", FieldFormat::Badge),
                    ViewFieldDisplay::new("dir.mtime", FieldFormat::Date),
                    ViewFieldDisplay::new("dir.fileSize", FieldFormat::Number),
                ],
                inspector: vec![
                    "dir.path".into(),
                    "dir.mime".into(),
                    "dir.workTitle".into(),
                    "dir.rating100".into(),
                ],
            },
            actions: vec![
                ViewActionSpec::new("item.open", ActionScope::Row),
                ViewActionSpec::new("item.preview", ActionScope::Row),
            ],
            mount: Some(ViewMountSpec {
                definition,
                matching,
                subroot,
                publish,
            }),
        }
    }

    /// Validate this `ViewSpec` against the built-in `FieldRegistry`, `ActionRegistry`,
    /// scoped-order rules, timezone validity, and optional mount plan rules.
    pub fn validate(&self) -> Result<(), ConnectError> {
        registry::validate_view_spec(self)
    }

    /// Compute the mount-only digest (`None` when this view has no `mount` config).
    ///
    /// Editing `name`, `presentation`, `actions`, or app-level `query` / random seeds
    /// NEVER changes this digest.
    pub fn mount_plan_digest(&self) -> Result<Option<String>, ConnectError> {
        self.mount
            .as_ref()
            .map(ViewMountSpec::mount_plan_digest)
            .transpose()
    }

    /// Apply live runtime provider manifest specs to any embedded preset mount without
    /// mutating app-level fields or performing CRDT writes.
    pub fn with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<Self, ConnectError> {
        let mount = self
            .mount
            .as_ref()
            .map(|m| m.with_runtime_providers(runtime_providers))
            .transpose()?;
        Ok(Self {
            mount,
            ..self.clone()
        })
    }
}

/// Persisted `trove:view` Item decoded from the shared Metadata Item graph.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewRecord {
    pub item_id: String,
    pub spec: ViewSpec,
    pub enabled: bool,
}

impl ViewRecord {
    pub fn preset_kind(&self) -> Option<MountPresetKind> {
        self.spec
            .mount
            .as_ref()
            .and_then(ViewMountSpec::preset_kind)
    }

    pub fn mount_plan_digest(&self) -> Result<Option<String>, ConnectError> {
        self.spec.mount_plan_digest()
    }

    pub fn with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<Self, ConnectError> {
        Ok(Self {
            item_id: self.item_id.clone(),
            spec: self.spec.with_runtime_providers(runtime_providers)?,
            enabled: self.enabled,
        })
    }

    pub fn compile_mount_with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
        state: &ViewReadState,
    ) -> Result<ViewPlan, ConnectError> {
        let mount = self.spec.mount.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition(
                "view does not contain a directory mount specification",
            )
        })?;
        mount.compile_with_runtime_providers(runtime_providers, state)
    }
}

/// Paginated list of validated `trove:view` records.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewRecordList {
    pub entries: Vec<ViewRecord>,
    pub through: String,
    pub has_more: bool,
}
