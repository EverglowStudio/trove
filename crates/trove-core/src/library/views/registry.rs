//! Built-in Field & Action registries and strict validation for `trove:view`.

use super::{
    ActionScope, AppPredicate, AppViewQuery, FieldFormat, FieldOp, FieldPredicate, OrderKind,
    ScopedOrder, TimeRangePredicate, VIEW_SPEC_VERSION, ViewActionSpec, ViewMountSpec, ViewSource,
    ViewSourceKind, ViewSpec, executor::validate_components,
};
use crate::library::catalog::facts;
use serde_json::Value;
use std::collections::BTreeSet;
use weft_core::ConnectError;

const MAX_PREDICATE_DEPTH: usize = 8;
const MAX_PREDICATE_NODES: usize = 256;
const MAX_GROUP_LEVELS: usize = 8;
const MAX_TOTAL_ORDERS: usize = 16;
const MAX_FIELD_ORDERS_PER_SCOPE: usize = 4;
const MAX_PRESENTATION_FIELDS: usize = 64;
const MAX_INSPECTOR_FIELDS: usize = 64;
const MAX_ACTIONS: usize = 32;
const MAX_SEED_BYTES: usize = 64;
const MAX_SUBROOT_COMPONENTS: usize = 64;

/// Static scalar/value type of a registered view field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldValueType {
    Text,
    Integer,
    Boolean,
    Timestamp,
    Duration,
    StringList,
    Object,
    Progress,
}

/// Provenance category of a field value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldOrigin {
    Eav,
    Derived,
    Live,
    History,
}

/// Independent capability flags for a registered view field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldCapabilities {
    pub read: bool,
    pub write: bool,
    pub filter: bool,
    pub group: bool,
    pub sort: bool,
    pub observe: bool,
}

impl FieldCapabilities {
    const fn new(
        read: bool,
        write: bool,
        filter: bool,
        group: bool,
        sort: bool,
        observe: bool,
    ) -> Self {
        Self {
            read,
            write,
            filter,
            group,
            sort,
            observe,
        }
    }
}

/// Descriptor for one registered field in `FieldRegistry`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldDescriptor {
    pub key: &'static str,
    pub sources: &'static [ViewSourceKind],
    pub value_type: FieldValueType,
    pub default_format: FieldFormat,
    pub allowed_formats: &'static [FieldFormat],
    pub origin: FieldOrigin,
    pub capabilities: FieldCapabilities,
}

/// Execution category of a registered UI action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionCategory {
    ReadNavigation,
    WorkWrite,
    ManagementConfig,
    JobControl,
}

/// Descriptor for one registered action in `ActionRegistry`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActionDescriptor {
    pub key: &'static str,
    pub category: ActionCategory,
    pub allowed_sources: &'static [ViewSourceKind],
    pub allowed_scopes: &'static [ActionScope],
    pub allowed_inputs: &'static [&'static str],
    pub requires_confirmation: bool,
    pub required_permission: &'static str,
}

const ALL_SOURCES: &[ViewSourceKind] = &[
    ViewSourceKind::Items,
    ViewSourceKind::Works,
    ViewSourceKind::Directory,
    ViewSourceKind::Search,
    ViewSourceKind::Similar,
    ViewSourceKind::Subscriptions,
    ViewSourceKind::Jobs,
    ViewSourceKind::JobTargets,
];
const MEDIA_SOURCES: &[ViewSourceKind] = &[
    ViewSourceKind::Items,
    ViewSourceKind::Works,
    ViewSourceKind::Directory,
    ViewSourceKind::Search,
    ViewSourceKind::Similar,
    ViewSourceKind::JobTargets,
];
const RATEABLE_SOURCES: &[ViewSourceKind] = &[
    ViewSourceKind::Works,
    ViewSourceKind::Directory,
    ViewSourceKind::Search,
    ViewSourceKind::Similar,
];
const RANDOMIZABLE_SOURCES: &[ViewSourceKind] = &[
    ViewSourceKind::Items,
    ViewSourceKind::Works,
    ViewSourceKind::Similar,
];
const LIVE_RUN_SOURCES: &[ViewSourceKind] = &[
    ViewSourceKind::Subscriptions,
    ViewSourceKind::Jobs,
    ViewSourceKind::JobTargets,
];

const FMT_TEXT: &[FieldFormat] = &[FieldFormat::Text];
const FMT_TEXT_BADGE: &[FieldFormat] = &[FieldFormat::Text, FieldFormat::Badge];
const FMT_BADGE_TEXT: &[FieldFormat] = &[FieldFormat::Badge, FieldFormat::Text];
const FMT_NUMBER: &[FieldFormat] = &[FieldFormat::Number];
const FMT_RATING: &[FieldFormat] = &[FieldFormat::Rating, FieldFormat::Number];
const FMT_DATE: &[FieldFormat] = &[FieldFormat::Date, FieldFormat::Text];
const FMT_DURATION: &[FieldFormat] = &[FieldFormat::Duration, FieldFormat::Number];
const FMT_TOGGLE_BADGE: &[FieldFormat] = &[FieldFormat::Toggle, FieldFormat::Badge];
const FMT_PROGRESS: &[FieldFormat] = &[FieldFormat::Progress];

macro_rules! field_desc {
    ($key:expr, $sources:expr, $vt:ident, $dfmt:ident, $afmt:expr, $origin:ident, ($r:expr, $w:expr, $f:expr, $g:expr, $s:expr, $o:expr)) => {
        FieldDescriptor {
            key: $key,
            sources: $sources,
            value_type: FieldValueType::$vt,
            default_format: FieldFormat::$dfmt,
            allowed_formats: $afmt,
            origin: FieldOrigin::$origin,
            capabilities: FieldCapabilities::new($r, $w, $f, $g, $s, $o),
        }
    };
}

const FIELDS: &[FieldDescriptor] = &[
    // --- Items ---
    field_desc!(
        "item.id",
        &[ViewSourceKind::Items],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "item.title",
        &[ViewSourceKind::Items],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, true, true, false, true, false)
    ),
    field_desc!(
        "item.kind",
        &[ViewSourceKind::Items],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "item.types",
        &[ViewSourceKind::Items],
        StringList,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "item.fileSize",
        &[ViewSourceKind::Items],
        Integer,
        Number,
        FMT_NUMBER,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "item.fileHash",
        &[ViewSourceKind::Items],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "item.mime",
        &[ViewSourceKind::Items],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "item.sourceProvider",
        &[ViewSourceKind::Items],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "item.recordModified",
        &[ViewSourceKind::Items],
        Timestamp,
        Date,
        FMT_DATE,
        Eav,
        (true, false, true, false, true, false)
    ),
    // --- Works (and shared work fields in Similar) ---
    field_desc!(
        "work.id",
        &[ViewSourceKind::Works],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.title",
        &[ViewSourceKind::Works, ViewSourceKind::Similar],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, true, true, true, true, false)
    ),
    field_desc!(
        "work.source",
        &[ViewSourceKind::Works],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.sourceProvider",
        &[ViewSourceKind::Works],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.rating100",
        &[ViewSourceKind::Works, ViewSourceKind::Similar],
        Integer,
        Rating,
        FMT_RATING,
        Eav,
        (true, true, true, true, true, false)
    ),
    field_desc!(
        "work.latestImport",
        &[ViewSourceKind::Works],
        Timestamp,
        Date,
        FMT_DATE,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.importDay",
        &[ViewSourceKind::Works],
        Text,
        Date,
        FMT_DATE,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.publishedAt",
        &[ViewSourceKind::Works],
        Timestamp,
        Date,
        FMT_DATE,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.contentCreated",
        &[ViewSourceKind::Works],
        Timestamp,
        Date,
        FMT_DATE,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.hasVideo",
        &[ViewSourceKind::Works],
        Boolean,
        Toggle,
        FMT_TOGGLE_BADGE,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.hasImage",
        &[ViewSourceKind::Works],
        Boolean,
        Toggle,
        FMT_TOGGLE_BADGE,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.mediaCount",
        &[ViewSourceKind::Works],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.durationMs",
        &[ViewSourceKind::Works],
        Duration,
        Duration,
        FMT_DURATION,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "work.authors",
        &[ViewSourceKind::Works],
        StringList,
        Text,
        FMT_TEXT_BADGE,
        Derived,
        (true, false, true, true, false, false)
    ),
    field_desc!(
        "work.tags",
        &[ViewSourceKind::Works],
        StringList,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, false, false)
    ),
    field_desc!(
        "work.collection",
        &[ViewSourceKind::Works],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.isPaid",
        &[ViewSourceKind::Works],
        Boolean,
        Toggle,
        FMT_TOGGLE_BADGE,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.visibility",
        &[ViewSourceKind::Works],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "work.summary",
        &[ViewSourceKind::Works],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "work.userNote",
        &[ViewSourceKind::Works],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, true, true, false, false, false)
    ),
    field_desc!(
        "work.members",
        &[ViewSourceKind::Works],
        Object,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, false, false, false, false)
    ),
    field_desc!(
        "work.cover",
        &[ViewSourceKind::Works],
        Object,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, false, false, false, false)
    ),
    // --- Directory ---
    field_desc!(
        "dir.name",
        &[ViewSourceKind::Directory],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "dir.kind",
        &[ViewSourceKind::Directory],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "dir.path",
        &[ViewSourceKind::Directory],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "dir.mtime",
        &[ViewSourceKind::Directory],
        Timestamp,
        Date,
        FMT_DATE,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "dir.fileSize",
        &[ViewSourceKind::Directory],
        Integer,
        Number,
        FMT_NUMBER,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "dir.mime",
        &[ViewSourceKind::Directory],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "dir.mediaKind",
        &[ViewSourceKind::Directory],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "dir.workTitle",
        &[ViewSourceKind::Directory],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "dir.rating100",
        &[ViewSourceKind::Directory],
        Integer,
        Rating,
        FMT_RATING,
        Eav,
        (true, true, true, false, true, false)
    ),
    // --- Search ---
    field_desc!(
        "search.title",
        &[ViewSourceKind::Search],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, false, false, false, false)
    ),
    field_desc!(
        "search.kind",
        &[ViewSourceKind::Search],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, false, false)
    ),
    field_desc!(
        "search.field",
        &[ViewSourceKind::Search],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "search.match",
        &[ViewSourceKind::Search],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "search.snippet",
        &[ViewSourceKind::Search],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, false, false, false, false)
    ),
    field_desc!(
        "search.relevance",
        &[ViewSourceKind::Search],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, false, false, true, false)
    ),
    field_desc!(
        "search.workTitle",
        &[ViewSourceKind::Search],
        Text,
        Text,
        FMT_TEXT,
        Derived,
        (true, false, false, false, false, false)
    ),
    field_desc!(
        "search.rating100",
        &[ViewSourceKind::Search],
        Integer,
        Rating,
        FMT_RATING,
        Eav,
        (true, true, true, false, false, false)
    ),
    field_desc!(
        "search.mediaKind",
        &[ViewSourceKind::Search],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "search.sourceProvider",
        &[ViewSourceKind::Search],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, false, false, false)
    ),
    // --- Similar ---
    field_desc!(
        "similarity",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "tierOrder",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, false, false, true, false)
    ),
    field_desc!(
        "savingsBand",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "savingsBandOrder",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, false, false, true, false)
    ),
    field_desc!(
        "cluster",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "clusterKey",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "clusterNum",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "reclaimableBytes",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "memberCount",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "clarityRank",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, false, false, true, false)
    ),
    field_desc!(
        "clarityScore",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "clarityGrade",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "effectiveResolution",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "bitrateBps",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "fileSize",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "similarityBps",
        &[ViewSourceKind::Similar],
        Integer,
        Number,
        FMT_NUMBER,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "overlapMs",
        &[ViewSourceKind::Similar],
        Duration,
        Duration,
        FMT_DURATION,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "algoVersion",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "mediaKind",
        &[ViewSourceKind::Similar],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "file.latestImport",
        &[ViewSourceKind::Similar],
        Timestamp,
        Date,
        FMT_DATE,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "file.title",
        &[ViewSourceKind::Similar],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, true, false)
    ),
    // --- Subscriptions ---
    field_desc!(
        "subscription.id",
        &[ViewSourceKind::Subscriptions],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "subscription.provider",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "subscription.name",
        &[ViewSourceKind::Subscriptions],
        Text,
        Text,
        FMT_TEXT,
        Eav,
        (true, true, true, false, true, false)
    ),
    field_desc!(
        "subscription.enabled",
        &[ViewSourceKind::Subscriptions],
        Boolean,
        Toggle,
        FMT_TOGGLE_BADGE,
        Eav,
        (true, true, true, true, true, false)
    ),
    field_desc!(
        "subscription.interval",
        &[ViewSourceKind::Subscriptions],
        Duration,
        Duration,
        FMT_DURATION,
        Eav,
        (true, true, true, false, true, false)
    ),
    field_desc!(
        "subscription.kind",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "schedule.nextRun",
        &[ViewSourceKind::Subscriptions],
        Timestamp,
        Date,
        FMT_DATE,
        Derived,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "schedule.blockedReason",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "route.configured",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Eav,
        (true, true, false, false, false, false)
    ),
    field_desc!(
        "route.effective",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Derived,
        (true, false, true, false, false, false)
    ),
    field_desc!(
        "history.lastRunAt",
        &[ViewSourceKind::Subscriptions],
        Timestamp,
        Date,
        FMT_DATE,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "history.lastImported",
        &[ViewSourceKind::Subscriptions],
        Integer,
        Number,
        FMT_NUMBER,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "history.lastStatus",
        &[ViewSourceKind::Subscriptions],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    // --- Jobs ---
    field_desc!(
        "job.id",
        &[ViewSourceKind::Jobs],
        Text,
        Text,
        FMT_TEXT,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "job.name",
        &[ViewSourceKind::Jobs],
        Text,
        Text,
        FMT_TEXT,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "job.workspace",
        &[ViewSourceKind::Jobs],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "job.node",
        &[ViewSourceKind::Jobs],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "job.status",
        &[ViewSourceKind::Jobs],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "job.stage",
        &[ViewSourceKind::Jobs],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Live,
        (true, false, true, false, false, true)
    ),
    field_desc!(
        "job.createdAt",
        &[ViewSourceKind::Jobs],
        Timestamp,
        Date,
        FMT_DATE,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "job.finishedAt",
        &[ViewSourceKind::Jobs],
        Timestamp,
        Date,
        FMT_DATE,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "job.processedCount",
        &[ViewSourceKind::Jobs],
        Integer,
        Number,
        FMT_NUMBER,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "job.importedCount",
        &[ViewSourceKind::Jobs],
        Integer,
        Number,
        FMT_NUMBER,
        History,
        (true, false, true, false, true, false)
    ),
    // --- JobTargets ---
    field_desc!(
        "target.key",
        &[ViewSourceKind::JobTargets],
        Text,
        Text,
        FMT_TEXT,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "target.name",
        &[ViewSourceKind::JobTargets],
        Text,
        Text,
        FMT_TEXT,
        History,
        (true, false, true, false, true, false)
    ),
    field_desc!(
        "target.mediaKind",
        &[ViewSourceKind::JobTargets],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "target.status",
        &[ViewSourceKind::JobTargets],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    field_desc!(
        "target.stage",
        &[ViewSourceKind::JobTargets],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "target.attempt",
        &[ViewSourceKind::JobTargets],
        Integer,
        Number,
        FMT_NUMBER,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "target.outcome",
        &[ViewSourceKind::JobTargets],
        Text,
        Badge,
        FMT_BADGE_TEXT,
        History,
        (true, false, true, true, true, false)
    ),
    // --- Live observation fields (NEVER sortable or groupable in v1!) ---
    field_desc!(
        "run.stage",
        LIVE_RUN_SOURCES,
        Text,
        Badge,
        FMT_BADGE_TEXT,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "run.progress",
        LIVE_RUN_SOURCES,
        Progress,
        Progress,
        FMT_PROGRESS,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "run.rate",
        LIVE_RUN_SOURCES,
        Integer,
        Number,
        FMT_NUMBER,
        Live,
        (true, false, false, false, false, true)
    ),
    field_desc!(
        "run.eta",
        LIVE_RUN_SOURCES,
        Duration,
        Duration,
        FMT_DURATION,
        Live,
        (true, false, false, false, false, true)
    ),
];

const ACTIONS: &[ActionDescriptor] = &[
    ActionDescriptor {
        key: "item.open",
        category: ActionCategory::ReadNavigation,
        allowed_sources: MEDIA_SOURCES,
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "library.read",
    },
    ActionDescriptor {
        key: "item.preview",
        category: ActionCategory::ReadNavigation,
        allowed_sources: MEDIA_SOURCES,
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "library.read",
    },
    ActionDescriptor {
        key: "item.inspect",
        category: ActionCategory::ReadNavigation,
        allowed_sources: ALL_SOURCES,
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "library.read",
    },
    ActionDescriptor {
        key: "view.rerandomize",
        category: ActionCategory::ReadNavigation,
        allowed_sources: RANDOMIZABLE_SOURCES,
        allowed_scopes: &[ActionScope::Group, ActionScope::View],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "view.write",
    },
    ActionDescriptor {
        key: "job.viewResults",
        category: ActionCategory::ReadNavigation,
        allowed_sources: &[ViewSourceKind::Jobs, ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.read",
    },
    ActionDescriptor {
        key: "subscription.viewRuns",
        category: ActionCategory::ReadNavigation,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.read",
    },
    ActionDescriptor {
        key: "work.rate",
        category: ActionCategory::WorkWrite,
        allowed_sources: RATEABLE_SOURCES,
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &["stars", "preset"],
        requires_confirmation: false,
        required_permission: "library.write",
    },
    ActionDescriptor {
        key: "work.clearRating",
        category: ActionCategory::WorkWrite,
        allowed_sources: RATEABLE_SOURCES,
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "library.write",
    },
    ActionDescriptor {
        key: "subscription.add",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Group, ActionScope::View],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "subscription.edit",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "subscription.toggleEnabled",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "subscription.syncPaid",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Group],
        allowed_inputs: &[],
        requires_confirmation: true,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "subscription.runNow",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "route.refresh",
        category: ActionCategory::ManagementConfig,
        allowed_sources: &[ViewSourceKind::Subscriptions, ViewSourceKind::Jobs],
        allowed_scopes: &[ActionScope::View, ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "job.pause",
        category: ActionCategory::JobControl,
        allowed_sources: &[ViewSourceKind::Jobs, ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "job.resume",
        category: ActionCategory::JobControl,
        allowed_sources: &[ViewSourceKind::Jobs, ViewSourceKind::Subscriptions],
        allowed_inputs: &[],
        allowed_scopes: &[ActionScope::Row],
        requires_confirmation: false,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "job.cancel",
        category: ActionCategory::JobControl,
        allowed_sources: &[ViewSourceKind::Jobs, ViewSourceKind::Subscriptions],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: true,
        required_permission: "management.write",
    },
    ActionDescriptor {
        key: "job.retry",
        category: ActionCategory::JobControl,
        allowed_sources: &[ViewSourceKind::Jobs, ViewSourceKind::JobTargets],
        allowed_scopes: &[ActionScope::Row],
        allowed_inputs: &[],
        requires_confirmation: false,
        required_permission: "management.write",
    },
];

/// Immutable registry of all first-version Trove view fields and their capability flags.
#[derive(Clone, Copy, Debug, Default)]
pub struct FieldRegistry;

impl FieldRegistry {
    pub const fn builtin() -> Self {
        Self
    }

    pub fn all(&self) -> &'static [FieldDescriptor] {
        FIELDS
    }

    pub fn get(&self, source: ViewSourceKind, key: &str) -> Option<&'static FieldDescriptor> {
        FIELDS
            .iter()
            .find(|desc| desc.key == key && desc.sources.contains(&source))
    }

    pub fn for_source(
        &self,
        source: ViewSourceKind,
    ) -> impl Iterator<Item = &'static FieldDescriptor> {
        FIELDS
            .iter()
            .filter(move |desc| desc.sources.contains(&source))
    }
}

/// Immutable registry of all first-version Trove view actions.
#[derive(Clone, Copy, Debug, Default)]
pub struct ActionRegistry;

impl ActionRegistry {
    pub const fn builtin() -> Self {
        Self
    }

    pub fn all(&self) -> &'static [ActionDescriptor] {
        ACTIONS
    }

    pub fn get(&self, key: &str) -> Option<&'static ActionDescriptor> {
        ACTIONS.iter().find(|desc| desc.key == key)
    }

    pub fn for_source(
        &self,
        source: ViewSourceKind,
    ) -> impl Iterator<Item = &'static ActionDescriptor> {
        ACTIONS
            .iter()
            .filter(move |desc| desc.allowed_sources.contains(&source))
    }
}

/// Validate a complete `ViewSpec` against the built-in registries, scoped-order
/// invariants, timezone rules, and optional mount rules.
pub fn validate_view_spec(spec: &ViewSpec) -> Result<(), ConnectError> {
    if spec.version != VIEW_SPEC_VERSION {
        return Err(ConnectError::invalid_argument(format!(
            "version: unsupported view spec version {} (expected {VIEW_SPEC_VERSION})",
            spec.version
        )));
    }
    validate_name(&spec.name)?;
    validate_source(&spec.source)?;

    let source_kind = spec.source.kind();
    let fields = FieldRegistry::builtin();
    let actions = ActionRegistry::builtin();

    validate_query(source_kind, &spec.query, &fields)?;
    validate_presentation(source_kind, &spec.presentation, &fields)?;
    validate_actions(source_kind, &spec.actions, &actions)?;
    if let Some(mount) = &spec.mount {
        validate_mount(mount)?;
    }
    Ok(())
}

fn validate_name(name: &str) -> Result<(), ConnectError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || name.len() > 256
        || name.contains('\0')
        || name.chars().any(char::is_control)
    {
        return Err(ConnectError::invalid_argument(
            "name: view name must be a non-empty string up to 256 bytes without control characters",
        ));
    }
    Ok(())
}

fn validate_source(source: &ViewSource) -> Result<(), ConnectError> {
    match source {
        ViewSource::Items { types } => {
            if types.len() > 32 {
                return Err(ConnectError::invalid_argument(
                    "source.types: at most 32 item types are allowed",
                ));
            }
            for (idx, ty) in types.iter().enumerate() {
                if ty.is_empty()
                    || ty.len() > 128
                    || ty.contains('\0')
                    || ty.chars().any(char::is_control)
                {
                    return Err(ConnectError::invalid_argument(format!(
                        "source.types[{idx}]: invalid item type identifier"
                    )));
                }
            }
        }
        ViewSource::Directory { view_id, subroot } => {
            if let Some(id) = view_id {
                super::names::canonical_uuid(id).map_err(|_| {
                    ConnectError::invalid_argument(
                        "source.view_id: directory reference must be a canonical UUID",
                    )
                })?;
            }
            if !subroot.is_empty() {
                validate_components(subroot, MAX_SUBROOT_COMPONENTS).map_err(|_| {
                    ConnectError::invalid_argument(
                        "source.subroot: invalid directory path component",
                    )
                })?;
            }
        }
        ViewSource::Works
        | ViewSource::Search
        | ViewSource::Similar
        | ViewSource::Subscriptions
        | ViewSource::Jobs
        | ViewSource::JobTargets => {}
    }
    Ok(())
}

fn validate_query(
    source: ViewSourceKind,
    query: &AppViewQuery,
    fields: &FieldRegistry,
) -> Result<(), ConnectError> {
    if let Some(tz) = &query.group_tz
        && (tz.is_empty()
            || tz.len() > 128
            || jiff::tz::TimeZoneDatabase::bundled().get(tz).is_err())
    {
        return Err(ConnectError::invalid_argument(format!(
            "query.group_tz: `{tz}` is not a valid IANA timezone"
        )));
    }
    if query.groups.len() > MAX_GROUP_LEVELS {
        return Err(ConnectError::invalid_argument(format!(
            "query.groups: exceeds maximum {MAX_GROUP_LEVELS} group levels"
        )));
    }
    let mut seen_groups = BTreeSet::new();
    for (idx, group_key) in query.groups.iter().enumerate() {
        let Some(desc) = fields.get(source, group_key) else {
            return Err(ConnectError::invalid_argument(format!(
                "query.groups[{idx}]: field `{group_key}` is not registered for source `{source:?}`"
            )));
        };
        if !desc.capabilities.group {
            return Err(ConnectError::invalid_argument(format!(
                "query.groups[{idx}]: field `{group_key}` does not support grouping"
            )));
        }
        if !seen_groups.insert(group_key.as_str()) {
            return Err(ConnectError::invalid_argument(format!(
                "query.groups[{idx}]: duplicate group field `{group_key}`"
            )));
        }
    }

    if let Some(pred) = &query.predicate {
        let mut nodes = 0usize;
        validate_predicate(source, pred, fields, "query.where", 1, &mut nodes)?;
    }

    if query.orders.len() > MAX_TOTAL_ORDERS {
        return Err(ConnectError::invalid_argument(format!(
            "query.orders: exceeds maximum {MAX_TOTAL_ORDERS} scoped order rules"
        )));
    }
    let mut field_counts_per_scope: std::collections::BTreeMap<&[String], usize> =
        std::collections::BTreeMap::new();
    let mut seen_fields_per_scope: BTreeSet<(&[String], &str)> = BTreeSet::new();
    let mut seen_random_scopes: BTreeSet<&[String]> = BTreeSet::new();

    for (idx, order) in query.orders.iter().enumerate() {
        if !query.groups.starts_with(&order.scope) {
            return Err(ConnectError::invalid_argument(format!(
                "query.orders[{idx}].scope: {:?} is not a continuous prefix of query.groups {:?}",
                order.scope, query.groups
            )));
        }
        match &order.kind {
            OrderKind::Field { field, .. } => {
                let Some(desc) = fields.get(source, field) else {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}].kind.field: field `{field}` is not registered for source `{source:?}`"
                    )));
                };
                if !desc.capabilities.sort {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}].kind.field: field `{field}` does not support sorting"
                    )));
                }
                validate_order_scope_compatibility(source, &query.groups, order, idx)?;
                let count = field_counts_per_scope
                    .entry(order.scope.as_slice())
                    .or_insert(0);
                *count += 1;
                if *count > MAX_FIELD_ORDERS_PER_SCOPE {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}]: scope {:?} exceeds maximum {MAX_FIELD_ORDERS_PER_SCOPE} deterministic sort keys",
                        order.scope
                    )));
                }
                if !seen_fields_per_scope.insert((order.scope.as_slice(), field.as_str())) {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}]: duplicate sort field `{field}` in scope {:?}",
                        order.scope
                    )));
                }
            }
            OrderKind::Random { seed } => {
                if !validate_seed(seed) {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}].kind.seed: random seed must be 1..={MAX_SEED_BYTES} printable ASCII non-whitespace characters"
                    )));
                }
                if !seen_random_scopes.insert(order.scope.as_slice()) {
                    return Err(ConnectError::invalid_argument(format!(
                        "query.orders[{idx}]: duplicate random rule in scope {:?}",
                        order.scope
                    )));
                }
            }
        }
    }
    Ok(())
}

fn validate_order_scope_compatibility(
    source: ViewSourceKind,
    groups: &[String],
    order: &ScopedOrder,
    idx: usize,
) -> Result<(), ConnectError> {
    let OrderKind::Field { field, .. } = &order.kind else {
        return Ok(());
    };
    let next_group = groups.get(order.scope.len()).map(String::as_str);
    match (source, next_group) {
        // Non-leaf scope orders direct child groups, not arbitrary leaf fields.
        (ViewSourceKind::Similar, Some("similarity")) => {
            if !matches!(field.as_str(), "similarity" | "tierOrder") {
                return Err(ConnectError::invalid_argument(format!(
                    "query.orders[{idx}]: scope {:?} orders `similarity` groups; field `{field}` is not valid for this group level",
                    order.scope
                )));
            }
        }
        (ViewSourceKind::Similar, Some("savingsBand")) => {
            if !matches!(field.as_str(), "savingsBand" | "savingsBandOrder") {
                return Err(ConnectError::invalid_argument(format!(
                    "query.orders[{idx}]: scope {:?} orders `savingsBand` groups; field `{field}` is not valid for this group level",
                    order.scope
                )));
            }
        }
        (ViewSourceKind::Similar, Some("cluster")) => {
            if !matches!(
                field.as_str(),
                "cluster" | "clusterKey" | "clusterNum" | "reclaimableBytes" | "memberCount"
            ) {
                return Err(ConnectError::invalid_argument(format!(
                    "query.orders[{idx}]: scope {:?} orders `cluster` groups; field `{field}` is not valid for this group level",
                    order.scope
                )));
            }
        }
        (ViewSourceKind::Similar, Some(child_group)) => {
            if field != child_group {
                return Err(ConnectError::invalid_argument(format!(
                    "query.orders[{idx}]: scope {:?} orders `{child_group}` groups; cannot sort groups by member field `{field}`",
                    order.scope
                )));
            }
        }
        (ViewSourceKind::Works, Some(child_group)) => {
            if field != child_group
                && !(child_group == "work.importDay" && field == "work.latestImport")
            {
                return Err(ConnectError::invalid_argument(format!(
                    "query.orders[{idx}]: scope {:?} orders `{child_group}` groups; cannot sort groups by member field `{field}`",
                    order.scope
                )));
            }
        }
        (ViewSourceKind::Subscriptions, Some(child_group)) if field != child_group => {
            return Err(ConnectError::invalid_argument(format!(
                "query.orders[{idx}]: scope {:?} orders `{child_group}` groups; cannot sort groups by member field `{field}`",
                order.scope
            )));
        }
        _ => {}
    }
    Ok(())
}

fn validate_seed(seed: &str) -> bool {
    !seed.is_empty()
        && seed.len() <= MAX_SEED_BYTES
        && seed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn validate_predicate(
    source: ViewSourceKind,
    predicate: &AppPredicate,
    fields: &FieldRegistry,
    path: &str,
    depth: usize,
    nodes: &mut usize,
) -> Result<(), ConnectError> {
    *nodes += 1;
    if depth > MAX_PREDICATE_DEPTH || *nodes > MAX_PREDICATE_NODES {
        return Err(ConnectError::invalid_argument(format!(
            "{path}: predicate exceeds depth ({MAX_PREDICATE_DEPTH}) or node ({MAX_PREDICATE_NODES}) budget"
        )));
    }
    match predicate {
        AppPredicate::All(all) => {
            for (idx, child) in all.all.iter().enumerate() {
                validate_predicate(
                    source,
                    child,
                    fields,
                    &format!("{path}.all[{idx}]"),
                    depth + 1,
                    nodes,
                )?;
            }
        }
        AppPredicate::Any(any) => {
            for (idx, child) in any.any.iter().enumerate() {
                validate_predicate(
                    source,
                    child,
                    fields,
                    &format!("{path}.any[{idx}]"),
                    depth + 1,
                    nodes,
                )?;
            }
        }
        AppPredicate::Not(not) => {
            validate_predicate(
                source,
                &not.not,
                fields,
                &format!("{path}.not"),
                depth + 1,
                nodes,
            )?;
        }
        AppPredicate::TimeRange(wrapped) => {
            validate_time_range(
                source,
                &wrapped.time_range,
                fields,
                &format!("{path}.time_range"),
            )?;
        }
        AppPredicate::Field(fp) => {
            validate_field_predicate(source, fp, fields, path)?;
        }
    }
    Ok(())
}

fn validate_time_range(
    source: ViewSourceKind,
    range: &TimeRangePredicate,
    fields: &FieldRegistry,
    path: &str,
) -> Result<(), ConnectError> {
    let Some(desc) = fields.get(source, &range.field) else {
        return Err(ConnectError::invalid_argument(format!(
            "{path}.field: field `{}` is not registered for source `{source:?}`",
            range.field
        )));
    };
    if !desc.capabilities.filter || desc.value_type != FieldValueType::Timestamp {
        return Err(ConnectError::invalid_argument(format!(
            "{path}.field: field `{}` is not a filterable timestamp field",
            range.field
        )));
    }
    range.resolve_bounds()?;
    Ok(())
}

fn validate_field_predicate(
    source: ViewSourceKind,
    fp: &FieldPredicate,
    fields: &FieldRegistry,
    path: &str,
) -> Result<(), ConnectError> {
    let Some(desc) = fields.get(source, &fp.field) else {
        return Err(ConnectError::invalid_argument(format!(
            "{path}.field: field `{}` is not registered for source `{source:?}`",
            fp.field
        )));
    };
    if !desc.capabilities.filter {
        return Err(ConnectError::invalid_argument(format!(
            "{path}.field: field `{}` does not support filtering",
            fp.field
        )));
    }
    match fp.op {
        FieldOp::Missing | FieldOp::Present => {
            if fp.value.is_some() {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `{:?}` must not specify a value",
                    fp.op
                )));
            }
        }
        FieldOp::Eq | FieldOp::Ne => {
            let Some(val) = &fp.value else {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `{:?}` requires a value",
                    fp.op
                )));
            };
            validate_scalar_for_type(desc.value_type, val, path)?;
        }
        FieldOp::Gt | FieldOp::Gte | FieldOp::Lt | FieldOp::Lte => {
            if !matches!(
                desc.value_type,
                FieldValueType::Integer
                    | FieldValueType::Timestamp
                    | FieldValueType::Duration
                    | FieldValueType::Text
            ) {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.op: ordered operator `{:?}` is not valid for field `{}` of type `{:?}`",
                    fp.op, fp.field, desc.value_type
                )));
            }
            let Some(val) = &fp.value else {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `{:?}` requires a value",
                    fp.op
                )));
            };
            validate_scalar_for_type(desc.value_type, val, path)?;
        }
        FieldOp::In => {
            let Some(Value::Array(items)) = &fp.value else {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `in` requires a non-empty array"
                )));
            };
            if items.is_empty() || items.len() > 128 {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `in` requires 1..=128 elements"
                )));
            }
            for (idx, item) in items.iter().enumerate() {
                validate_scalar_for_type(desc.value_type, item, &format!("{path}.value[{idx}]"))?;
            }
        }
        FieldOp::Contains => {
            if !matches!(
                desc.value_type,
                FieldValueType::Text | FieldValueType::StringList
            ) {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.op: operator `contains` is only valid for text or list fields"
                )));
            }
            let Some(Value::String(text)) = &fp.value else {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: operator `contains` requires a string value"
                )));
            };
            if text.is_empty() || text.len() > 1024 || text.contains('\0') {
                return Err(ConnectError::invalid_argument(format!(
                    "{path}.value: invalid contains text"
                )));
            }
        }
    }
    Ok(())
}

fn validate_scalar_for_type(
    ty: FieldValueType,
    value: &Value,
    path: &str,
) -> Result<(), ConnectError> {
    let valid = match ty {
        FieldValueType::Text | FieldValueType::StringList => value
            .as_str()
            .is_some_and(|s| s.len() <= 2048 && !s.contains('\0')),
        FieldValueType::Integer | FieldValueType::Timestamp | FieldValueType::Duration => {
            value.as_i64().is_some()
        }
        FieldValueType::Boolean => value.is_boolean(),
        FieldValueType::Object | FieldValueType::Progress => false,
    };
    if !valid {
        return Err(ConnectError::invalid_argument(format!(
            "{path}.value: value type mismatch for registered field type `{ty:?}`"
        )));
    }
    Ok(())
}

fn validate_presentation(
    source: ViewSourceKind,
    presentation: &super::ViewPresentation,
    fields: &FieldRegistry,
) -> Result<(), ConnectError> {
    if presentation.fields.len() > MAX_PRESENTATION_FIELDS {
        return Err(ConnectError::invalid_argument(format!(
            "presentation.fields: exceeds maximum {MAX_PRESENTATION_FIELDS} fields"
        )));
    }
    let mut seen_fields = BTreeSet::new();
    for (idx, field) in presentation.fields.iter().enumerate() {
        let Some(desc) = fields.get(source, &field.key) else {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.fields[{idx}].key: field `{}` is not registered for source `{source:?}`",
                field.key
            )));
        };
        if !desc.capabilities.read {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.fields[{idx}].key: field `{}` is not readable",
                field.key
            )));
        }
        if !desc.allowed_formats.contains(&field.format) {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.fields[{idx}].format: format `{:?}` is not supported by field `{}`",
                field.format, field.key
            )));
        }
        if !seen_fields.insert(field.key.as_str()) {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.fields[{idx}].key: duplicate field `{}`",
                field.key
            )));
        }
    }
    if presentation.inspector.len() > MAX_INSPECTOR_FIELDS {
        return Err(ConnectError::invalid_argument(format!(
            "presentation.inspector: exceeds maximum {MAX_INSPECTOR_FIELDS} fields"
        )));
    }
    let mut seen_inspector = BTreeSet::new();
    for (idx, key) in presentation.inspector.iter().enumerate() {
        let Some(desc) = fields.get(source, key) else {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.inspector[{idx}]: field `{key}` is not registered for source `{source:?}`"
            )));
        };
        if !desc.capabilities.read {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.inspector[{idx}]: field `{key}` is not readable"
            )));
        }
        if !seen_inspector.insert(key.as_str()) {
            return Err(ConnectError::invalid_argument(format!(
                "presentation.inspector[{idx}]: duplicate inspector field `{key}`"
            )));
        }
    }
    Ok(())
}

fn validate_actions(
    source: ViewSourceKind,
    actions: &[ViewActionSpec],
    registry: &ActionRegistry,
) -> Result<(), ConnectError> {
    if actions.len() > MAX_ACTIONS {
        return Err(ConnectError::invalid_argument(format!(
            "actions: exceeds maximum {MAX_ACTIONS} actions"
        )));
    }
    for (idx, action) in actions.iter().enumerate() {
        let Some(desc) = registry.get(&action.key) else {
            return Err(ConnectError::invalid_argument(format!(
                "actions[{idx}].key: unregistered action `{}`",
                action.key
            )));
        };
        if !desc.allowed_sources.contains(&source) {
            return Err(ConnectError::invalid_argument(format!(
                "actions[{idx}]: action `{}` is not supported for source `{source:?}`",
                action.key
            )));
        }
        if !desc.allowed_scopes.contains(&action.scope) {
            return Err(ConnectError::invalid_argument(format!(
                "actions[{idx}].scope: scope `{:?}` is not allowed for action `{}`",
                action.scope, action.key
            )));
        }
        if let Some(input) = &action.input
            && !desc.allowed_inputs.contains(&input.as_str())
        {
            return Err(ConnectError::invalid_argument(format!(
                "actions[{idx}].input: input `{input}` is not supported by action `{}`",
                action.key
            )));
        }
        if !action.params.is_empty() {
            let props: crate::library::ItemProperties = action
                .params
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            facts::validate_public_properties(&props).map_err(|err| {
                ConnectError::invalid_argument(format!(
                    "actions[{idx}].params: {}",
                    err.message.as_deref().unwrap_or("invalid action parameter")
                ))
            })?;
        }
    }
    Ok(())
}

fn validate_mount(mount: &ViewMountSpec) -> Result<(), ConnectError> {
    if !mount.subroot.is_empty() {
        validate_components(&mount.subroot, MAX_SUBROOT_COMPONENTS).map_err(|_| {
            ConnectError::invalid_argument("mount.subroot: invalid directory path component")
        })?;
    }
    super::ViewPlan::compiled_hash(&mount.definition, &mount.matching)?;
    Ok(())
}
