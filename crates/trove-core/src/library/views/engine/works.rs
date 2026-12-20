//! Work-level aggregation, unified member ordering, SQL predicate pushdown, incremental
//! projection maintenance, scoped grouping, multi-key/random sorting, and predicate
//! evaluation over live visible `Work -> Artifact -> File` graph facts.
//!
//! Executes in two phases:
//! 1. `index_works` (or incremental `WorkProjectionState` maintenance): fetches ONLY the
//!    needed Work/Artifact/File facts using SQL predicate pushdown and `item_first_related`
//!    witnesses, builds lightweight `IndexedRow`s, and caches the sorted index per snapshot.
//! 2. `hydrate_works_page`: hydrates full `AggregatedWork` payloads (display properties,
//!    Artifacts, File representations, cover, and requested presentation/display relations)
//!    ONLY for the selected page rows (`<= 128` works), filtering every relation target
//!    through `filter_ids_in_scope()`.

use super::{
    CursorSortKey, GroupSegment, IndexedRow, IndexedRowTarget, ViewResultRow, ViewRowPayload,
    batch, random::canonical_random_key_hex,
};
use crate::library::{
    ItemChangeSummary, ItemContentKind, ItemFile, ItemFilter, ItemPredicate, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemPropertyState, ItemQuery, ItemQueryScope,
    ItemReadVersion, ItemRelationDirection, ItemScalar, ItemSummary, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, COLLECTION_TYPE, FILE_TYPE,
        IN_COLLECTION_RELATION, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            DURATION_MS, HEIGHT, IS_PAID, IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SOURCE_PROVIDER,
            SUMMARY_PROPERTY, TimeField, USER_NOTE_PROPERTY, VARIANT_KEY, VISIBILITY, WIDTH,
        },
    },
    views::{
        AppPredicate, AppViewQuery, FieldOp, FieldPredicate, OrderDirection, OrderKind,
        ViewPresentation, date_layout, names,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use weft_core::{ConnectError, items::ItemAssertion};

const UNKNOWN_DATE_GROUP_KEY: &str = "unknown-date";
const MAX_SQL_IN_ELEMENTS: usize = 32;
/// Conservative SQL pushdown AST caps leaving safe headroom under Weft's hard limits
/// (256 AST nodes, 128 scalars, 128 targets, depth 8) after wrapping with `And([WORK_TYPE, ..])`.
const MAX_PUSHED_SQL_NODES: usize = 200;
const MAX_PUSHED_SQL_SCALARS: usize = 100;
const MAX_PUSHED_SQL_TARGETS: usize = 100;
const MAX_PUSHED_SQL_DEPTH: usize = 7;
const WORK_SQL_FILTER_DIGEST_CONTEXT: &str = "trove.view.work-sql-filter.v1";

const ALL_WORK_DISPLAY_PATHS: [&str; 10] = [
    SOURCE_PROVIDER,
    RATING100,
    TimeField::Published.property(),
    TimeField::Published.civil_property(),
    TimeField::ContentCreated.property(),
    TimeField::ContentCreated.civil_property(),
    IS_PAID,
    VISIBILITY,
    SUMMARY_PROPERTY,
    USER_NOTE_PROPERTY,
];

const ALL_ARTIFACT_INDEX_PATHS: [&str; 7] = [
    MEDIA_ROLE,
    TimeField::LatestImport.property(),
    TimeField::LatestImport.civil_property(),
    TimeField::FirstImport.property(),
    TimeField::FirstImport.civil_property(),
    MEDIA_KIND,
    DURATION_MS,
];

const ALL_ARTIFACT_DISPLAY_PATHS: [&str; 13] = [
    TimeField::LatestImport.property(),
    TimeField::LatestImport.civil_property(),
    TimeField::FirstImport.property(),
    TimeField::FirstImport.civil_property(),
    MEDIA_KIND,
    MEDIA_MIME,
    MEDIA_ROLE,
    PAGE_ORDINAL,
    DURATION_MS,
    WIDTH,
    HEIGHT,
    PRESENTATION_FACTS,
    SOURCE_PROVIDER,
];

/// One live visible File representation bound to an Artifact.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkRepresentation {
    pub binding_id: String,
    pub file_id: String,
    pub file: ItemFile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_preferred: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
}

/// One visible content Artifact member inside an `AggregatedWork`.
/// Multiple encodings/representations of the same Artifact stay grouped under one member
/// so `media_count` counts distinct logical Artifacts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregatedWorkMember {
    pub artifact_id: String,
    pub artifact_title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_ordinal: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub height: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_import_ms: Option<i64>,
    pub primary_representation: WorkRepresentation,
    pub representations: Vec<WorkRepresentation>,
}

/// Complete Work row produced after validating visible relations and aggregating all
/// visible Artifacts and primary File representations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregatedWork {
    pub work_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
    /// Maximum visible member import instant (`LatestImport`, fallback `FirstImport`, never mtime/clock).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_import_ms: Option<i64>,
    /// Natural civil day (`YYYY-MM-DD`) of `latest_import_ms` in the query's `group_tz`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_day: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_created_ms: Option<i64>,
    pub has_video: bool,
    pub has_image: bool,
    /// Number of distinct visible content Artifacts (NOT duplicate File encodings).
    pub media_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_paid: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_note: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cover: Option<WorkRepresentation>,
    /// Ordered visible content sequence (all visible images + videos of the Work).
    pub members: Vec<AggregatedWorkMember>,
}

/// Complete, deterministically ordered media member sequence resolved for one Work at a
/// pinned `read_version`. Shared by `AppViewEngine`, `Catalog::resolve_search_hit_checked`,
/// `ViewQueryService::resolve_work_members`, and UI media stage callers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedWorkMembers {
    pub work_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cover: Option<WorkRepresentation>,
    pub members: Vec<AggregatedWorkMember>,
    pub read_version: ItemReadVersion,
}

// ============================================================================
// Unified Work member ordering & primary representation selection helpers
// ============================================================================

/// True when an Artifact's `media_role` marks a non-content auxiliary asset
/// (thumbnail, subtitle, preview, metadata, appledouble, sidecar).
pub fn is_work_auxiliary_role(role: Option<&str>) -> bool {
    matches!(
        role,
        Some("thumbnail" | "subtitle" | "preview" | "metadata" | "appledouble" | "sidecar")
    )
}

/// True when an Artifact's `media_role` excludes it from playable content members
/// (`cover` or any auxiliary role).
pub fn is_work_non_content_role(role: Option<&str>) -> bool {
    role == Some("cover") || is_work_auxiliary_role(role)
}

/// Canonical deterministic sort key for playable Work content Artifacts:
/// `page_ordinal ASC (None last)`, `latest_import_ms ASC (None last)`, `artifact_id ASC`.
pub fn work_member_sort_key(
    page_ordinal: Option<i64>,
    latest_import_ms: Option<i64>,
    artifact_id: &str,
) -> (bool, i64, bool, i64, &str) {
    (
        page_ordinal.is_none(),
        page_ordinal.unwrap_or(i64::MAX),
        latest_import_ms.is_none(),
        latest_import_ms.unwrap_or(i64::MAX),
        artifact_id,
    )
}

/// Sort any slice of Work artifact records using the single canonical deterministic rule:
/// `page_ordinal ASC (None last)`, `latest_import_ms ASC (None last)`, `artifact_id ASC`.
pub fn order_work_artifacts<T>(
    items: &mut [T],
    key: impl Fn(&T) -> (Option<i64>, Option<i64>, &str),
) {
    items.sort_by(|a, b| {
        let (ap, at, aid) = key(a);
        let (bp, bt, bid) = key(b);
        work_member_sort_key(ap, at, aid).cmp(&work_member_sort_key(bp, bt, bid))
    });
}

/// Canonical deterministic rank tuple for selecting an Artifact's primary File representation:
/// `is_preferred (true < None < false)`, `media_role (primary/attachment/ugoira/None < cover < other)`,
/// `variant_key ("original" < other)`, `binding_id ASC`.
pub fn work_representation_rank<'a>(
    is_preferred: Option<bool>,
    media_role: Option<&str>,
    variant_key: Option<&str>,
    binding_id: &'a str,
) -> (u8, u8, u8, &'a str) {
    let pref_rank = match is_preferred {
        Some(true) => 0,
        None => 1,
        Some(false) => 2,
    };
    let role_rank = match media_role {
        Some("primary" | "attachment" | "ugoira") | None => 0,
        Some("cover") => 1,
        _ => 2,
    };
    let variant_rank = if variant_key == Some("original") {
        0
    } else {
        1
    };
    (pref_rank, role_rank, variant_rank, binding_id)
}

/// Select the canonical primary playable member of a Work using the unified ordering rule
/// (`work_member_sort_key`), regardless of input slice order.
pub fn select_primary_work_member(
    members: &[AggregatedWorkMember],
) -> Option<&AggregatedWorkMember> {
    members.iter().min_by(|a, b| {
        work_member_sort_key(a.page_ordinal, a.latest_import_ms, a.artifact_id.as_str()).cmp(
            &work_member_sort_key(b.page_ordinal, b.latest_import_ms, b.artifact_id.as_str()),
        )
    })
}

struct AssembledWorkMedia {
    cover: Option<WorkRepresentation>,
    members: Vec<AggregatedWorkMember>,
    latest_import_ms: Option<i64>,
    has_video: bool,
    has_image: bool,
    total_duration_ms: Option<i64>,
}

fn assemble_work_media(
    art_edges: Option<&Vec<ItemAssertion>>,
    artifact_titles: &BTreeMap<String, String>,
    artifact_props: &BTreeMap<String, ItemProperties>,
    artifact_files: &BTreeMap<String, Vec<ItemAssertion>>,
    tz: &jiff::tz::TimeZone,
) -> AssembledWorkMedia {
    let mut seen_artifacts = BTreeSet::new();
    let mut content_members: Vec<AggregatedWorkMember> = Vec::new();
    let mut cover_candidates: Vec<(Option<i64>, String, WorkRepresentation)> = Vec::new();
    let mut work_latest_import: Option<i64> = None;
    let mut has_video = false;
    let mut has_image = false;
    let mut total_duration_ms: Option<i64> = None;

    if let Some(edges) = art_edges {
        for art_edge in edges {
            let art_id = &art_edge.item.id;
            if !seen_artifacts.insert(art_id.clone()) {
                continue;
            }
            let a_props = artifact_props.get(art_id);
            let Some(file_edges) = artifact_files.get(art_id) else {
                continue;
            };
            let mut reps: Vec<(u8, u8, u8, String, WorkRepresentation)> = Vec::new();
            for f_edge in file_edges {
                if f_edge.item.kind != ItemContentKind::File {
                    continue;
                }
                let Some(item_file) = f_edge.item.file.clone() else {
                    continue;
                };
                let variant_key = f_edge
                    .edge
                    .properties
                    .get(VARIANT_KEY)
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let is_preferred = f_edge
                    .edge
                    .properties
                    .get(IS_PREFERRED)
                    .and_then(Value::as_bool);
                let original_name = extract_original_name(&f_edge.edge.properties)
                    .or_else(|| a_props.and_then(extract_original_name));
                let edge_role = f_edge
                    .edge
                    .properties
                    .get(MEDIA_ROLE)
                    .and_then(Value::as_str)
                    .or_else(|| {
                        a_props
                            .and_then(|p| p.get(MEDIA_ROLE))
                            .and_then(Value::as_str)
                    });
                let (pref_rank, role_rank, variant_rank, _) = work_representation_rank(
                    is_preferred,
                    edge_role,
                    variant_key.as_deref(),
                    &f_edge.edge.id,
                );
                reps.push((
                    pref_rank,
                    role_rank,
                    variant_rank,
                    f_edge.edge.id.clone(),
                    WorkRepresentation {
                        binding_id: f_edge.edge.id.clone(),
                        file_id: f_edge.item.id.clone(),
                        file: item_file,
                        variant_key,
                        is_preferred,
                        original_name,
                    },
                ));
            }
            if reps.is_empty() {
                continue;
            }
            reps.sort_by(|a, b| (a.0, a.1, a.2, &a.3).cmp(&(b.0, b.1, b.2, &b.3)));
            let representations: Vec<WorkRepresentation> =
                reps.into_iter().map(|(_, _, _, _, r)| r).collect();
            let primary_representation = representations[0].clone();

            let media_role = a_props
                .and_then(|p| p.get(MEDIA_ROLE))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let media_kind = a_props
                .and_then(|p| p.get(MEDIA_KIND))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| infer_media_kind_from_mime(&primary_representation.file.media_type));
            let page_ordinal = a_props
                .and_then(|p| p.get(PAGE_ORDINAL))
                .and_then(Value::as_i64);
            let duration_ms = a_props
                .and_then(|p| p.get(DURATION_MS))
                .and_then(Value::as_i64);
            let width = a_props.and_then(|p| p.get(WIDTH)).and_then(Value::as_i64);
            let height = a_props.and_then(|p| p.get(HEIGHT)).and_then(Value::as_i64);
            let art_import_ms = a_props.and_then(|p| resolve_artifact_import_ms(p, tz));

            if media_role.as_deref() == Some("cover") {
                cover_candidates.push((page_ordinal, art_id.clone(), primary_representation));
                continue;
            }
            if is_work_auxiliary_role(media_role.as_deref()) {
                continue;
            }

            if let Some(ms) = art_import_ms {
                work_latest_import = Some(work_latest_import.map_or(ms, |cur| cur.max(ms)));
            }
            match media_kind.as_deref() {
                Some("video") => has_video = true,
                Some("image" | "image_set") => has_image = true,
                _ => {}
            }
            if let Some(dur) = duration_ms {
                total_duration_ms = Some(total_duration_ms.unwrap_or(0).saturating_add(dur));
            }

            content_members.push(AggregatedWorkMember {
                artifact_id: art_id.clone(),
                artifact_title: artifact_titles.get(art_id).cloned().unwrap_or_default(),
                media_kind,
                media_role,
                page_ordinal,
                duration_ms,
                width,
                height,
                latest_import_ms: art_import_ms,
                primary_representation,
                representations,
            });
        }
    }

    order_work_artifacts(&mut content_members, |m| {
        (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
    });

    cover_candidates.sort_by(|a, b| {
        (a.0.is_none(), a.0.unwrap_or(i64::MAX), a.1.as_str()).cmp(&(
            b.0.is_none(),
            b.0.unwrap_or(i64::MAX),
            b.1.as_str(),
        ))
    });
    let cover = cover_candidates
        .into_iter()
        .next()
        .map(|(_, _, rep)| rep)
        .or_else(|| {
            content_members
                .first()
                .map(|m| m.primary_representation.clone())
        });

    AssembledWorkMedia {
        cover,
        members: content_members,
        latest_import_ms: work_latest_import,
        has_video,
        has_image,
        total_duration_ms,
    }
}

/// Resolve the complete, deterministically ordered visible media member sequence for one
/// Work within `scope` at pinned `read_version`. Shared by `Catalog::resolve_search_hit_checked`,
/// `AppViewEngine::resolve_work_members`, and `ViewQueryService::resolve_work_members`.
pub async fn resolve_work_members_at_version(
    library: &Library,
    work_id: &str,
    scope: &ItemQueryScope,
    group_tz: Option<&str>,
    read_version: &ItemReadVersion,
) -> Result<ResolvedWorkMembers, ConnectError> {
    let tz_name = group_tz.unwrap_or(date_layout::GROUP_TZ);
    let tz = resolve_tz_by_name(tz_name)?;

    let mut works_map = batch::fetch_items_by_ids(
        library,
        scope,
        &[work_id.to_owned()],
        &[RATING100],
        read_version,
    )
    .await?;
    let Some((summary, work_props)) = works_map.remove(work_id) else {
        return Err(ConnectError::not_found(
            "work item is not accessible in current scope",
        ));
    };
    if !summary.types.iter().any(|t| t == WORK_TYPE) {
        return Err(ConnectError::failed_precondition(
            "target item is not a work",
        ));
    }

    let work_artifacts = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &[work_id.to_owned()],
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Outgoing,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut artifact_ids_set = BTreeSet::new();
    let mut artifact_titles = BTreeMap::new();
    if let Some(rows) = work_artifacts.get(work_id) {
        for row in rows {
            artifact_ids_set.insert(row.item.id.clone());
            artifact_titles.insert(row.item.id.clone(), row.item.title.clone());
        }
    }
    let artifact_list: Vec<String> = artifact_ids_set.into_iter().collect();

    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &artifact_list,
        &ALL_ARTIFACT_DISPLAY_PATHS,
        read_version,
    )
    .await?;
    let artifact_files = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &artifact_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let assembled = assemble_work_media(
        work_artifacts.get(work_id),
        &artifact_titles,
        &artifact_props,
        &artifact_files,
        &tz,
    );

    Ok(ResolvedWorkMembers {
        work_id: summary.id,
        title: summary.title,
        rating100: work_props.get(RATING100).and_then(Value::as_i64),
        cover: assembled.cover,
        members: assembled.members,
        read_version: read_version.clone(),
    })
}

// ============================================================================
// SQL Predicate Pushdown for Work scalar properties
// ============================================================================

/// Sound SQL-pushable subset of a Work `AppPredicate` that filters directly on indexed
/// Work properties/states in SQLite/PostgreSQL AND evaluates in-memory during incremental
/// projection updates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) enum PushedWorkPredicate {
    And(Vec<PushedWorkPredicate>),
    Or(Vec<PushedWorkPredicate>),
    Rating100Present,
    Rating100Missing,
    Rating100Cmp(ItemPropertyOperator, i64),
    Rating100In(Vec<i64>),
    SourceProviderPresent,
    SourceProviderMissing,
    SourceProviderCmp(ItemPropertyOperator, String),
    SourceProviderIn(Vec<String>),
    IsPaidPresent,
    IsPaidMissing,
    IsPaidEq(bool),
    VisibilityPresent,
    VisibilityMissing,
    VisibilityCmp(ItemPropertyOperator, String),
    VisibilityIn(Vec<String>),
    WorkIdEq(String),
    WorkIdIn(Vec<String>),
    TitleEq(String),
}

impl PushedWorkPredicate {
    /// Extract the tightest sound SQL over-approximation of `pred` over Work-local fields
    /// that is guaranteed to fit within Weft's SQL predicate AST, scalar, target, and depth
    /// budgets (coarsening `In` predicates or dropping conjuncts cleanly instead of ever
    /// failing a valid `AppViewQuery` with `InvalidArgument`).
    pub(crate) fn from_app_predicate(pred: &AppPredicate) -> Option<Self> {
        Self::from_app_predicate_raw(pred)?.fit_to_sql_budget()
    }

    fn from_app_predicate_raw(pred: &AppPredicate) -> Option<Self> {
        match pred {
            AppPredicate::All(all) => {
                let mut parts = Vec::new();
                for child in &all.all {
                    if let Some(p) = Self::from_app_predicate_raw(child) {
                        parts.push(p);
                    }
                }
                Self::simplify_and(parts)
            }
            AppPredicate::Any(any) => {
                if any.any.is_empty() {
                    return None;
                }
                let mut parts = Vec::with_capacity(any.any.len());
                for child in &any.any {
                    parts.push(Self::from_app_predicate_raw(child)?);
                }
                Self::simplify_or(parts)
            }
            AppPredicate::Not(_) | AppPredicate::TimeRange(_) => None,
            AppPredicate::Field(fp) => Self::from_field_predicate(fp),
        }
    }

    fn simplify_and(parts: Vec<Self>) -> Option<Self> {
        let mut flat = Vec::new();
        for part in parts {
            match part {
                Self::And(nested) => flat.extend(nested),
                other => flat.push(other),
            }
        }
        let mut deduped = Vec::with_capacity(flat.len());
        for part in flat {
            if !deduped.contains(&part) {
                deduped.push(part);
            }
        }
        match deduped.len() {
            0 => None,
            1 => deduped.pop(),
            _ => Some(Self::And(deduped)),
        }
    }

    fn simplify_or(parts: Vec<Self>) -> Option<Self> {
        let mut flat = Vec::new();
        for part in parts {
            match part {
                Self::Or(nested) => flat.extend(nested),
                other => flat.push(other),
            }
        }
        let mut deduped = Vec::with_capacity(flat.len());
        for part in flat {
            if !deduped.contains(&part) {
                deduped.push(part);
            }
        }
        match deduped.len() {
            0 => None,
            1 => deduped.pop(),
            _ => Some(Self::Or(deduped)),
        }
    }

    /// Returns `(ast_nodes, scalars, targets, depth)` for `self.to_item_predicate()`.
    fn ast_budget(&self) -> (usize, usize, usize, usize) {
        match self {
            Self::And(parts) | Self::Or(parts) => {
                let mut nodes = 1usize;
                let mut scalars = 0usize;
                let mut targets = 0usize;
                let mut max_depth = 0usize;
                for part in parts {
                    let (n, s, t, d) = part.ast_budget();
                    nodes = nodes.saturating_add(n);
                    scalars = scalars.saturating_add(s);
                    targets = targets.saturating_add(t);
                    max_depth = max_depth.max(d);
                }
                (nodes, scalars, targets, 1usize.saturating_add(max_depth))
            }
            Self::Rating100In(vals) => (1 + vals.len(), vals.len(), 0, 2),
            Self::SourceProviderIn(vals) | Self::VisibilityIn(vals) => {
                (1 + vals.len(), vals.len(), 0, 2)
            }
            Self::WorkIdEq(_) => (1, 0, 1, 1),
            Self::WorkIdIn(ids) => (1, 0, ids.len(), 1),
            Self::Rating100Present
            | Self::Rating100Missing
            | Self::Rating100Cmp(_, _)
            | Self::SourceProviderPresent
            | Self::SourceProviderMissing
            | Self::SourceProviderCmp(_, _)
            | Self::IsPaidPresent
            | Self::IsPaidMissing
            | Self::IsPaidEq(_)
            | Self::VisibilityPresent
            | Self::VisibilityMissing
            | Self::VisibilityCmp(_, _)
            | Self::TitleEq(_) => (1, 1, 0, 1),
        }
    }

    fn fits_sql_budget(&self) -> bool {
        let (nodes, scalars, targets, depth) = self.ast_budget();
        // Reserve room for the outer `And([WORK_TYPE, self])` wrapper added by `fetch_items_of_type`.
        if nodes.saturating_add(2) > MAX_PUSHED_SQL_NODES
            || scalars.saturating_add(1) > MAX_PUSHED_SQL_SCALARS
            || targets > MAX_PUSHED_SQL_TARGETS
            || depth.saturating_add(1) > MAX_PUSHED_SQL_DEPTH
        {
            return false;
        }
        let combined = ItemPredicate::And {
            predicates: vec![
                ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                self.to_item_predicate(),
            ],
        };
        ItemQuery {
            scope: ItemQueryScope::All,
            predicate: combined,
            order: Vec::new(),
        }
        .normalized()
        .is_ok()
    }

    /// Soundly coarsen multi-element `In` predicates to single-node `Present` checks so
    /// large conjunctions stay within Weft's SQL AST/scalar budgets while preserving pushdown.
    fn coarsen_for_sql_budget(self) -> Option<Self> {
        match self {
            Self::And(parts) => {
                let mut kept = Vec::new();
                for part in parts {
                    if let Some(c) = part.coarsen_for_sql_budget() {
                        kept.push(c);
                    }
                }
                Self::simplify_and(kept)
            }
            Self::Or(parts) => {
                let mut kept = Vec::with_capacity(parts.len());
                for part in parts {
                    kept.push(part.coarsen_for_sql_budget()?);
                }
                Self::simplify_or(kept)
            }
            Self::Rating100In(_) => Some(Self::Rating100Present),
            Self::SourceProviderIn(_) => Some(Self::SourceProviderPresent),
            Self::VisibilityIn(_) => Some(Self::VisibilityPresent),
            Self::WorkIdIn(_) => None,
            other => Some(other),
        }
    }

    fn fit_to_sql_budget(self) -> Option<Self> {
        if self.fits_sql_budget() {
            return Some(self);
        }
        // Step 1: Try coarsening multi-value `In` leaves to `Present` and deduplicating.
        let coarsened = self.clone().coarsen_for_sql_budget();
        if let Some(ref c) = coarsened
            && c.fits_sql_budget()
        {
            return coarsened;
        }
        // Step 2: For a top-level conjunction (`And`), greedily keep as many budget-fitting
        // conjuncts as possible and leave the remainder to exact Rust evaluation.
        let parts = match coarsened.unwrap_or(self) {
            Self::And(parts) => parts,
            other => {
                return if other.fits_sql_budget() {
                    Some(other)
                } else {
                    None
                };
            }
        };
        let mut kept: Vec<Self> = Vec::new();
        for part in parts {
            let mut trial = kept.clone();
            trial.push(part.clone());
            if let Some(candidate) = Self::simplify_and(trial)
                && candidate.fits_sql_budget()
            {
                kept.push(part);
            }
        }
        Self::simplify_and(kept).filter(Self::fits_sql_budget)
    }

    fn from_field_predicate(fp: &FieldPredicate) -> Option<Self> {
        match fp.field.as_str() {
            "work.rating100" => match fp.op {
                FieldOp::Present | FieldOp::Ne => Some(Self::Rating100Present),
                FieldOp::Missing => Some(Self::Rating100Missing),
                FieldOp::Eq => Some(Self::Rating100Cmp(
                    ItemPropertyOperator::Eq,
                    fp.value.as_ref()?.as_i64()?,
                )),
                FieldOp::Gt => Some(Self::Rating100Cmp(
                    ItemPropertyOperator::Gt,
                    fp.value.as_ref()?.as_i64()?,
                )),
                FieldOp::Gte => Some(Self::Rating100Cmp(
                    ItemPropertyOperator::Gte,
                    fp.value.as_ref()?.as_i64()?,
                )),
                FieldOp::Lt => Some(Self::Rating100Cmp(
                    ItemPropertyOperator::Lt,
                    fp.value.as_ref()?.as_i64()?,
                )),
                FieldOp::Lte => Some(Self::Rating100Cmp(
                    ItemPropertyOperator::Lte,
                    fp.value.as_ref()?.as_i64()?,
                )),
                FieldOp::In => {
                    let arr = fp.value.as_ref()?.as_array()?;
                    if arr.is_empty() || arr.len() > MAX_SQL_IN_ELEMENTS {
                        return Some(Self::Rating100Present);
                    }
                    let vals: Option<Vec<i64>> = arr.iter().map(Value::as_i64).collect();
                    Some(Self::Rating100In(vals?))
                }
                FieldOp::Contains => None,
            },
            "work.source" | "work.sourceProvider" => match fp.op {
                FieldOp::Present | FieldOp::Ne | FieldOp::Contains => {
                    Some(Self::SourceProviderPresent)
                }
                FieldOp::Missing => Some(Self::SourceProviderMissing),
                FieldOp::Eq => Some(Self::SourceProviderCmp(
                    ItemPropertyOperator::Eq,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Gt => Some(Self::SourceProviderCmp(
                    ItemPropertyOperator::Gt,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Gte => Some(Self::SourceProviderCmp(
                    ItemPropertyOperator::Gte,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Lt => Some(Self::SourceProviderCmp(
                    ItemPropertyOperator::Lt,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Lte => Some(Self::SourceProviderCmp(
                    ItemPropertyOperator::Lte,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::In => {
                    let arr = fp.value.as_ref()?.as_array()?;
                    if arr.is_empty() || arr.len() > MAX_SQL_IN_ELEMENTS {
                        return Some(Self::SourceProviderPresent);
                    }
                    let vals: Option<Vec<String>> =
                        arr.iter().map(|v| v.as_str().map(str::to_owned)).collect();
                    Some(Self::SourceProviderIn(vals?))
                }
            },
            "work.isPaid" => match fp.op {
                FieldOp::Present | FieldOp::Ne => Some(Self::IsPaidPresent),
                FieldOp::Missing => Some(Self::IsPaidMissing),
                FieldOp::Eq => Some(Self::IsPaidEq(fp.value.as_ref()?.as_bool()?)),
                _ => None,
            },
            "work.visibility" => match fp.op {
                FieldOp::Present | FieldOp::Ne | FieldOp::Contains => Some(Self::VisibilityPresent),
                FieldOp::Missing => Some(Self::VisibilityMissing),
                FieldOp::Eq => Some(Self::VisibilityCmp(
                    ItemPropertyOperator::Eq,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Gt => Some(Self::VisibilityCmp(
                    ItemPropertyOperator::Gt,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Gte => Some(Self::VisibilityCmp(
                    ItemPropertyOperator::Gte,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Lt => Some(Self::VisibilityCmp(
                    ItemPropertyOperator::Lt,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::Lte => Some(Self::VisibilityCmp(
                    ItemPropertyOperator::Lte,
                    fp.value.as_ref()?.as_str()?.to_owned(),
                )),
                FieldOp::In => {
                    let arr = fp.value.as_ref()?.as_array()?;
                    if arr.is_empty() || arr.len() > MAX_SQL_IN_ELEMENTS {
                        return Some(Self::VisibilityPresent);
                    }
                    let vals: Option<Vec<String>> =
                        arr.iter().map(|v| v.as_str().map(str::to_owned)).collect();
                    Some(Self::VisibilityIn(vals?))
                }
            },
            "work.id" => match fp.op {
                FieldOp::Eq => {
                    let id = fp.value.as_ref()?.as_str()?;
                    let canon = names::canonical_uuid(id).ok()?;
                    Some(Self::WorkIdEq(canon.to_string()))
                }
                FieldOp::In => {
                    let arr = fp.value.as_ref()?.as_array()?;
                    if arr.is_empty() || arr.len() > MAX_SQL_IN_ELEMENTS {
                        return None;
                    }
                    let mut ids = Vec::with_capacity(arr.len());
                    for v in arr {
                        ids.push(names::canonical_uuid(v.as_str()?).ok()?.to_string());
                    }
                    Some(Self::WorkIdIn(ids))
                }
                _ => None,
            },
            "work.title" => match fp.op {
                FieldOp::Eq => Some(Self::TitleEq(fp.value.as_ref()?.as_str()?.to_owned())),
                _ => None,
            },
            _ => None,
        }
    }

    pub(crate) fn to_item_predicate(&self) -> ItemPredicate {
        match self {
            Self::And(parts) => ItemPredicate::And {
                predicates: parts.iter().map(Self::to_item_predicate).collect(),
            },
            Self::Or(parts) => ItemPredicate::Or {
                predicates: parts.iter().map(Self::to_item_predicate).collect(),
            },
            Self::Rating100Present => ItemPredicate::PropertyState {
                property: RATING100.into(),
                state: ItemPropertyState::Present,
            },
            Self::Rating100Missing => ItemPredicate::PropertyState {
                property: RATING100.into(),
                state: ItemPropertyState::Missing,
            },
            Self::Rating100Cmp(op, v) => ItemFilter {
                types: Vec::new(),
                properties: vec![ItemPropertyFilter {
                    path: vec![RATING100.into()],
                    operator: *op,
                    value: ItemScalar::Integer(*v),
                }],
            }
            .into(),
            Self::Rating100In(vals) => ItemPredicate::Or {
                predicates: vals
                    .iter()
                    .map(|v| {
                        ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![RATING100.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::Integer(*v),
                            }],
                        }
                        .into()
                    })
                    .collect(),
            },
            Self::SourceProviderPresent => ItemPredicate::PropertyState {
                property: SOURCE_PROVIDER.into(),
                state: ItemPropertyState::Present,
            },
            Self::SourceProviderMissing => ItemPredicate::PropertyState {
                property: SOURCE_PROVIDER.into(),
                state: ItemPropertyState::Missing,
            },
            Self::SourceProviderCmp(op, s) => ItemFilter {
                types: Vec::new(),
                properties: vec![ItemPropertyFilter {
                    path: vec![SOURCE_PROVIDER.into()],
                    operator: *op,
                    value: ItemScalar::String(s.clone()),
                }],
            }
            .into(),
            Self::SourceProviderIn(vals) => ItemPredicate::Or {
                predicates: vals
                    .iter()
                    .map(|s| {
                        ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PROVIDER.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(s.clone()),
                            }],
                        }
                        .into()
                    })
                    .collect(),
            },
            Self::IsPaidPresent => ItemPredicate::PropertyState {
                property: IS_PAID.into(),
                state: ItemPropertyState::Present,
            },
            Self::IsPaidMissing => ItemPredicate::PropertyState {
                property: IS_PAID.into(),
                state: ItemPropertyState::Missing,
            },
            Self::IsPaidEq(b) => ItemFilter {
                types: Vec::new(),
                properties: vec![ItemPropertyFilter {
                    path: vec![IS_PAID.into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::Bool(*b),
                }],
            }
            .into(),
            Self::VisibilityPresent => ItemPredicate::PropertyState {
                property: VISIBILITY.into(),
                state: ItemPropertyState::Present,
            },
            Self::VisibilityMissing => ItemPredicate::PropertyState {
                property: VISIBILITY.into(),
                state: ItemPropertyState::Missing,
            },
            Self::VisibilityCmp(op, s) => ItemFilter {
                types: Vec::new(),
                properties: vec![ItemPropertyFilter {
                    path: vec![VISIBILITY.into()],
                    operator: *op,
                    value: ItemScalar::String(s.clone()),
                }],
            }
            .into(),
            Self::VisibilityIn(vals) => ItemPredicate::Or {
                predicates: vals
                    .iter()
                    .map(|s| {
                        ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![VISIBILITY.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(s.clone()),
                            }],
                        }
                        .into()
                    })
                    .collect(),
            },
            Self::WorkIdEq(id) => ItemPredicate::Ids {
                ids: vec![id.clone()],
            },
            Self::WorkIdIn(ids) => ItemPredicate::Ids { ids: ids.clone() },
            Self::TitleEq(title) => ItemPredicate::Title {
                value: title.clone(),
                prefix: false,
            },
        }
    }

    pub(crate) fn matches_scalars(&self, fact: &ProjectedWorkFact) -> bool {
        match self {
            Self::And(parts) => parts.iter().all(|p| p.matches_scalars(fact)),
            Self::Or(parts) => parts.iter().any(|p| p.matches_scalars(fact)),
            Self::Rating100Present => fact.rating100.is_some(),
            Self::Rating100Missing => fact.rating100.is_none(),
            Self::Rating100Cmp(op, target) => fact
                .rating100
                .is_some_and(|v| eval_scalar_ord(v, *target, *op)),
            Self::Rating100In(vals) => fact.rating100.is_some_and(|v| vals.contains(&v)),
            Self::SourceProviderPresent => fact.source_provider.is_some(),
            Self::SourceProviderMissing => fact.source_provider.is_none(),
            Self::SourceProviderCmp(op, target) => fact
                .source_provider
                .as_deref()
                .is_some_and(|v| eval_scalar_ord(v, target.as_str(), *op)),
            Self::SourceProviderIn(vals) => fact
                .source_provider
                .as_ref()
                .is_some_and(|v| vals.contains(v)),
            Self::IsPaidPresent => fact.is_paid.is_some(),
            Self::IsPaidMissing => fact.is_paid.is_none(),
            Self::IsPaidEq(b) => fact.is_paid == Some(*b),
            Self::VisibilityPresent => fact.visibility.is_some(),
            Self::VisibilityMissing => fact.visibility.is_none(),
            Self::VisibilityCmp(op, target) => fact
                .visibility
                .as_deref()
                .is_some_and(|v| eval_scalar_ord(v, target.as_str(), *op)),
            Self::VisibilityIn(vals) => fact.visibility.as_ref().is_some_and(|v| vals.contains(v)),
            Self::WorkIdEq(id) => fact.work_id == *id,
            Self::WorkIdIn(ids) => ids.contains(&fact.work_id),
            Self::TitleEq(title) => fact.title == *title,
        }
    }

    pub(crate) fn digest(&self) -> String {
        let bytes = serde_json::to_vec(self).unwrap_or_default();
        let mut hasher = blake3::Hasher::new_derive_key(WORK_SQL_FILTER_DIGEST_CONTEXT);
        hasher.update(&bytes);
        hasher.finalize().to_hex().to_string()
    }
}

fn eval_scalar_ord<T: Ord>(actual: T, target: T, op: ItemPropertyOperator) -> bool {
    match op {
        ItemPropertyOperator::Eq => actual == target,
        ItemPropertyOperator::Lt => actual < target,
        ItemPropertyOperator::Lte => actual <= target,
        ItemPropertyOperator::Gt => actual > target,
        ItemPropertyOperator::Gte => actual >= target,
    }
}

// ============================================================================
// Incremental Work Fact Projection
// ============================================================================

#[derive(Clone, Debug, Default)]
pub(crate) struct ProjectedWorkMemberSummary {
    /// Maximum `LatestImport` (fallback `FirstImport`) instant ms across visible content Artifacts.
    pub max_import_instant_ms: Option<i64>,
    /// Maximum civil-day-only import day across visible content Artifacts lacking instant ms.
    pub max_import_civil_days: Option<i64>,
    pub has_video: bool,
    pub has_image: bool,
    pub media_count: u64,
    pub duration_ms: Option<i64>,
    /// All visible Artifact IDs attached to this Work (including cover/aux) for reverse invalidation.
    pub artifact_ids: Vec<String>,
    /// Witness live File IDs (one per valid content Artifact, or inspected files) for reverse invalidation.
    pub witness_file_ids: Vec<String>,
}

impl ProjectedWorkMemberSummary {
    fn resolve_latest_import_ms(&self, tz: &jiff::tz::TimeZone) -> Option<i64> {
        let civil_ms = self
            .max_import_civil_days
            .and_then(|days| civil_days_to_midnight_ms(days, tz));
        match (self.max_import_instant_ms, civil_ms) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectedWorkFact {
    pub work_id: String,
    pub title: String,
    pub source_provider: Option<String>,
    pub rating100: Option<i64>,
    pub published_ms: Option<i64>,
    pub published_civil: Option<i64>,
    pub content_created_ms: Option<i64>,
    pub content_created_civil: Option<i64>,
    pub is_paid: Option<bool>,
    pub visibility: Option<String>,
    pub summary: Option<String>,
    pub user_note: Option<String>,
    pub member_summary: ProjectedWorkMemberSummary,
    pub authors: Vec<String>,
    pub author_ids: Vec<String>,
    pub tags: Vec<String>,
    pub tag_ids: Vec<String>,
    pub collection: Option<String>,
    pub collection_ids: Vec<String>,
}

impl ProjectedWorkFact {
    fn from_summary_and_props(summary: ItemSummary, props: &ItemProperties) -> Self {
        Self {
            work_id: summary.id,
            title: summary.title,
            source_provider: props
                .get(SOURCE_PROVIDER)
                .and_then(Value::as_str)
                .map(str::to_owned),
            rating100: props.get(RATING100).and_then(Value::as_i64),
            published_ms: props
                .get(TimeField::Published.property())
                .and_then(Value::as_i64),
            published_civil: props
                .get(TimeField::Published.civil_property())
                .and_then(Value::as_i64),
            content_created_ms: props
                .get(TimeField::ContentCreated.property())
                .and_then(Value::as_i64),
            content_created_civil: props
                .get(TimeField::ContentCreated.civil_property())
                .and_then(Value::as_i64),
            is_paid: props.get(IS_PAID).and_then(Value::as_bool),
            visibility: props
                .get(VISIBILITY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            summary: props
                .get(SUMMARY_PROPERTY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            user_note: props
                .get(USER_NOTE_PROPERTY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            member_summary: ProjectedWorkMemberSummary::default(),
            authors: Vec::new(),
            author_ids: Vec::new(),
            tags: Vec::new(),
            tag_ids: Vec::new(),
            collection: None,
            collection_ids: Vec::new(),
        }
    }

    fn resolve_published_ms(&self, tz: &jiff::tz::TimeZone) -> Option<i64> {
        self.published_ms.or_else(|| {
            self.published_civil
                .and_then(|d| civil_days_to_midnight_ms(d, tz))
        })
    }

    fn resolve_content_created_ms(&self, tz: &jiff::tz::TimeZone) -> Option<i64> {
        self.content_created_ms.or_else(|| {
            self.content_created_civil
                .and_then(|d| civil_days_to_midnight_ms(d, tz))
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct WorkProjectionLayers {
    pub members: bool,
    pub authors: bool,
    pub tags: bool,
    pub collection: bool,
}

impl WorkProjectionLayers {
    pub(crate) fn from_query(query: &AppViewQuery) -> Self {
        let needs_import_time = query_references_field(query, "work.latestImport")
            || query_references_field(query, "work.importDay");
        let needs_media_kind = query_references_field(query, "work.hasVideo")
            || query_references_field(query, "work.hasImage");
        let needs_duration = query_references_field(query, "work.durationMs");
        let needs_media_count = query_references_field(query, "work.mediaCount");
        Self {
            members: needs_import_time || needs_media_kind || needs_duration || needs_media_count,
            authors: query_references_field(query, "work.authors"),
            tags: query_references_field(query, "work.tags"),
            collection: query_references_field(query, "work.collection"),
        }
    }

    pub(crate) fn missing_for(&self, needed: Self) -> Self {
        Self {
            members: needed.members && !self.members,
            authors: needed.authors && !self.authors,
            tags: needed.tags && !self.tags,
            collection: needed.collection && !self.collection,
        }
    }

    pub(crate) fn any(&self) -> bool {
        self.members || self.authors || self.tags || self.collection
    }

    pub(crate) fn union(&self, other: Self) -> Self {
        Self {
            members: self.members || other.members,
            authors: self.authors || other.authors,
            tags: self.tags || other.tags,
            collection: self.collection || other.collection,
        }
    }
}

/// Versioned, incrementally maintained per-`(space, scope, sql_filter)` Work fact projection.
pub(crate) struct WorkProjectionState {
    pub read_version: ItemReadVersion,
    pub applied_version: Vec<(u64, u32)>,
    pub sql_filter: Option<PushedWorkPredicate>,
    pub layers: WorkProjectionLayers,
    pub works: BTreeMap<String, Arc<ProjectedWorkFact>>,
    /// Reverse index: Artifact ID -> owning Work IDs.
    pub artifact_to_works: BTreeMap<String, BTreeSet<String>>,
    /// Reverse index: witness File ID -> owning Work IDs.
    pub file_to_works: BTreeMap<String, BTreeSet<String>>,
    /// Reverse index: Author/Tag/Collection ID -> linked Work IDs.
    pub related_to_works: BTreeMap<String, BTreeSet<String>>,
    pub last_used: u64,
}

impl WorkProjectionState {
    pub(crate) fn insert_work(&mut self, fact: ProjectedWorkFact) {
        let work_id = fact.work_id.clone();
        self.remove_work(&work_id);
        for art_id in &fact.member_summary.artifact_ids {
            self.artifact_to_works
                .entry(art_id.clone())
                .or_default()
                .insert(work_id.clone());
        }
        for file_id in &fact.member_summary.witness_file_ids {
            self.file_to_works
                .entry(file_id.clone())
                .or_default()
                .insert(work_id.clone());
        }
        for rel_id in fact
            .author_ids
            .iter()
            .chain(fact.tag_ids.iter())
            .chain(fact.collection_ids.iter())
        {
            self.related_to_works
                .entry(rel_id.clone())
                .or_default()
                .insert(work_id.clone());
        }
        self.works.insert(work_id, Arc::new(fact));
    }

    pub(crate) fn remove_work(&mut self, work_id: &str) {
        let Some(old) = self.works.remove(work_id) else {
            return;
        };
        for art_id in &old.member_summary.artifact_ids {
            remove_reverse_link(&mut self.artifact_to_works, art_id, work_id);
        }
        for file_id in &old.member_summary.witness_file_ids {
            remove_reverse_link(&mut self.file_to_works, file_id, work_id);
        }
        for rel_id in old
            .author_ids
            .iter()
            .chain(old.tag_ids.iter())
            .chain(old.collection_ids.iter())
        {
            remove_reverse_link(&mut self.related_to_works, rel_id, work_id);
        }
    }

    pub(crate) fn lookup_affected_works_from_reverse_maps(
        &self,
        changed_ids: &BTreeSet<String>,
    ) -> (BTreeSet<String>, BTreeSet<String>) {
        let mut affected = BTreeSet::new();
        let mut member_dirty = BTreeSet::new();
        for id in changed_ids {
            if self.works.contains_key(id) {
                affected.insert(id.clone());
            }
            if let Some(ws) = self.artifact_to_works.get(id) {
                affected.extend(ws.iter().cloned());
                member_dirty.extend(ws.iter().cloned());
            }
            if let Some(ws) = self.file_to_works.get(id) {
                affected.extend(ws.iter().cloned());
                member_dirty.extend(ws.iter().cloned());
            }
            if let Some(ws) = self.related_to_works.get(id) {
                affected.extend(ws.iter().cloned());
            }
        }
        (affected, member_dirty)
    }

    pub(crate) fn snapshot_facts(&self) -> Vec<Arc<ProjectedWorkFact>> {
        self.works.values().cloned().collect()
    }
}

fn remove_reverse_link(map: &mut BTreeMap<String, BTreeSet<String>>, key: &str, owner_id: &str) {
    if let Some(set) = map.get_mut(key) {
        set.remove(owner_id);
        if set.is_empty() {
            map.remove(key);
        }
    }
}

/// Output of an async incremental delta computation ready to apply in-place onto `WorkProjectionState`.
pub(crate) struct WorkProjectionDelta {
    pub read_version: ItemReadVersion,
    pub applied_version: Vec<(u64, u32)>,
    pub upserts: Vec<ProjectedWorkFact>,
    pub removals: Vec<String>,
    pub entities_touched: u64,
}

/// Output of hydrating missing layers for an existing `WorkProjectionState`.
pub(crate) struct WorkLayerBackfill {
    pub added_layers: WorkProjectionLayers,
    pub members: BTreeMap<String, ProjectedWorkMemberSummary>,
    pub authors: BTreeMap<String, (Vec<String>, Vec<String>)>,
    pub tags: BTreeMap<String, (Vec<String>, Vec<String>)>,
    pub collections: BTreeMap<String, (Option<String>, Vec<String>)>,
}

/// Cold build of a `WorkProjectionState` using SQL predicate pushdown + `item_first_related`
/// + bounded concurrency.
pub(crate) async fn build_work_projection_cold(
    library: &Library,
    scope: &ItemQueryScope,
    sql_filter: Option<PushedWorkPredicate>,
    layers: WorkProjectionLayers,
    read_version: &ItemReadVersion,
    applied_version: Vec<(u64, u32)>,
) -> Result<WorkProjectionState, ConnectError> {
    let extra_predicate = sql_filter
        .as_ref()
        .map(PushedWorkPredicate::to_item_predicate);
    let raw_works = batch::fetch_items_of_type(
        library,
        scope,
        WORK_TYPE,
        extra_predicate,
        &ALL_WORK_DISPLAY_PATHS,
        read_version,
    )
    .await?;

    let mut state = WorkProjectionState {
        read_version: read_version.clone(),
        applied_version,
        sql_filter,
        layers,
        works: BTreeMap::new(),
        artifact_to_works: BTreeMap::new(),
        file_to_works: BTreeMap::new(),
        related_to_works: BTreeMap::new(),
        last_used: 0,
    };

    if raw_works.is_empty() {
        return Ok(state);
    }

    let work_ids: Vec<String> = raw_works.iter().map(|(s, _)| s.id.clone()).collect();
    let backfill =
        fetch_work_layers_for_ids(library, &work_ids, scope, layers, read_version).await?;

    let mut members = backfill.members;
    let mut authors = backfill.authors;
    let mut tags = backfill.tags;
    let mut collections = backfill.collections;

    for (summary, props) in raw_works {
        let work_id = summary.id.clone();
        let mut fact = ProjectedWorkFact::from_summary_and_props(summary, &props);
        if let Some(filter) = &state.sql_filter
            && !filter.matches_scalars(&fact)
        {
            continue;
        }
        if let Some(m) = members.remove(&work_id) {
            fact.member_summary = m;
        }
        if let Some((titles, ids)) = authors.remove(&work_id) {
            fact.authors = titles;
            fact.author_ids = ids;
        }
        if let Some((titles, ids)) = tags.remove(&work_id) {
            fact.tags = titles;
            fact.tag_ids = ids;
        }
        if let Some((col, ids)) = collections.remove(&work_id) {
            fact.collection = col;
            fact.collection_ids = ids;
        }
        state.insert_work(fact);
    }

    Ok(state)
}

/// Hydrate ONLY the requested `missing` layers for an existing projection's Work IDs.
pub(crate) async fn fetch_work_layers_for_ids(
    library: &Library,
    work_ids: &[String],
    scope: &ItemQueryScope,
    layers: WorkProjectionLayers,
    read_version: &ItemReadVersion,
) -> Result<WorkLayerBackfill, ConnectError> {
    if work_ids.is_empty() || !layers.any() {
        return Ok(WorkLayerBackfill {
            added_layers: layers,
            members: BTreeMap::new(),
            authors: BTreeMap::new(),
            tags: BTreeMap::new(),
            collections: BTreeMap::new(),
        });
    }

    let members = if layers.members {
        summarize_work_members_for_index(library, work_ids, scope, read_version).await?
    } else {
        BTreeMap::new()
    };

    let authors = if layers.authors {
        let raw = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            work_ids,
            AUTHORED_RELATION,
            ItemRelationDirection::Incoming,
            None,
            Vec::new(),
            read_version,
        )
        .await?;
        raw.into_iter()
            .map(|(wid, rows)| {
                let titles = extract_sorted_titles(Some(&rows));
                let ids: Vec<String> = rows
                    .into_iter()
                    .map(|r| r.item.id)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                (wid, (titles, ids))
            })
            .collect()
    } else {
        BTreeMap::new()
    };

    let tags = if layers.tags {
        let raw = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            work_ids,
            WORK_TAG_RELATION,
            ItemRelationDirection::Outgoing,
            Some(TAG_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        raw.into_iter()
            .map(|(wid, rows)| {
                let titles = extract_sorted_titles(Some(&rows));
                let ids: Vec<String> = rows
                    .into_iter()
                    .map(|r| r.item.id)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                (wid, (titles, ids))
            })
            .collect()
    } else {
        BTreeMap::new()
    };

    let collections = if layers.collection {
        let raw = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            work_ids,
            IN_COLLECTION_RELATION,
            ItemRelationDirection::Incoming,
            Some(COLLECTION_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        raw.into_iter()
            .map(|(wid, rows)| {
                let col = extract_min_title(Some(&rows));
                let ids: Vec<String> = rows
                    .into_iter()
                    .map(|r| r.item.id)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                (wid, (col, ids))
            })
            .collect()
    } else {
        BTreeMap::new()
    };

    Ok(WorkLayerBackfill {
        added_layers: layers,
        members,
        authors,
        tags,
        collections,
    })
}

/// Compute a minimal incremental `WorkProjectionDelta` from a committed `ItemChangeSummary`,
/// touching ONLY the changed Works/Artifacts/Files instead of rescanning the library.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn compute_work_projection_delta(
    library: &Library,
    scope: &ItemQueryScope,
    summary: &ItemChangeSummary,
    sql_filter: Option<&PushedWorkPredicate>,
    layers: WorkProjectionLayers,
    mut candidate_work_ids: BTreeSet<String>,
    mut member_dirty_work_ids: BTreeSet<String>,
    existing_facts: BTreeMap<String, Arc<ProjectedWorkFact>>,
    read_version: &ItemReadVersion,
    applied_version: Vec<(u64, u32)>,
) -> Result<WorkProjectionDelta, ConnectError> {
    let mut all_changed: BTreeSet<String> = summary.touched_item_ids.clone();
    all_changed.extend(summary.edge_endpoint_ids.iter().cloned());

    if all_changed.is_empty() && candidate_work_ids.is_empty() {
        return Ok(WorkProjectionDelta {
            read_version: read_version.clone(),
            applied_version,
            upserts: Vec::new(),
            removals: Vec::new(),
            entities_touched: 0,
        });
    }

    let changed_list: Vec<String> = all_changed.iter().cloned().collect();
    let mut fetched_changed = batch::fetch_items_by_ids(
        library,
        scope,
        &changed_list,
        &ALL_WORK_DISPLAY_PATHS,
        read_version,
    )
    .await?;

    let mut changed_artifact_ids: BTreeSet<String> = BTreeSet::new();
    let mut changed_file_ids: BTreeSet<String> = BTreeSet::new();
    let mut changed_author_ids: BTreeSet<String> = BTreeSet::new();
    let mut changed_tag_ids: BTreeSet<String> = BTreeSet::new();
    let mut changed_collection_ids: BTreeSet<String> = BTreeSet::new();

    for (id, (item_sum, _)) in &fetched_changed {
        if item_sum.types.iter().any(|t| t == WORK_TYPE) {
            candidate_work_ids.insert(id.clone());
        }
        if item_sum.types.iter().any(|t| t == ARTIFACT_TYPE) {
            changed_artifact_ids.insert(id.clone());
        }
        if item_sum.types.iter().any(|t| t == FILE_TYPE) {
            changed_file_ids.insert(id.clone());
        }
        if layers.authors
            && !item_sum
                .types
                .iter()
                .any(|t| t == WORK_TYPE || t == ARTIFACT_TYPE || t == FILE_TYPE)
        {
            changed_author_ids.insert(id.clone());
        }
        if layers.tags && item_sum.types.iter().any(|t| t == TAG_TYPE) {
            changed_tag_ids.insert(id.clone());
        }
        if layers.collection && item_sum.types.iter().any(|t| t == COLLECTION_TYPE) {
            changed_collection_ids.insert(id.clone());
        }
    }

    // Resolve newly-attached Files -> Artifacts -> Works (only for the tiny changed set!).
    if layers.members && !changed_file_ids.is_empty() {
        let f_list: Vec<String> = changed_file_ids.into_iter().collect();
        let art_by_file = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &f_list,
            ARTIFACT_FILE_RELATION,
            ItemRelationDirection::Incoming,
            Some(ARTIFACT_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in art_by_file.values() {
            for row in rows {
                changed_artifact_ids.insert(row.item.id.clone());
            }
        }
    }

    if layers.members && !changed_artifact_ids.is_empty() {
        let a_list: Vec<String> = changed_artifact_ids.into_iter().collect();
        let work_by_art = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &a_list,
            WORK_ARTIFACT_RELATION,
            ItemRelationDirection::Incoming,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in work_by_art.values() {
            for row in rows {
                candidate_work_ids.insert(row.item.id.clone());
                member_dirty_work_ids.insert(row.item.id.clone());
            }
        }
    }

    if layers.authors && !changed_author_ids.is_empty() {
        let list: Vec<String> = changed_author_ids.into_iter().collect();
        let works = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &list,
            AUTHORED_RELATION,
            ItemRelationDirection::Outgoing,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in works.values() {
            for row in rows {
                candidate_work_ids.insert(row.item.id.clone());
            }
        }
    }
    if layers.tags && !changed_tag_ids.is_empty() {
        let list: Vec<String> = changed_tag_ids.into_iter().collect();
        let works = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &list,
            WORK_TAG_RELATION,
            ItemRelationDirection::Incoming,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in works.values() {
            for row in rows {
                candidate_work_ids.insert(row.item.id.clone());
            }
        }
    }
    if layers.collection && !changed_collection_ids.is_empty() {
        let list: Vec<String> = changed_collection_ids.into_iter().collect();
        let works = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &list,
            IN_COLLECTION_RELATION,
            ItemRelationDirection::Outgoing,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in works.values() {
            for row in rows {
                candidate_work_ids.insert(row.item.id.clone());
            }
        }
    }

    // Any Work directly touching WORK_ARTIFACT or ARTIFACT_FILE edges needs member re-summarization.
    let member_relations_changed = summary.relations.contains(WORK_ARTIFACT_RELATION)
        || summary.relations.contains(ARTIFACT_FILE_RELATION);
    if layers.members {
        for wid in &candidate_work_ids {
            if !existing_facts.contains_key(wid)
                || (member_relations_changed && summary.edge_endpoint_ids.contains(wid))
            {
                member_dirty_work_ids.insert(wid.clone());
            }
        }
    }

    let entities_touched = candidate_work_ids.len() as u64;
    if candidate_work_ids.is_empty() {
        return Ok(WorkProjectionDelta {
            read_version: read_version.clone(),
            applied_version,
            upserts: Vec::new(),
            removals: Vec::new(),
            entities_touched: 0,
        });
    }

    // Fetch live Work summaries/props for any candidate Works not already in `fetched_changed`.
    let missing_work_ids: Vec<String> = candidate_work_ids
        .iter()
        .filter(|id| !fetched_changed.contains_key(*id))
        .cloned()
        .collect();
    if !missing_work_ids.is_empty() {
        let extra = batch::fetch_items_by_ids(
            library,
            scope,
            &missing_work_ids,
            &ALL_WORK_DISPLAY_PATHS,
            read_version,
        )
        .await?;
        fetched_changed.extend(extra);
    }

    let mut live_facts: BTreeMap<String, ProjectedWorkFact> = BTreeMap::new();
    let mut removals = Vec::new();
    for wid in &candidate_work_ids {
        let Some((item_sum, props)) = fetched_changed.remove(wid) else {
            removals.push(wid.clone());
            continue;
        };
        if !item_sum.types.iter().any(|t| t == WORK_TYPE) {
            removals.push(wid.clone());
            continue;
        }
        let fact = ProjectedWorkFact::from_summary_and_props(item_sum, &props);
        if let Some(filter) = sql_filter
            && !filter.matches_scalars(&fact)
        {
            removals.push(wid.clone());
            continue;
        }
        live_facts.insert(wid.clone(), fact);
    }

    // Re-summarize members ONLY for `member_dirty_work_ids` that survived filtering; reuse
    // existing cached `member_summary` for Works whose scalar properties alone changed (e.g. rating!).
    let dirty_member_list: Vec<String> = live_facts
        .keys()
        .filter(|wid| layers.members && member_dirty_work_ids.contains(*wid))
        .cloned()
        .collect();
    let mut fresh_members = if !dirty_member_list.is_empty() {
        summarize_work_members_for_index(library, &dirty_member_list, scope, read_version).await?
    } else {
        BTreeMap::new()
    };

    // Re-fetch authors/tags/collections only when those layers are active on this projection.
    let live_work_ids: Vec<String> = live_facts.keys().cloned().collect();
    let rel_layers = WorkProjectionLayers {
        members: false,
        authors: layers.authors,
        tags: layers.tags,
        collection: layers.collection,
    };
    let mut fresh_rels =
        fetch_work_layers_for_ids(library, &live_work_ids, scope, rel_layers, read_version).await?;

    let mut upserts = Vec::with_capacity(live_facts.len());
    for (wid, mut fact) in live_facts {
        if layers.members {
            if let Some(m) = fresh_members.remove(&wid) {
                fact.member_summary = m;
            } else if !member_dirty_work_ids.contains(&wid)
                && let Some(prev) = existing_facts.get(&wid)
            {
                fact.member_summary = prev.member_summary.clone();
            }
        }
        if layers.authors
            && let Some((titles, ids)) = fresh_rels.authors.remove(&wid)
        {
            fact.authors = titles;
            fact.author_ids = ids;
        }
        if layers.tags
            && let Some((titles, ids)) = fresh_rels.tags.remove(&wid)
        {
            fact.tags = titles;
            fact.tag_ids = ids;
        }
        if layers.collection
            && let Some((col, ids)) = fresh_rels.collections.remove(&wid)
        {
            fact.collection = col;
            fact.collection_ids = ids;
        }
        upserts.push(fact);
    }

    Ok(WorkProjectionDelta {
        read_version: read_version.clone(),
        applied_version,
        upserts,
        removals,
        entities_touched,
    })
}

/// Evaluate `query` purely in-memory over a slice of `ProjectedWorkFact`s to build sorted `IndexedRow`s.
pub(crate) fn index_works_from_facts(
    facts: &[Arc<ProjectedWorkFact>],
    query: &AppViewQuery,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let tz = resolve_group_tz(query)?;
    let needs_published = query_references_field(query, "work.publishedAt");
    let needs_content_created = query_references_field(query, "work.contentCreated");
    let needs_import_time = query_references_field(query, "work.latestImport")
        || query_references_field(query, "work.importDay");

    let mut indexed = Vec::with_capacity(facts.len());
    for fact in facts {
        let latest_import_ms = needs_import_time
            .then(|| fact.member_summary.resolve_latest_import_ms(&tz))
            .flatten();
        let import_day = latest_import_ms.and_then(|ms| format_day_in_tz(ms, &tz));
        let published_at_ms = needs_published
            .then(|| fact.resolve_published_ms(&tz))
            .flatten();
        let content_created_ms = needs_content_created
            .then(|| fact.resolve_content_created_ms(&tz))
            .flatten();

        let view = WorkEvalView {
            fact,
            latest_import_ms,
            import_day,
            published_at_ms,
            content_created_ms,
        };
        if let Some(pred) = &query.predicate
            && !eval_work_predicate(&view, pred)?
        {
            continue;
        }
        let (group_segments, sort_keys) = build_work_sort_and_groups(&view, query);
        indexed.push(IndexedRow {
            row_id: fact.work_id.clone(),
            target: IndexedRowTarget::Work,
            group_segments,
            sort_keys,
        });
    }
    Ok(indexed)
}

/// Fallback one-shot Phase 1 index build (used when no local `Owner` is attached, e.g.
/// `Library::new(Client::direct(owner), ...)` without `Library::local`), still benefiting
/// from SQL predicate pushdown, `item_first_related`, and bounded concurrency.
pub(crate) async fn index_works_direct(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let sql_filter = query
        .predicate
        .as_ref()
        .and_then(PushedWorkPredicate::from_app_predicate);
    let layers = WorkProjectionLayers::from_query(query);
    let state =
        build_work_projection_cold(library, scope, sql_filter, layers, read_version, Vec::new())
            .await?;
    let facts = state.snapshot_facts();
    index_works_from_facts(&facts, query)
}

/// Summarize visible content Artifact/File member facts per Work using `item_first_related`
/// (returning at most 1 live File witness per Artifact instead of enumerating 800,000 File
/// assertion payloads!), falling back to full assertions ONLY for the rare Artifacts whose
/// first witness is invalid/out-of-scope or that lack an explicit `MEDIA_KIND` property.
async fn summarize_work_members_for_index(
    library: &Library,
    work_ids: &[String],
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, ProjectedWorkMemberSummary>, ConnectError> {
    let work_artifacts = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        work_ids,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Outgoing,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;
    if work_artifacts.is_empty() {
        return Ok(BTreeMap::new());
    }

    let mut artifact_ids_set = BTreeSet::new();
    for rows in work_artifacts.values() {
        for row in rows {
            artifact_ids_set.insert(row.item.id.clone());
        }
    }
    let artifact_id_list: Vec<String> = artifact_ids_set.into_iter().collect();

    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &artifact_id_list,
        &ALL_ARTIFACT_INDEX_PATHS,
        read_version,
    )
    .await?;

    // Cover and auxiliary artifacts never affect member counts, import instants, media kind, or duration.
    let content_artifact_ids: Vec<String> = artifact_id_list
        .into_iter()
        .filter(|art_id| {
            let role = artifact_props
                .get(art_id)
                .and_then(|p| p.get(MEDIA_ROLE))
                .and_then(Value::as_str);
            !is_work_non_content_role(role)
        })
        .collect();

    if content_artifact_ids.is_empty() {
        // Still record reverse artifact_ids (e.g. covers) so role edits invalidate the Work!
        let mut summaries = BTreeMap::new();
        for (work_id, art_edges) in work_artifacts {
            let artifact_ids: Vec<String> = art_edges
                .into_iter()
                .map(|e| e.item.id)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            summaries.insert(
                work_id,
                ProjectedWorkMemberSummary {
                    artifact_ids,
                    ..Default::default()
                },
            );
        }
        return Ok(summaries);
    }

    // Fast path: 1 SQL witness File per content Artifact via `item_first_related` (bounded concurrency 8).
    let first_files = batch::fetch_first_related_batched(
        library,
        &content_artifact_ids,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        read_version,
    )
    .await?;

    // If `scope` is restricted, verify witness File IDs in scope in one batched pass.
    let witness_in_scope: BTreeSet<String> = if *scope == ItemQueryScope::All {
        BTreeSet::new()
    } else {
        let candidate_witnesses: Vec<String> = first_files
            .values()
            .filter_map(|opt| opt.as_ref().map(|s| s.id.clone()))
            .collect();
        batch::filter_ids_in_scope(library, scope, &candidate_witnesses, read_version).await?
    };

    // Determine which content Artifacts are immediately confirmed valid vs need full assertion fallback:
    // Fallback is ONLY needed when:
    //  a) `first_related` returned a target whose `kind != File` or `file.is_none()` or out-of-scope
    //     (because a second bound representation might still be valid in scope!), OR
    //  b) `a_props` lacks an explicit `MEDIA_KIND` (so we must pick the canonical primary representation's MIME!).
    let mut confirmed_witness_by_artifact: BTreeMap<String, String> = BTreeMap::new();
    let mut fallback_artifacts: Vec<String> = Vec::new();
    for art_id in &content_artifact_ids {
        let Some(Some(target)) = first_files.get(art_id) else {
            continue;
        };
        let has_valid_file = target.kind == ItemContentKind::File && target.file.is_some();
        let in_scope = *scope == ItemQueryScope::All || witness_in_scope.contains(&target.id);
        let has_explicit_media_kind = artifact_props
            .get(art_id)
            .and_then(|p| p.get(MEDIA_KIND))
            .and_then(Value::as_str)
            .is_some();

        if has_valid_file && in_scope && has_explicit_media_kind {
            confirmed_witness_by_artifact.insert(art_id.clone(), target.id.clone());
        } else {
            fallback_artifacts.push(art_id.clone());
        }
    }

    let fallback_files = if fallback_artifacts.is_empty() {
        BTreeMap::new()
    } else {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &fallback_artifacts,
            ARTIFACT_FILE_RELATION,
            ItemRelationDirection::Outgoing,
            Some(FILE_TYPE),
            Vec::new(),
            read_version,
        )
        .await?
    };

    let mut summaries = BTreeMap::new();
    for (work_id, art_edges) in work_artifacts {
        let mut seen_artifacts = BTreeSet::new();
        let mut witness_files = BTreeSet::new();
        let mut summary = ProjectedWorkMemberSummary::default();

        for art_edge in art_edges {
            let art_id = &art_edge.item.id;
            if !seen_artifacts.insert(art_id.clone()) {
                continue;
            }
            let a_props = artifact_props.get(art_id);
            let media_role = a_props
                .and_then(|p| p.get(MEDIA_ROLE))
                .and_then(Value::as_str);
            if is_work_non_content_role(media_role) {
                continue;
            }

            let (valid, inferred_mime) =
                if let Some(witness_id) = confirmed_witness_by_artifact.get(art_id) {
                    witness_files.insert(witness_id.clone());
                    (true, None)
                } else if let Some(file_edges) = fallback_files.get(art_id) {
                    if let Some((primary_file_id, primary_mime)) =
                        select_primary_file_id_and_mime(file_edges, a_props)
                    {
                        for f in file_edges {
                            witness_files.insert(f.item.id.clone());
                        }
                        witness_files.insert(primary_file_id.to_owned());
                        (true, Some(primary_mime))
                    } else {
                        (false, None)
                    }
                } else {
                    (false, None)
                };

            if !valid {
                continue;
            }

            summary.media_count += 1;
            if let Some(p) = a_props {
                match extract_artifact_import_raw(p) {
                    ArtifactImportRaw::InstantMs(ms) => {
                        summary.max_import_instant_ms =
                            Some(summary.max_import_instant_ms.map_or(ms, |cur| cur.max(ms)));
                    }
                    ArtifactImportRaw::CivilDays(days) => {
                        summary.max_import_civil_days = Some(
                            summary
                                .max_import_civil_days
                                .map_or(days, |cur| cur.max(days)),
                        );
                    }
                    ArtifactImportRaw::None => {}
                }
            }
            let kind = a_props
                .and_then(|p| p.get(MEDIA_KIND))
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| inferred_mime.and_then(infer_media_kind_from_mime));
            match kind.as_deref() {
                Some("video") => summary.has_video = true,
                Some("image" | "image_set") => summary.has_image = true,
                _ => {}
            }
            if let Some(dur) = a_props
                .and_then(|p| p.get(DURATION_MS))
                .and_then(Value::as_i64)
            {
                summary.duration_ms = Some(summary.duration_ms.unwrap_or(0).saturating_add(dur));
            }
        }
        summary.artifact_ids = seen_artifacts.into_iter().collect();
        summary.witness_file_ids = witness_files.into_iter().collect();
        summaries.insert(work_id, summary);
    }

    Ok(summaries)
}

enum ArtifactImportRaw {
    InstantMs(i64),
    CivilDays(i64),
    None,
}

fn extract_artifact_import_raw(props: &ItemProperties) -> ArtifactImportRaw {
    for field in [TimeField::LatestImport, TimeField::FirstImport] {
        if let Some(ms) = props.get(field.property()).and_then(Value::as_i64) {
            return ArtifactImportRaw::InstantMs(ms);
        }
        if let Some(days) = props.get(field.civil_property()).and_then(Value::as_i64) {
            return ArtifactImportRaw::CivilDays(days);
        }
    }
    ArtifactImportRaw::None
}

// ============================================================================
// Phase 2: Bounded Page Hydration
// ============================================================================

/// Phase 2: Hydrate full `AggregatedWork` rows (display properties, Artifacts, File
/// representations, cover, and requested presentation/display relations) ONLY for the
/// selected page window (`<= 128` rows).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn hydrate_works_page(
    library: &Library,
    query: &AppViewQuery,
    presentation: &ViewPresentation,
    extra_display_fields: &[String],
    scope: &ItemQueryScope,
    page_rows: &[IndexedRow],
    read_version: &ItemReadVersion,
) -> Result<Vec<ViewResultRow>, ConnectError> {
    if page_rows.is_empty() {
        return Ok(Vec::new());
    }
    let tz = resolve_group_tz(query)?;

    let page_work_ids: Vec<String> = page_rows
        .iter()
        .map(|row| match &row.target {
            IndexedRowTarget::Work => Ok(row.row_id.clone()),
            _ => Err(ConnectError::internal("expected Work indexed row target")),
        })
        .collect::<Result<Vec<_>, _>>()?;

    // 1. Hydrate Work summaries and all display properties ONLY for selected page Works.
    let mut works_by_id = batch::fetch_items_by_ids(
        library,
        scope,
        &page_work_ids,
        &ALL_WORK_DISPLAY_PATHS,
        read_version,
    )
    .await?;

    // 2. Batch-fetch scoped Work -> Artifact edges ONLY for selected page Works.
    let work_artifacts = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &page_work_ids,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Outgoing,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut page_artifact_ids = BTreeSet::new();
    let mut artifact_titles: BTreeMap<String, String> = BTreeMap::new();
    for rows in work_artifacts.values() {
        for row in rows {
            page_artifact_ids.insert(row.item.id.clone());
            artifact_titles.insert(row.item.id.clone(), row.item.title.clone());
        }
    }
    let page_artifact_list: Vec<String> = page_artifact_ids.into_iter().collect();

    // 3. Hydrate full Artifact properties ONLY for selected page Artifacts.
    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &page_artifact_list,
        &ALL_ARTIFACT_DISPLAY_PATHS,
        read_version,
    )
    .await?;

    // 4. Batch-fetch scoped Artifact -> File edges ONLY for selected page Artifacts.
    let artifact_files = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &page_artifact_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    // 5. Hydrate Authors, Tags, Collections ONLY for selected page Works whenever referenced
    //    by query predicates/groups/orders OR requested as presentation/inspector/display fields.
    let hydrate_authors = query_references_field(query, "work.authors")
        || presentation_requests_field(presentation, extra_display_fields, "work.authors");
    let hydrate_tags = query_references_field(query, "work.tags")
        || presentation_requests_field(presentation, extra_display_fields, "work.tags");
    let hydrate_collection = query_references_field(query, "work.collection")
        || presentation_requests_field(presentation, extra_display_fields, "work.collection");

    let authors_by_work = if hydrate_authors {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &page_work_ids,
            AUTHORED_RELATION,
            ItemRelationDirection::Incoming,
            None,
            Vec::new(),
            read_version,
        )
        .await?
    } else {
        BTreeMap::new()
    };
    let tags_by_work = if hydrate_tags {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &page_work_ids,
            WORK_TAG_RELATION,
            ItemRelationDirection::Outgoing,
            Some(TAG_TYPE),
            Vec::new(),
            read_version,
        )
        .await?
    } else {
        BTreeMap::new()
    };
    let collections_by_work = if hydrate_collection {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &page_work_ids,
            IN_COLLECTION_RELATION,
            ItemRelationDirection::Incoming,
            Some(COLLECTION_TYPE),
            Vec::new(),
            read_version,
        )
        .await?
    } else {
        BTreeMap::new()
    };

    // 6. Assemble full `AggregatedWork` rows in exact selected page order using unified member ordering.
    let mut result_rows = Vec::with_capacity(page_rows.len());
    for row in page_rows {
        let IndexedRowTarget::Work = &row.target else {
            return Err(ConnectError::internal("expected Work indexed row target"));
        };
        let work_id = &row.row_id;
        let Some((summary, props)) = works_by_id.remove(work_id) else {
            return Err(ConnectError::aborted(
                "library version changed during work page hydration",
            ));
        };

        let assembled = assemble_work_media(
            work_artifacts.get(work_id),
            &artifact_titles,
            &artifact_props,
            &artifact_files,
            &tz,
        );
        let import_day = assembled
            .latest_import_ms
            .and_then(|ms| format_day_in_tz(ms, &tz));
        let media_count = assembled.members.len() as u64;

        let work = AggregatedWork {
            work_id: work_id.clone(),
            title: summary.title,
            source_provider: props
                .get(SOURCE_PROVIDER)
                .and_then(Value::as_str)
                .map(str::to_owned),
            rating100: props.get(RATING100).and_then(Value::as_i64),
            latest_import_ms: assembled.latest_import_ms,
            import_day,
            published_at_ms: resolve_time_field_ms(&props, TimeField::Published, &tz),
            content_created_ms: resolve_time_field_ms(&props, TimeField::ContentCreated, &tz),
            has_video: assembled.has_video,
            has_image: assembled.has_image,
            media_count,
            duration_ms: assembled.total_duration_ms,
            is_paid: props.get(IS_PAID).and_then(Value::as_bool),
            visibility: props
                .get(VISIBILITY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            summary: props
                .get(SUMMARY_PROPERTY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            user_note: props
                .get(USER_NOTE_PROPERTY)
                .and_then(Value::as_str)
                .map(str::to_owned),
            authors: extract_sorted_titles(authors_by_work.get(work_id)),
            tags: extract_sorted_titles(tags_by_work.get(work_id)),
            collection: extract_min_title(collections_by_work.get(work_id)),
            cover: assembled.cover,
            members: assembled.members,
        };

        result_rows.push(ViewResultRow {
            row_id: row.row_id.clone(),
            group_path: row
                .group_segments
                .iter()
                .map(|s| s.group_key.clone())
                .collect(),
            sort_keys: row.sort_keys.clone(),
            payload: ViewRowPayload::Work(Box::new(work)),
        });
    }

    Ok(result_rows)
}

// ============================================================================
// Helpers: time resolution, evaluation, grouping, sorting
// ============================================================================

struct WorkEvalView<'a> {
    fact: &'a ProjectedWorkFact,
    latest_import_ms: Option<i64>,
    import_day: Option<String>,
    published_at_ms: Option<i64>,
    content_created_ms: Option<i64>,
}

fn resolve_tz_by_name(tz_name: &str) -> Result<jiff::tz::TimeZone, ConnectError> {
    jiff::tz::TimeZoneDatabase::bundled()
        .get(tz_name)
        .map_err(|_| ConnectError::invalid_argument(format!("invalid group timezone `{tz_name}`")))
}

fn resolve_group_tz(query: &AppViewQuery) -> Result<jiff::tz::TimeZone, ConnectError> {
    resolve_tz_by_name(query.effective_group_tz())
}

fn select_primary_file_id_and_mime<'a>(
    file_edges: &'a [ItemAssertion],
    a_props: Option<&ItemProperties>,
) -> Option<(&'a str, &'a str)> {
    type RepRank<'b> = (u8, u8, u8, &'b str);
    let mut best: Option<(RepRank<'a>, &'a str, &'a str)> = None;
    for f_edge in file_edges {
        if f_edge.item.kind != ItemContentKind::File {
            continue;
        }
        let Some(file) = f_edge.item.file.as_ref() else {
            continue;
        };
        let variant_key = f_edge
            .edge
            .properties
            .get(VARIANT_KEY)
            .and_then(Value::as_str);
        let is_preferred = f_edge
            .edge
            .properties
            .get(IS_PREFERRED)
            .and_then(Value::as_bool);
        let edge_role = f_edge
            .edge
            .properties
            .get(MEDIA_ROLE)
            .and_then(Value::as_str)
            .or_else(|| {
                a_props
                    .and_then(|p| p.get(MEDIA_ROLE))
                    .and_then(Value::as_str)
            });
        let rank = work_representation_rank(
            is_preferred,
            edge_role,
            variant_key,
            f_edge.edge.id.as_str(),
        );
        if best.is_none_or(|(best_rank, _, _)| rank < best_rank) {
            best = Some((rank, f_edge.item.id.as_str(), file.media_type.as_str()));
        }
    }
    best.map(|(_, id, mime)| (id, mime))
}

fn extract_sorted_titles(rows: Option<&Vec<ItemAssertion>>) -> Vec<String> {
    rows.map(|rows| {
        let mut set = BTreeSet::new();
        for r in rows {
            if !r.item.title.is_empty() {
                set.insert(r.item.title.clone());
            }
        }
        set.into_iter().collect()
    })
    .unwrap_or_default()
}

fn extract_min_title(rows: Option<&Vec<ItemAssertion>>) -> Option<String> {
    rows.and_then(|rows| {
        rows.iter()
            .map(|r| r.item.title.clone())
            .filter(|t| !t.is_empty())
            .min()
    })
}

fn build_work_sort_and_groups(
    work: &WorkEvalView<'_>,
    query: &AppViewQuery,
) -> (Vec<GroupSegment>, Vec<CursorSortKey>) {
    let mut group_segments = Vec::with_capacity(query.groups.len());
    let mut sort_keys = Vec::new();
    let mut parent_stable_ids: Vec<String> = Vec::new();

    for (lvl, group_field) in query.groups.iter().enumerate() {
        let scope_prefix = &query.groups[..lvl];
        let (g_key, g_label, g_present) = work_group_key(work, group_field);
        let parent_refs: Vec<&str> = parent_stable_ids.iter().map(String::as_str).collect();

        let scope_orders: Vec<_> = query
            .orders
            .iter()
            .filter(|o| o.scope.as_slice() == scope_prefix)
            .collect();

        if scope_orders.is_empty() {
            if group_field == "work.importDay" {
                sort_keys.push(CursorSortKey::text(
                    OrderDirection::Desc,
                    g_present.then(|| g_key.clone()),
                ));
            } else {
                sort_keys.push(CursorSortKey::text(
                    OrderDirection::Asc,
                    g_present.then(|| g_key.clone()),
                ));
            }
        } else {
            for order in scope_orders {
                match &order.kind {
                    OrderKind::Field { field, direction } => {
                        if field == "work.importDay" || field == "work.latestImport" {
                            sort_keys.push(CursorSortKey::text(
                                *direction,
                                g_present.then(|| g_key.clone()),
                            ));
                        } else {
                            sort_keys.push(work_field_sort_key(work, field, *direction));
                        }
                    }
                    OrderKind::Random { seed } => {
                        let hex = canonical_random_key_hex(seed, &parent_refs, &g_key);
                        sort_keys.push(CursorSortKey::random_hash(hex));
                    }
                }
            }
        }
        // Deterministic group tie-break (missing group always last).
        sort_keys.push(CursorSortKey::text(
            OrderDirection::Asc,
            g_present.then(|| g_key.clone()),
        ));

        group_segments.push(GroupSegment {
            group_field: group_field.clone(),
            group_key: g_key.clone(),
            label: g_label,
        });
        parent_stable_ids.push(g_key);
    }

    // Leaf-level ordering within `query.groups`.
    let leaf_orders: Vec<_> = query
        .orders
        .iter()
        .filter(|o| o.scope.as_slice() == query.groups.as_slice())
        .collect();
    let parent_refs: Vec<&str> = parent_stable_ids.iter().map(String::as_str).collect();
    for order in leaf_orders {
        match &order.kind {
            OrderKind::Field { field, direction } => {
                sort_keys.push(work_field_sort_key(work, field, *direction));
            }
            OrderKind::Random { seed } => {
                let hex = canonical_random_key_hex(seed, &parent_refs, &work.fact.work_id);
                sort_keys.push(CursorSortKey::random_hash(hex));
            }
        }
    }
    // Final deterministic tie-breaker: `work_id ASC`.
    sort_keys.push(CursorSortKey::text(
        OrderDirection::Asc,
        Some(work.fact.work_id.clone()),
    ));

    (group_segments, sort_keys)
}

/// Resolve an Artifact's authoritative import instant:
/// strictly `LatestImport` (instant then civil day), falling back to `FirstImport`
/// (instant then civil day). NEVER falls back to filesystem mtime, sync time, or wall clock.
pub(crate) fn resolve_artifact_import_ms(
    props: &ItemProperties,
    tz: &jiff::tz::TimeZone,
) -> Option<i64> {
    resolve_time_field_ms(props, TimeField::LatestImport, tz)
        .or_else(|| resolve_time_field_ms(props, TimeField::FirstImport, tz))
}

fn resolve_time_field_ms(
    props: &ItemProperties,
    field: TimeField,
    tz: &jiff::tz::TimeZone,
) -> Option<i64> {
    if let Some(ms) = props.get(field.property()).and_then(Value::as_i64) {
        return Some(ms);
    }
    if let Some(days) = props.get(field.civil_property()).and_then(Value::as_i64) {
        return civil_days_to_midnight_ms(days, tz);
    }
    None
}

pub(crate) fn civil_days_to_midnight_ms(
    days_since_epoch: i64,
    tz: &jiff::tz::TimeZone,
) -> Option<i64> {
    let base = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?
        .checked_add_signed(chrono::Duration::days(days_since_epoch))?;
    use chrono::Datelike;
    let date = jiff::civil::Date::new(
        i16::try_from(base.year()).ok()?,
        i8::try_from(base.month()).ok()?,
        i8::try_from(base.day()).ok()?,
    )
    .ok()?;
    let zoned = date.at(0, 0, 0, 0).to_zoned(tz.clone()).ok()?;
    Some(zoned.timestamp().as_millisecond())
}

pub(crate) fn format_day_in_tz(utc_ms: i64, tz: &jiff::tz::TimeZone) -> Option<String> {
    let ts = jiff::Timestamp::from_millisecond(utc_ms).ok()?;
    let d = ts.to_zoned(tz.clone()).date();
    Some(format!("{:04}-{:02}-{:02}", d.year(), d.month(), d.day()))
}

fn extract_original_name(props: &ItemProperties) -> Option<String> {
    let raw = props.get(PRESENTATION_FACTS)?;
    let parsed: PresentationFacts = serde_json::from_value(raw.clone()).ok()?;
    parsed.original_name
}

fn infer_media_kind_from_mime(mime: &str) -> Option<String> {
    if mime.starts_with("video/") {
        Some("video".into())
    } else if mime.starts_with("image/") {
        Some("image".into())
    } else if mime.starts_with("audio/") {
        Some("audio".into())
    } else {
        None
    }
}

pub(crate) fn query_references_field(query: &AppViewQuery, field: &str) -> bool {
    if query.groups.iter().any(|g| g == field) {
        return true;
    }
    if query
        .orders
        .iter()
        .any(|o| matches!(&o.kind, OrderKind::Field { field: f, .. } if f == field))
    {
        return true;
    }
    if let Some(pred) = &query.predicate
        && predicate_references_field(pred, field)
    {
        return true;
    }
    false
}

fn presentation_requests_field(
    presentation: &ViewPresentation,
    extra_display_fields: &[String],
    field: &str,
) -> bool {
    presentation.fields.iter().any(|f| f.key == field)
        || presentation.inspector.iter().any(|k| k == field)
        || extra_display_fields.iter().any(|k| k == field)
}

fn predicate_references_field(pred: &AppPredicate, field: &str) -> bool {
    match pred {
        AppPredicate::All(a) => a.all.iter().any(|c| predicate_references_field(c, field)),
        AppPredicate::Any(a) => a.any.iter().any(|c| predicate_references_field(c, field)),
        AppPredicate::Not(n) => predicate_references_field(&n.not, field),
        AppPredicate::TimeRange(r) => r.time_range.field == field,
        AppPredicate::Field(fp) => fp.field == field,
    }
}

fn work_group_key(work: &WorkEvalView<'_>, field: &str) -> (String, String, bool) {
    let fact = work.fact;
    match field {
        "work.importDay" => match &work.import_day {
            Some(day) => (day.clone(), day.clone(), true),
            None => (
                UNKNOWN_DATE_GROUP_KEY.into(),
                UNKNOWN_DATE_GROUP_KEY.into(),
                false,
            ),
        },
        "work.source" | "work.sourceProvider" => match &fact.source_provider {
            Some(s) => (s.clone(), s.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.rating100" => match fact.rating100 {
            Some(r) => (format!("{r:03}"), format!("{r}"), true),
            None => ("unrated".into(), "unrated".into(), false),
        },
        "work.hasVideo" => {
            let s = if fact.member_summary.has_video {
                "true"
            } else {
                "false"
            };
            (s.into(), s.into(), true)
        }
        "work.hasImage" => {
            let s = if fact.member_summary.has_image {
                "true"
            } else {
                "false"
            };
            (s.into(), s.into(), true)
        }
        "work.isPaid" => match fact.is_paid {
            Some(b) => (b.to_string(), b.to_string(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.visibility" => match &fact.visibility {
            Some(v) => (v.clone(), v.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.collection" => match &fact.collection {
            Some(c) => (c.clone(), c.clone(), true),
            None => ("none".into(), "none".into(), false),
        },
        "work.authors" => match fact.authors.first() {
            Some(a) => (a.clone(), a.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.tags" => match fact.tags.first() {
            Some(t) => (t.clone(), t.clone(), true),
            None => ("untagged".into(), "untagged".into(), false),
        },
        "work.title" => (fact.title.clone(), fact.title.clone(), true),
        _ => ("unknown".into(), "unknown".into(), false),
    }
}

fn work_field_sort_key(
    work: &WorkEvalView<'_>,
    field: &str,
    direction: OrderDirection,
) -> CursorSortKey {
    let fact = work.fact;
    match field {
        "work.id" => CursorSortKey::text(direction, Some(fact.work_id.clone())),
        "work.title" => CursorSortKey::text(direction, Some(fact.title.clone())),
        "work.source" | "work.sourceProvider" => {
            CursorSortKey::text(direction, fact.source_provider.clone())
        }
        "work.rating100" => CursorSortKey::int(direction, fact.rating100),
        "work.latestImport" => CursorSortKey::int(direction, work.latest_import_ms),
        "work.importDay" => CursorSortKey::text(direction, work.import_day.clone()),
        "work.publishedAt" => CursorSortKey::int(direction, work.published_at_ms),
        "work.contentCreated" => CursorSortKey::int(direction, work.content_created_ms),
        "work.hasVideo" => CursorSortKey::boolean(direction, Some(fact.member_summary.has_video)),
        "work.hasImage" => CursorSortKey::boolean(direction, Some(fact.member_summary.has_image)),
        "work.mediaCount" => CursorSortKey::int(
            direction,
            i64::try_from(fact.member_summary.media_count).ok(),
        ),
        "work.durationMs" => CursorSortKey::int(direction, fact.member_summary.duration_ms),
        "work.isPaid" => CursorSortKey::boolean(direction, fact.is_paid),
        "work.visibility" => CursorSortKey::text(direction, fact.visibility.clone()),
        "work.collection" => CursorSortKey::text(direction, fact.collection.clone()),
        _ => CursorSortKey::text(direction, None),
    }
}

fn eval_work_predicate(work: &WorkEvalView<'_>, pred: &AppPredicate) -> Result<bool, ConnectError> {
    match pred {
        AppPredicate::All(a) => {
            for child in &a.all {
                if !eval_work_predicate(work, child)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        AppPredicate::Any(a) => {
            for child in &a.any {
                if eval_work_predicate(work, child)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        AppPredicate::Not(n) => Ok(!eval_work_predicate(work, &n.not)?),
        AppPredicate::TimeRange(wrapped) => {
            let (start_ms, end_ms) = wrapped.time_range.resolve_bounds()?;
            let ts = match wrapped.time_range.field.as_str() {
                "work.latestImport" => work.latest_import_ms,
                "work.publishedAt" => work.published_at_ms,
                "work.contentCreated" => work.content_created_ms,
                _ => None,
            };
            let Some(val) = ts else {
                return Ok(false);
            };
            Ok(start_ms.is_none_or(|s| val >= s) && end_ms.is_none_or(|e| val < e))
        }
        AppPredicate::Field(fp) => Ok(eval_work_field_predicate(work, fp)),
    }
}

fn eval_work_field_predicate(work: &WorkEvalView<'_>, fp: &FieldPredicate) -> bool {
    let fact = work.fact;
    match fp.field.as_str() {
        "work.id" => eval_text(Some(fact.work_id.as_str()), fp),
        "work.title" => eval_text(Some(fact.title.as_str()), fp),
        "work.source" | "work.sourceProvider" => eval_text(fact.source_provider.as_deref(), fp),
        "work.importDay" => eval_text(work.import_day.as_deref(), fp),
        "work.visibility" => eval_text(fact.visibility.as_deref(), fp),
        "work.collection" => eval_text(fact.collection.as_deref(), fp),
        "work.summary" => eval_text(fact.summary.as_deref(), fp),
        "work.userNote" => eval_text(fact.user_note.as_deref(), fp),
        // Exact integer rating comparison: historical 0 is Present, 79 does NOT satisfy >= 80!
        "work.rating100" => eval_int(fact.rating100, fp),
        "work.latestImport" => eval_int(work.latest_import_ms, fp),
        "work.publishedAt" => eval_int(work.published_at_ms, fp),
        "work.contentCreated" => eval_int(work.content_created_ms, fp),
        "work.mediaCount" => eval_int(i64::try_from(fact.member_summary.media_count).ok(), fp),
        "work.durationMs" => eval_int(fact.member_summary.duration_ms, fp),
        "work.hasVideo" => eval_bool(Some(fact.member_summary.has_video), fp),
        "work.hasImage" => eval_bool(Some(fact.member_summary.has_image), fp),
        "work.isPaid" => eval_bool(fact.is_paid, fp),
        "work.authors" => eval_string_list(&fact.authors, fp),
        "work.tags" => eval_string_list(&fact.tags, fp),
        _ => false,
    }
}

pub(crate) fn eval_int(actual: Option<i64>, fp: &FieldPredicate) -> bool {
    match fp.op {
        FieldOp::Missing => actual.is_none(),
        FieldOp::Present => actual.is_some(),
        FieldOp::Eq => actual.is_some() && fp.value.as_ref().and_then(Value::as_i64) == actual,
        FieldOp::Ne => actual.is_some() && fp.value.as_ref().and_then(Value::as_i64) != actual,
        FieldOp::Gt => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a > b)
        }
        FieldOp::Gte => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a >= b)
        }
        FieldOp::Lt => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a < b)
        }
        FieldOp::Lte => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a <= b)
        }
        FieldOp::In => actual.is_some_and(|a| {
            fp.value
                .as_ref()
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_i64() == Some(a)))
        }),
        FieldOp::Contains => false,
    }
}

pub(crate) fn eval_bool(actual: Option<bool>, fp: &FieldPredicate) -> bool {
    match fp.op {
        FieldOp::Missing => actual.is_none(),
        FieldOp::Present => actual.is_some(),
        FieldOp::Eq => actual.is_some() && fp.value.as_ref().and_then(Value::as_bool) == actual,
        FieldOp::Ne => actual.is_some() && fp.value.as_ref().and_then(Value::as_bool) != actual,
        FieldOp::In => actual.is_some_and(|a| {
            fp.value
                .as_ref()
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_bool() == Some(a)))
        }),
        _ => false,
    }
}

pub(crate) fn eval_text(actual: Option<&str>, fp: &FieldPredicate) -> bool {
    match fp.op {
        FieldOp::Missing => actual.is_none(),
        FieldOp::Present => actual.is_some(),
        FieldOp::Eq => actual.is_some() && fp.value.as_ref().and_then(Value::as_str) == actual,
        FieldOp::Ne => actual.is_some() && fp.value.as_ref().and_then(Value::as_str) != actual,
        FieldOp::Gt => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a > b)
        }
        FieldOp::Gte => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a >= b)
        }
        FieldOp::Lt => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a < b)
        }
        FieldOp::Lte => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a <= b)
        }
        FieldOp::Contains => {
            matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a.contains(b))
        }
        FieldOp::In => actual.is_some_and(|a| {
            fp.value
                .as_ref()
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(a)))
        }),
    }
}

pub(crate) fn eval_string_list(actual: &[String], fp: &FieldPredicate) -> bool {
    match fp.op {
        FieldOp::Missing => actual.is_empty(),
        FieldOp::Present => !actual.is_empty(),
        FieldOp::Eq | FieldOp::Contains => fp
            .value
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|target| actual.iter().any(|s| s == target)),
        FieldOp::Ne => fp
            .value
            .as_ref()
            .and_then(Value::as_str)
            .is_some_and(|target| !actual.iter().any(|s| s == target)),
        FieldOp::In => fp
            .value
            .as_ref()
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .any(|target| actual.iter().any(|s| s == target))
            }),
        _ => false,
    }
}
