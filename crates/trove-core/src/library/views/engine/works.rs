//! Work-level aggregation, scoped grouping, multi-key/random sorting, and predicate
//! evaluation over live visible `Work -> Artifact -> File` graph facts.
//!
//! Executes in two phases:
//! 1. `index_works`: fetches ONLY the properties/relations referenced by predicates, groups,
//!    and orders, builds lightweight `IndexedRow`s, and caches the sorted index per snapshot.
//! 2. `hydrate_works_page`: hydrates full `AggregatedWork` payloads (display properties,
//!    Artifacts, File representations, cover, and requested presentation/display relations)
//!    ONLY for the selected page rows (`<= 128` works), filtering every relation target
//!    through `filter_ids_in_scope()`.

use super::{
    CursorSortKey, GroupSegment, IndexedRow, IndexedRowTarget, ViewResultRow, ViewRowPayload,
    batch, random::canonical_random_key_hex,
};
use crate::library::{
    ItemContentKind, ItemFile, ItemProperties, ItemQueryScope, ItemReadVersion,
    ItemRelationDirection, Library,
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
        ViewPresentation,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, items::ItemAssertion};

const UNKNOWN_DATE_GROUP_KEY: &str = "unknown-date";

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

/// Lightweight per-Work record used strictly during Phase 1 (predicate/group/order indexing)
/// before full page hydration.
struct WorkIndexRecord {
    work_id: String,
    title: String,
    source_provider: Option<String>,
    rating100: Option<i64>,
    latest_import_ms: Option<i64>,
    import_day: Option<String>,
    published_at_ms: Option<i64>,
    content_created_ms: Option<i64>,
    has_video: bool,
    has_image: bool,
    media_count: u64,
    duration_ms: Option<i64>,
    is_paid: Option<bool>,
    visibility: Option<String>,
    summary: Option<String>,
    user_note: Option<String>,
    authors: Vec<String>,
    tags: Vec<String>,
    collection: Option<String>,
}

struct WorkIndexRequirements {
    work_paths: Vec<&'static str>,
    needs_published: bool,
    needs_content_created: bool,
    needs_members: bool,
    needs_import_time: bool,
    needs_media_kind: bool,
    needs_duration: bool,
    needs_authors: bool,
    needs_tags: bool,
    needs_collection: bool,
}

impl WorkIndexRequirements {
    fn from_query(query: &AppViewQuery) -> Self {
        let mut work_paths = Vec::new();
        if query_references_field(query, "work.source")
            || query_references_field(query, "work.sourceProvider")
        {
            work_paths.push(SOURCE_PROVIDER);
        }
        if query_references_field(query, "work.rating100") {
            work_paths.push(RATING100);
        }
        let needs_published = query_references_field(query, "work.publishedAt");
        if needs_published {
            work_paths.push(TimeField::Published.property());
            work_paths.push(TimeField::Published.civil_property());
        }
        let needs_content_created = query_references_field(query, "work.contentCreated");
        if needs_content_created {
            work_paths.push(TimeField::ContentCreated.property());
            work_paths.push(TimeField::ContentCreated.civil_property());
        }
        if query_references_field(query, "work.isPaid") {
            work_paths.push(IS_PAID);
        }
        if query_references_field(query, "work.visibility") {
            work_paths.push(VISIBILITY);
        }
        if query_references_field(query, "work.summary") {
            work_paths.push(SUMMARY_PROPERTY);
        }
        if query_references_field(query, "work.userNote") {
            work_paths.push(USER_NOTE_PROPERTY);
        }

        let needs_import_time = query_references_field(query, "work.latestImport")
            || query_references_field(query, "work.importDay");
        let needs_media_kind = query_references_field(query, "work.hasVideo")
            || query_references_field(query, "work.hasImage");
        let needs_duration = query_references_field(query, "work.durationMs");
        let needs_media_count = query_references_field(query, "work.mediaCount");
        let needs_members =
            needs_import_time || needs_media_kind || needs_duration || needs_media_count;

        Self {
            work_paths,
            needs_published,
            needs_content_created,
            needs_members,
            needs_import_time,
            needs_media_kind,
            needs_duration,
            needs_authors: query_references_field(query, "work.authors"),
            needs_tags: query_references_field(query, "work.tags"),
            needs_collection: query_references_field(query, "work.collection"),
        }
    }
}

#[derive(Default)]
struct WorkMemberSummary {
    latest_import_ms: Option<i64>,
    has_video: bool,
    has_image: bool,
    media_count: u64,
    duration_ms: Option<i64>,
}

/// Phase 1: Build lightweight, scoped `IndexedRow`s for all matching Works using ONLY
/// the fields and relations required by `query` (predicates, groups, and orders).
pub(crate) async fn index_works(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let tz = resolve_group_tz(query)?;
    let reqs = WorkIndexRequirements::from_query(query);

    // 1. Enumerate all visible Works within the authorized scope, hydrating ONLY query-needed props.
    let raw_works = batch::fetch_items_of_type(
        library,
        scope,
        WORK_TYPE,
        None,
        &reqs.work_paths,
        read_version,
    )
    .await?;
    if raw_works.is_empty() {
        return Ok(Vec::new());
    }

    let work_ids: Vec<String> = raw_works.iter().map(|(s, _)| s.id.clone()).collect();

    // 2. Only summarize Artifact/File member facts when `query` references member-derived fields.
    let member_summaries = if reqs.needs_members {
        summarize_work_members_for_index(library, &work_ids, scope, &reqs, &tz, read_version)
            .await?
    } else {
        BTreeMap::new()
    };

    // 3. Only hydrate Authors, Tags, Collections during Phase 1 when referenced by query predicates/groups/orders.
    //    All relation targets are strictly filtered through `filter_ids_in_scope()`.
    let authors_by_work = if reqs.needs_authors {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &work_ids,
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
    let tags_by_work = if reqs.needs_tags {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &work_ids,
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
    let collections_by_work = if reqs.needs_collection {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &work_ids,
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

    // 4. Evaluate Work predicates and construct lightweight group segments + composite sort keys.
    let mut indexed = Vec::with_capacity(raw_works.len());
    for (summary, props) in raw_works {
        let work_id = summary.id;
        let member_sum = member_summaries.get(&work_id);
        let latest_import_ms = member_sum.and_then(|m| m.latest_import_ms);
        let import_day = latest_import_ms.and_then(|ms| format_day_in_tz(ms, &tz));

        let record = WorkIndexRecord {
            work_id: work_id.clone(),
            title: summary.title,
            source_provider: props
                .get(SOURCE_PROVIDER)
                .and_then(Value::as_str)
                .map(str::to_owned),
            rating100: props.get(RATING100).and_then(Value::as_i64),
            latest_import_ms,
            import_day,
            published_at_ms: reqs
                .needs_published
                .then(|| resolve_time_field_ms(&props, TimeField::Published, &tz))
                .flatten(),
            content_created_ms: reqs
                .needs_content_created
                .then(|| resolve_time_field_ms(&props, TimeField::ContentCreated, &tz))
                .flatten(),
            has_video: member_sum.is_some_and(|m| m.has_video),
            has_image: member_sum.is_some_and(|m| m.has_image),
            media_count: member_sum.map_or(0, |m| m.media_count),
            duration_ms: member_sum.and_then(|m| m.duration_ms),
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
            authors: extract_sorted_titles(authors_by_work.get(&work_id)),
            tags: extract_sorted_titles(tags_by_work.get(&work_id)),
            collection: extract_min_title(collections_by_work.get(&work_id)),
        };

        if let Some(pred) = &query.predicate
            && !eval_work_predicate(&record, pred)?
        {
            continue;
        }

        let (group_segments, sort_keys) = build_work_sort_and_groups(&record, query);
        indexed.push(IndexedRow {
            row_id: work_id.clone(),
            target: IndexedRowTarget::Work { work_id },
            group_segments,
            sort_keys,
        });
    }

    Ok(indexed)
}

async fn summarize_work_members_for_index(
    library: &Library,
    work_ids: &[String],
    scope: &ItemQueryScope,
    reqs: &WorkIndexRequirements,
    tz: &jiff::tz::TimeZone,
    read_version: &ItemReadVersion,
) -> Result<BTreeMap<String, WorkMemberSummary>, ConnectError> {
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

    let mut artifact_paths = vec![MEDIA_ROLE];
    if reqs.needs_import_time {
        artifact_paths.push(TimeField::LatestImport.property());
        artifact_paths.push(TimeField::LatestImport.civil_property());
        artifact_paths.push(TimeField::FirstImport.property());
        artifact_paths.push(TimeField::FirstImport.civil_property());
    }
    if reqs.needs_media_kind {
        artifact_paths.push(MEDIA_KIND);
    }
    if reqs.needs_duration {
        artifact_paths.push(DURATION_MS);
    }
    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &artifact_id_list,
        &artifact_paths,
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
            !is_non_content_role(role)
        })
        .collect();
    if content_artifact_ids.is_empty() {
        return Ok(BTreeMap::new());
    }

    let artifact_files = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &content_artifact_ids,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut summaries = BTreeMap::new();
    for (work_id, art_edges) in work_artifacts {
        let mut seen_artifacts = BTreeSet::new();
        let mut summary = WorkMemberSummary::default();
        for art_edge in art_edges {
            let art_id = &art_edge.item.id;
            if !seen_artifacts.insert(art_id.clone()) {
                continue;
            }
            let a_props = artifact_props.get(art_id);
            let media_role = a_props
                .and_then(|p| p.get(MEDIA_ROLE))
                .and_then(Value::as_str);
            if is_non_content_role(media_role) {
                continue;
            }
            let Some(file_edges) = artifact_files.get(art_id) else {
                continue;
            };
            let Some(primary_mime) = select_primary_file_mime(file_edges, a_props) else {
                continue;
            };

            summary.media_count += 1;
            if reqs.needs_import_time
                && let Some(ms) = a_props.and_then(|p| resolve_artifact_import_ms(p, tz))
            {
                summary.latest_import_ms =
                    Some(summary.latest_import_ms.map_or(ms, |cur| cur.max(ms)));
            }
            if reqs.needs_media_kind {
                let kind = a_props
                    .and_then(|p| p.get(MEDIA_KIND))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| infer_media_kind_from_mime(primary_mime));
                match kind.as_deref() {
                    Some("video") => summary.has_video = true,
                    Some("image" | "image_set") => summary.has_image = true,
                    _ => {}
                }
            }
            if reqs.needs_duration
                && let Some(dur) = a_props
                    .and_then(|p| p.get(DURATION_MS))
                    .and_then(Value::as_i64)
            {
                summary.duration_ms = Some(summary.duration_ms.unwrap_or(0).saturating_add(dur));
            }
        }
        summaries.insert(work_id, summary);
    }

    Ok(summaries)
}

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
            IndexedRowTarget::Work { work_id } => Ok(work_id.clone()),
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
    //    All target items are filtered strictly through `filter_ids_in_scope()`.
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

    // 6. Assemble full `AggregatedWork` rows in exact selected page order.
    let mut result_rows = Vec::with_capacity(page_rows.len());
    for row in page_rows {
        let IndexedRowTarget::Work { work_id } = &row.target else {
            return Err(ConnectError::internal("expected Work indexed row target"));
        };
        let Some((summary, props)) = works_by_id.remove(work_id) else {
            return Err(ConnectError::aborted(
                "library version changed during work page hydration",
            ));
        };

        let mut seen_artifacts = BTreeSet::new();
        let mut content_members: Vec<AggregatedWorkMember> = Vec::new();
        let mut cover_candidates: Vec<(Option<i64>, String, WorkRepresentation)> = Vec::new();
        let mut work_latest_import: Option<i64> = None;
        let mut has_video = false;
        let mut has_image = false;
        let mut total_duration_ms: Option<i64> = None;

        if let Some(art_edges) = work_artifacts.get(work_id) {
            for art_edge in art_edges {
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
                    let (pref_rank, role_rank, variant_rank) =
                        representation_rank_tuple(f_edge, a_props);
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
                    .or_else(|| {
                        infer_media_kind_from_mime(&primary_representation.file.media_type)
                    });
                let page_ordinal = a_props
                    .and_then(|p| p.get(PAGE_ORDINAL))
                    .and_then(Value::as_i64);
                let duration_ms = a_props
                    .and_then(|p| p.get(DURATION_MS))
                    .and_then(Value::as_i64);
                let width = a_props.and_then(|p| p.get(WIDTH)).and_then(Value::as_i64);
                let height = a_props.and_then(|p| p.get(HEIGHT)).and_then(Value::as_i64);
                let art_import_ms = a_props.and_then(|p| resolve_artifact_import_ms(p, &tz));

                if media_role.as_deref() == Some("cover") {
                    cover_candidates.push((page_ordinal, art_id.clone(), primary_representation));
                    continue;
                }
                if is_aux_role(media_role.as_deref()) {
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

        // Preserve original Work member order deterministically:
        // page_ordinal ASC (None last), import time ASC (None last), artifact_id ASC.
        fn ord_key(m: &AggregatedWorkMember) -> (bool, i64, bool, i64, &str) {
            (
                m.page_ordinal.is_none(),
                m.page_ordinal.unwrap_or(i64::MAX),
                m.latest_import_ms.is_none(),
                m.latest_import_ms.unwrap_or(i64::MAX),
                m.artifact_id.as_str(),
            )
        }
        content_members.sort_by(|a, b| ord_key(a).cmp(&ord_key(b)));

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

        let import_day = work_latest_import.and_then(|ms| format_day_in_tz(ms, &tz));
        let media_count = content_members.len() as u64;

        let work = AggregatedWork {
            work_id: work_id.clone(),
            title: summary.title,
            source_provider: props
                .get(SOURCE_PROVIDER)
                .and_then(Value::as_str)
                .map(str::to_owned),
            rating100: props.get(RATING100).and_then(Value::as_i64),
            latest_import_ms: work_latest_import,
            import_day,
            published_at_ms: resolve_time_field_ms(&props, TimeField::Published, &tz),
            content_created_ms: resolve_time_field_ms(&props, TimeField::ContentCreated, &tz),
            has_video,
            has_image,
            media_count,
            duration_ms: total_duration_ms,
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
            cover,
            members: content_members,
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

fn resolve_group_tz(query: &AppViewQuery) -> Result<jiff::tz::TimeZone, ConnectError> {
    let tz_name = query.effective_group_tz();
    jiff::tz::TimeZoneDatabase::bundled()
        .get(tz_name)
        .map_err(|_| ConnectError::invalid_argument(format!("invalid group timezone `{tz_name}`")))
}

fn is_aux_role(role: Option<&str>) -> bool {
    matches!(
        role,
        Some("thumbnail" | "subtitle" | "preview" | "metadata" | "appledouble" | "sidecar")
    )
}

fn is_non_content_role(role: Option<&str>) -> bool {
    role == Some("cover") || is_aux_role(role)
}

fn representation_rank_tuple(
    f_edge: &ItemAssertion,
    a_props: Option<&ItemProperties>,
) -> (u8, u8, u8) {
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
        .or_else(|| a_props.and_then(|p| p.get(MEDIA_ROLE)).and_then(Value::as_str));

    let pref_rank = match is_preferred {
        Some(true) => 0,
        None => 1,
        Some(false) => 2,
    };
    let role_rank = match edge_role {
        Some("primary" | "attachment" | "ugoira") | None => 0,
        Some("cover") => 1,
        _ => 2,
    };
    let variant_rank = if variant_key == Some("original") { 0 } else { 1 };
    (pref_rank, role_rank, variant_rank)
}

fn select_primary_file_mime<'a>(
    file_edges: &'a [ItemAssertion],
    a_props: Option<&ItemProperties>,
) -> Option<&'a str> {
    type RepRank<'b> = (u8, u8, u8, &'b str);
    let mut best: Option<(RepRank<'a>, &'a str)> = None;
    for f_edge in file_edges {
        if f_edge.item.kind != ItemContentKind::File {
            continue;
        }
        let Some(file) = f_edge.item.file.as_ref() else {
            continue;
        };
        let (p, r, v) = representation_rank_tuple(f_edge, a_props);
        let rank = (p, r, v, f_edge.edge.id.as_str());
        if best.is_none_or(|(best_rank, _)| rank < best_rank) {
            best = Some((rank, file.media_type.as_str()));
        }
    }
    best.map(|(_, mime)| mime)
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
    work: &WorkIndexRecord,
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
                let hex = canonical_random_key_hex(seed, &parent_refs, &work.work_id);
                sort_keys.push(CursorSortKey::random_hash(hex));
            }
        }
    }
    // Final deterministic tie-breaker: `work_id ASC`.
    sort_keys.push(CursorSortKey::text(
        OrderDirection::Asc,
        Some(work.work_id.clone()),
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

fn civil_days_to_midnight_ms(days_since_epoch: i64, tz: &jiff::tz::TimeZone) -> Option<i64> {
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

fn work_group_key(work: &WorkIndexRecord, field: &str) -> (String, String, bool) {
    match field {
        "work.importDay" => match &work.import_day {
            Some(day) => (day.clone(), day.clone(), true),
            None => (
                UNKNOWN_DATE_GROUP_KEY.into(),
                UNKNOWN_DATE_GROUP_KEY.into(),
                false,
            ),
        },
        "work.source" | "work.sourceProvider" => match &work.source_provider {
            Some(s) => (s.clone(), s.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.rating100" => match work.rating100 {
            Some(r) => (format!("{r:03}"), format!("{r}"), true),
            None => ("unrated".into(), "unrated".into(), false),
        },
        "work.hasVideo" => {
            let s = if work.has_video { "true" } else { "false" };
            (s.into(), s.into(), true)
        }
        "work.hasImage" => {
            let s = if work.has_image { "true" } else { "false" };
            (s.into(), s.into(), true)
        }
        "work.isPaid" => match work.is_paid {
            Some(b) => (b.to_string(), b.to_string(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.visibility" => match &work.visibility {
            Some(v) => (v.clone(), v.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.collection" => match &work.collection {
            Some(c) => (c.clone(), c.clone(), true),
            None => ("none".into(), "none".into(), false),
        },
        "work.authors" => match work.authors.first() {
            Some(a) => (a.clone(), a.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "work.tags" => match work.tags.first() {
            Some(t) => (t.clone(), t.clone(), true),
            None => ("untagged".into(), "untagged".into(), false),
        },
        "work.title" => (work.title.clone(), work.title.clone(), true),
        _ => ("unknown".into(), "unknown".into(), false),
    }
}

fn work_field_sort_key(
    work: &WorkIndexRecord,
    field: &str,
    direction: OrderDirection,
) -> CursorSortKey {
    match field {
        "work.id" => CursorSortKey::text(direction, Some(work.work_id.clone())),
        "work.title" => CursorSortKey::text(direction, Some(work.title.clone())),
        "work.source" | "work.sourceProvider" => {
            CursorSortKey::text(direction, work.source_provider.clone())
        }
        "work.rating100" => CursorSortKey::int(direction, work.rating100),
        "work.latestImport" => CursorSortKey::int(direction, work.latest_import_ms),
        "work.importDay" => CursorSortKey::text(direction, work.import_day.clone()),
        "work.publishedAt" => CursorSortKey::int(direction, work.published_at_ms),
        "work.contentCreated" => CursorSortKey::int(direction, work.content_created_ms),
        "work.hasVideo" => CursorSortKey::boolean(direction, Some(work.has_video)),
        "work.hasImage" => CursorSortKey::boolean(direction, Some(work.has_image)),
        "work.mediaCount" => CursorSortKey::int(direction, i64::try_from(work.media_count).ok()),
        "work.durationMs" => CursorSortKey::int(direction, work.duration_ms),
        "work.isPaid" => CursorSortKey::boolean(direction, work.is_paid),
        "work.visibility" => CursorSortKey::text(direction, work.visibility.clone()),
        "work.collection" => CursorSortKey::text(direction, work.collection.clone()),
        _ => CursorSortKey::text(direction, None),
    }
}

fn eval_work_predicate(
    work: &WorkIndexRecord,
    pred: &AppPredicate,
) -> Result<bool, ConnectError> {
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

fn eval_work_field_predicate(work: &WorkIndexRecord, fp: &FieldPredicate) -> bool {
    match fp.field.as_str() {
        "work.id" => eval_text(Some(work.work_id.as_str()), fp),
        "work.title" => eval_text(Some(work.title.as_str()), fp),
        "work.source" | "work.sourceProvider" => eval_text(work.source_provider.as_deref(), fp),
        "work.importDay" => eval_text(work.import_day.as_deref(), fp),
        "work.visibility" => eval_text(work.visibility.as_deref(), fp),
        "work.collection" => eval_text(work.collection.as_deref(), fp),
        "work.summary" => eval_text(work.summary.as_deref(), fp),
        "work.userNote" => eval_text(work.user_note.as_deref(), fp),
        // Exact integer rating comparison: historical 0 is Present, 79 does NOT satisfy >= 80!
        "work.rating100" => eval_int(work.rating100, fp),
        "work.latestImport" => eval_int(work.latest_import_ms, fp),
        "work.publishedAt" => eval_int(work.published_at_ms, fp),
        "work.contentCreated" => eval_int(work.content_created_ms, fp),
        "work.mediaCount" => eval_int(i64::try_from(work.media_count).ok(), fp),
        "work.durationMs" => eval_int(work.duration_ms, fp),
        "work.hasVideo" => eval_bool(Some(work.has_video), fp),
        "work.hasImage" => eval_bool(Some(work.has_image), fp),
        "work.isPaid" => eval_bool(work.is_paid, fp),
        "work.authors" => eval_string_list(&work.authors, fp),
        "work.tags" => eval_string_list(&work.tags, fp),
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
