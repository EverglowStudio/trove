//! Work-level aggregation, scoped grouping, multi-key/random sorting, and predicate
//! evaluation over live visible `Work -> Artifact -> File` graph facts.

use super::{
    CursorSortKey, FlattenedRow, GroupSegment, ViewRowPayload, batch,
    random::canonical_random_key_hex,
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
    views::{AppPredicate, AppViewQuery, FieldOp, FieldPredicate, OrderDirection, OrderKind},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

const UNKNOWN_DATE_GROUP_KEY: &str = "unknown-date";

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

pub(crate) async fn evaluate_works(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<Vec<FlattenedRow>, ConnectError> {
    let tz_name = query.effective_group_tz();
    let tz = jiff::tz::TimeZoneDatabase::bundled()
        .get(tz_name)
        .map_err(|_| {
            ConnectError::invalid_argument(format!("invalid group timezone `{tz_name}`"))
        })?;

    // 1. Enumerate all visible Works within the authorized scope.
    let work_paths = [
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
    let raw_works =
        batch::fetch_items_of_type(library, scope, WORK_TYPE, None, &work_paths, read_version)
            .await?;
    if raw_works.is_empty() {
        return Ok(Vec::new());
    }

    let work_ids: Vec<String> = raw_works.iter().map(|(s, _)| s.id.clone()).collect();

    // 2. Batch-fetch visible Work -> Artifact edges.
    let work_artifacts = batch::fetch_assertions_batched(
        library,
        &work_ids,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Outgoing,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut candidate_artifact_ids: BTreeSet<String> = BTreeSet::new();
    let mut artifact_titles: BTreeMap<String, String> = BTreeMap::new();
    for rows in work_artifacts.values() {
        for row in rows {
            candidate_artifact_ids.insert(row.item.id.clone());
            artifact_titles.insert(row.item.id.clone(), row.item.title.clone());
        }
    }

    // If scope is constrained (not All), filter artifacts to those authorized inside scope!
    let allowed_artifacts = filter_ids_in_scope(
        library,
        scope,
        &candidate_artifact_ids.into_iter().collect::<Vec<_>>(),
        read_version,
    )
    .await?;
    let allowed_artifact_list: Vec<String> = allowed_artifacts.iter().cloned().collect();

    // 3. Batch-hydrate Artifact properties (`<= 128` owners, `<= 32` paths).
    let artifact_paths = [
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
    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &allowed_artifact_list,
        &artifact_paths,
        read_version,
    )
    .await?;

    // 4. Batch-fetch visible Artifact -> File (`trove:representation`) edges.
    let artifact_files = batch::fetch_assertions_batched(
        library,
        &allowed_artifact_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut candidate_file_ids: BTreeSet<String> = BTreeSet::new();
    for rows in artifact_files.values() {
        for row in rows {
            if row.item.kind == ItemContentKind::File && row.item.file.is_some() {
                candidate_file_ids.insert(row.item.id.clone());
            }
        }
    }
    let allowed_files = filter_ids_in_scope(
        library,
        scope,
        &candidate_file_ids.into_iter().collect::<Vec<_>>(),
        read_version,
    )
    .await?;

    // 5. Optionally hydrate Authors, Tags, Collections if referenced by query/groups/orders.
    let needs_authors = query_references_field(query, "work.authors");
    let needs_tags = query_references_field(query, "work.tags");
    let needs_collection = query_references_field(query, "work.collection");

    let authors_by_work = if needs_authors {
        batch::fetch_assertions_batched(
            library,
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
    let tags_by_work = if needs_tags {
        batch::fetch_assertions_batched(
            library,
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
    let collections_by_work = if needs_collection {
        batch::fetch_assertions_batched(
            library,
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

    // 6. Aggregate each Work over its visible members BEFORE filtering, sorting, or paging.
    let mut aggregated = Vec::with_capacity(raw_works.len());
    for (summary, props) in raw_works {
        let work_id = summary.id.clone();
        let mut seen_artifacts = BTreeSet::new();
        let mut content_members: Vec<AggregatedWorkMember> = Vec::new();
        let mut cover_candidates: Vec<(Option<i64>, String, WorkRepresentation)> = Vec::new();
        let mut work_latest_import: Option<i64> = None;
        let mut has_video = false;
        let mut has_image = false;
        let mut total_duration_ms: Option<i64> = None;

        if let Some(art_edges) = work_artifacts.get(&work_id) {
            for art_edge in art_edges {
                let art_id = &art_edge.item.id;
                if !allowed_artifacts.contains(art_id) || !seen_artifacts.insert(art_id.clone()) {
                    continue;
                }
                let a_props = artifact_props.get(art_id);
                let Some(file_edges) = artifact_files.get(art_id) else {
                    continue;
                };
                let mut reps: Vec<(u8, u8, u8, String, WorkRepresentation)> = Vec::new();
                for f_edge in file_edges {
                    if !allowed_files.contains(&f_edge.item.id)
                        || f_edge.item.kind != ItemContentKind::File
                    {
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
                    let variant_rank = if variant_key.as_deref() == Some("original") {
                        0
                    } else {
                        1
                    };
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
                let art_import_ms = a_props.and_then(|p| resolve_artifact_import_ms(p, &tz));

                let is_cover_role = media_role.as_deref() == Some("cover");
                let is_aux_role = matches!(
                    media_role.as_deref(),
                    Some("thumbnail" | "subtitle" | "preview" | "metadata" | "appledouble" | "sidecar")
                );

                if is_cover_role {
                    cover_candidates.push((page_ordinal, art_id.clone(), primary_representation));
                    continue;
                }
                if is_aux_role {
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
            .or_else(|| content_members.first().map(|m| m.primary_representation.clone()));

        let import_day = work_latest_import.and_then(|ms| format_day_in_tz(ms, &tz));
        let media_count = content_members.len() as u64;

        let authors = authors_by_work
            .get(&work_id)
            .map(|rows| {
                let mut set = BTreeSet::new();
                for r in rows {
                    if !r.item.title.is_empty() {
                        set.insert(r.item.title.clone());
                    }
                }
                set.into_iter().collect()
            })
            .unwrap_or_default();
        let tags = tags_by_work
            .get(&work_id)
            .map(|rows| {
                let mut set = BTreeSet::new();
                for r in rows {
                    if !r.item.title.is_empty() {
                        set.insert(r.item.title.clone());
                    }
                }
                set.into_iter().collect()
            })
            .unwrap_or_default();
        let collection = collections_by_work.get(&work_id).and_then(|rows| {
            rows.iter()
                .map(|r| r.item.title.clone())
                .filter(|t| !t.is_empty())
                .min()
        });

        let work = AggregatedWork {
            work_id,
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
            authors,
            tags,
            collection,
            cover,
            members: content_members,
        };

        // 7. Apply Work predicates AFTER full member aggregation so filters like `hasVideo = true`
        //    always return the complete Work with all its visible images and videos!
        if let Some(pred) = &query.predicate
            && !eval_work_predicate(&work, pred)?
        {
            continue;
        }
        aggregated.push(work);
    }

    // 8. Build multi-level group segments and composite scoped sort keys.
    let mut flattened = Vec::with_capacity(aggregated.len());
    for work in aggregated {
        let mut group_segments = Vec::with_capacity(query.groups.len());
        let mut sort_keys = Vec::new();
        let mut parent_stable_ids: Vec<String> = Vec::new();

        for (lvl, group_field) in query.groups.iter().enumerate() {
            let scope_prefix = &query.groups[..lvl];
            let (g_key, g_label, g_present) = work_group_key(&work, group_field);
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
                                sort_keys.push(work_field_sort_key(&work, field, *direction));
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
                    sort_keys.push(work_field_sort_key(&work, field, *direction));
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

        let row_id = work.work_id.clone();
        flattened.push(FlattenedRow {
            row_id,
            group_segments,
            sort_keys,
            payload: ViewRowPayload::Work(Box::new(work)),
        });
    }

    Ok(flattened)
}

async fn filter_ids_in_scope(
    library: &Library,
    scope: &ItemQueryScope,
    ids: &[String],
    read_version: &ItemReadVersion,
) -> Result<BTreeSet<String>, ConnectError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    if *scope == ItemQueryScope::All {
        return Ok(ids.iter().cloned().collect());
    }
    batch::filter_ids_in_scope(library, scope, ids, read_version).await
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

fn query_references_field(query: &AppViewQuery, field: &str) -> bool {
    if query.groups.iter().any(|g| g == field) {
        return true;
    }
    if query.orders.iter().any(|o| {
        matches!(&o.kind, OrderKind::Field { field: f, .. } if f == field)
    }) {
        return true;
    }
    if let Some(pred) = &query.predicate
        && predicate_references_field(pred, field)
    {
        return true;
    }
    false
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

fn work_group_key(work: &AggregatedWork, field: &str) -> (String, String, bool) {
    match field {
        "work.importDay" => match &work.import_day {
            Some(day) => (day.clone(), day.clone(), true),
            None => (UNKNOWN_DATE_GROUP_KEY.into(), UNKNOWN_DATE_GROUP_KEY.into(), false),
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
    work: &AggregatedWork,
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
        "work.mediaCount" => {
            CursorSortKey::int(direction, i64::try_from(work.media_count).ok())
        }
        "work.durationMs" => CursorSortKey::int(direction, work.duration_ms),
        "work.isPaid" => CursorSortKey::boolean(direction, work.is_paid),
        "work.visibility" => CursorSortKey::text(direction, work.visibility.clone()),
        "work.collection" => CursorSortKey::text(direction, work.collection.clone()),
        _ => CursorSortKey::text(direction, None),
    }
}

pub(crate) fn eval_work_predicate(
    work: &AggregatedWork,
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

fn eval_work_field_predicate(work: &AggregatedWork, fp: &FieldPredicate) -> bool {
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
        FieldOp::Gt => matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a > b),
        FieldOp::Gte => matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a >= b),
        FieldOp::Lt => matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a < b),
        FieldOp::Lte => matches!((actual, fp.value.as_ref().and_then(Value::as_i64)), (Some(a), Some(b)) if a <= b),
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
        FieldOp::Gt => matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a > b),
        FieldOp::Gte => matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a >= b),
        FieldOp::Lt => matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a < b),
        FieldOp::Lte => matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a <= b),
        FieldOp::Contains => matches!((actual, fp.value.as_ref().and_then(Value::as_str)), (Some(a), Some(b)) if a.contains(b)),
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
