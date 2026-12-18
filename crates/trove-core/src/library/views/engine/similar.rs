//! 4-level Similar media hierarchy engine (`similarity` -> `savingsBand` -> `cluster` -> `file`).
//!
//! Enforces:
//! - Exact 4 fixed similarity tiers (`01-exact`..`04-edit-match`).
//! - Exact 5 descending reclaimable-savings bands (`>= 2 GiB`, `500 MiB..2 GiB`, `200..500 MiB`,
//!   `50..200 MiB`, `< 50 MiB`), skipping empty bands.
//! - Strict scope admission (`filter_ids_in_scope`) on ALL candidate Files, Artifacts, and Works
//!   BEFORE hydration and binding construction.
//! - Cluster deduplication by `File ID`, excluding 0-byte, stale, or non-visible bindings,
//!   and hiding clusters with fewer than 2 distinct valid visible files.
//! - Scoped persistent random ordering at any prefix (default `["similarity", "savingsBand"]`)
//!   keeping cluster members strictly contiguous and never crossing bands.
//! - Exact clarity ordering (`clarity_score DESC`, `effective_resolution DESC`, `bitrate_bps DESC`,
//!   `file_size DESC`, `file_id ASC`) preserving original cluster number, clarity rank,
//!   analysis version, and all live visible Work bindings.
//! - Two-phase execution (`index_similar` -> window selection -> `hydrate_similar_page`) so
//!   full cluster/file/binding details are hydrated ONLY for the selected page rows.

use super::{
    CursorSortKey, GroupSegment, IndexedRow, IndexedRowTarget, ViewResultRow, ViewRowPayload,
    batch,
    random::canonical_random_key_hex,
    works::{eval_int, eval_text, query_references_field, resolve_artifact_import_ms},
};
use crate::library::{
    ItemContentKind, ItemFile, ItemProperties, ItemQueryScope, ItemReadVersion,
    ItemRelationDirection, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_MEMBER_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE,
            MEDIA_EFFECTIVE_RESOLUTION, MEDIA_ROLE, RATING100, SIM_ALGO_VERSION, SIM_CLARITY_GRADE,
            SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION,
            SIM_MATCH_NOTE, SIM_MEDIA_KIND, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_BAND, SIM_SAVINGS_BANDS, SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER,
            SIM_TIERS, TimeField, sim_savings_band,
        },
    },
    views::{AppPredicate, AppViewQuery, FieldPredicate, OrderDirection, OrderKind},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, items::ItemAssertion};

const CLUSTER_METADATA_PATHS: [&str; 7] = [
    SIM_TIER,
    SIM_SAVINGS_BAND,
    SIM_RECLAIMABLE_BYTES,
    SIM_CLUSTER_KEY,
    SIM_CLUSTER_NUM,
    SIM_ALGO_VERSION,
    SIM_MEDIA_KIND,
];

const FULL_FILE_ANALYSIS_PATHS: [&str; 5] = [
    MEDIA_BITRATE_BPS,
    MEDIA_CLARITY_SCORE,
    MEDIA_CLARITY_GRADE,
    MEDIA_EFFECTIVE_RESOLUTION,
    MEDIA_ANALYSIS_VERSION,
];

/// Real live visible Work binding associated with a File inside a similarity cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimilarWorkBinding {
    pub work_id: String,
    pub work_title: String,
    pub artifact_id: String,
    pub artifact_title: String,
    pub binding_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
}

/// Preserved cluster-level analysis metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimilarClusterInfo {
    pub cluster_id: String,
    pub cluster_key: String,
    pub cluster_num: i64,
    pub tier: String,
    pub tier_order: i64,
    pub savings_band: String,
    pub savings_band_order: i64,
    pub reclaimable_bytes: u64,
    pub valid_member_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub algo_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_kind: Option<String>,
}

/// One deduplicated, valid visible File row inside a similarity cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimilarMemberRow {
    pub cluster: SimilarClusterInfo,
    pub edge_id: String,
    pub file_id: String,
    pub file_title: String,
    pub file: ItemFile,
    /// Preserved original analysis rank (`trove:sim:rank`), never overwritten by UI shuffle.
    pub original_rank: i64,
    /// Preserved original sort ordinal (`trove:sim:sort_ordinal`).
    pub original_sort_ordinal: i64,
    /// 1-based rank computed by canonical clarity order within the surviving cluster members.
    pub clarity_rank: i64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub effective_resolution: i64,
    pub bitrate_bps: i64,
    pub file_size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub similarity_bps: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analysis_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_import_ms: Option<i64>,
    /// All live visible Work bindings referencing this File (for opening & rating disambiguation).
    pub work_bindings: Vec<SimilarWorkBinding>,
}

#[derive(Clone)]
struct RawCluster {
    cluster_id: String,
    cluster_key: String,
    cluster_num: i64,
    tier: String,
    tier_order: i64,
    savings_band: String,
    savings_band_order: i64,
    reclaimable_bytes: u64,
    algo_version: Option<String>,
    media_kind: Option<String>,
}

/// Lightweight per-member index record used during Phase 1 before full page hydration.
struct SimilarIndexMember<'a> {
    cluster: &'a RawCluster,
    valid_member_count: u64,
    edge_id: String,
    file_id: String,
    file_title: String,
    clarity_rank: i64,
    clarity_score: i64,
    clarity_grade: String,
    effective_resolution: i64,
    bitrate_bps: i64,
    file_size: u64,
    similarity_bps: Option<i64>,
    overlap_ms: Option<i64>,
    analysis_version: Option<String>,
    latest_import_ms: Option<i64>,
    primary_work_title: Option<String>,
    primary_work_rating100: Option<i64>,
}

pub fn tier_order_index(tier: &str) -> Option<i64> {
    SIM_TIERS
        .iter()
        .position(|t| *t == tier)
        .and_then(|i| i64::try_from(i).ok())
}

pub fn savings_band_order_index(band: &str) -> Option<i64> {
    SIM_SAVINGS_BANDS
        .iter()
        .position(|b| *b == band)
        .and_then(|i| i64::try_from(i).ok())
}

fn parse_raw_cluster(cluster_id: String, props: &ItemProperties) -> Option<RawCluster> {
    let tier = props.get(SIM_TIER).and_then(Value::as_str)?;
    let tier_order = tier_order_index(tier)?;
    let reclaimable_opt = props
        .get(SIM_RECLAIMABLE_BYTES)
        .and_then(Value::as_i64)
        .and_then(|v| u64::try_from(v).ok());
    // Prefer exact threshold mapping from `reclaimable_bytes` when available; fall back
    // to stored `SIM_SAVINGS_BAND` only when `reclaimable_bytes` is absent.
    let (reclaimable_bytes, savings_band) = match reclaimable_opt {
        Some(bytes) => (bytes, sim_savings_band(bytes).to_owned()),
        None => {
            let band = props
                .get(SIM_SAVINGS_BAND)
                .and_then(Value::as_str)
                .filter(|b| savings_band_order_index(b).is_some())
                .unwrap_or_else(|| sim_savings_band(0))
                .to_owned();
            (0, band)
        }
    };
    let savings_band_order = savings_band_order_index(&savings_band)?;
    let cluster_num = props
        .get(SIM_CLUSTER_NUM)
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cluster_key = props
        .get(SIM_CLUSTER_KEY)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| format!("G{cluster_num:05}"));
    let algo_version = props.get(SIM_ALGO_VERSION).and_then(value_as_version_string);
    let media_kind = props
        .get(SIM_MEDIA_KIND)
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(RawCluster {
        cluster_id,
        cluster_key,
        cluster_num,
        tier: tier.to_owned(),
        tier_order,
        savings_band,
        savings_band_order,
        reclaimable_bytes,
        algo_version,
        media_kind,
    })
}

fn member_dedupe_rank_key(r: &ItemAssertion) -> (i64, i64, &str) {
    (
        r.edge
            .properties
            .get(SIM_RANK)
            .and_then(Value::as_i64)
            .unwrap_or(i64::MAX),
        r.edge
            .properties
            .get(SIM_SORT_ORDINAL)
            .and_then(Value::as_i64)
            .unwrap_or(i64::MAX),
        r.edge.id.as_str(),
    )
}

/// Phase 1: Build lightweight, strictly scoped `IndexedRow`s for all visible Similar
/// cluster members without hydrating full display bindings for non-selected pages.
pub(crate) async fn index_similar(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let tz = resolve_group_tz(query)?;
    let needs_algo_version = query_references_field(query, "algoVersion");
    let needs_latest_import = query_references_field(query, "file.latestImport");
    let needs_work_rating = query_references_field(query, "work.rating100");

    // 1. Fetch all visible similarity clusters at `read_version`.
    let raw_clusters = batch::fetch_items_of_type(
        library,
        scope,
        SIMILARITY_CLUSTER_TYPE,
        None,
        &CLUSTER_METADATA_PATHS,
        read_version,
    )
    .await?;
    if raw_clusters.is_empty() {
        return Ok(Vec::new());
    }

    let clusters: Vec<RawCluster> = raw_clusters
        .into_iter()
        .filter_map(|(summary, props)| parse_raw_cluster(summary.id, &props))
        .collect();
    if clusters.is_empty() {
        return Ok(Vec::new());
    }

    let cluster_ids: Vec<String> = clusters.iter().map(|c| c.cluster_id.clone()).collect();

    // 2. Batch-fetch outgoing `trove:similarity_member` edges (`Cluster -> File`) AND strictly
    //    filter ALL candidate File IDs through `filter_ids_in_scope()` BEFORE any hydration.
    let members_by_cluster = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &cluster_ids,
        SIMILARITY_MEMBER_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    // Collect candidate non-zero in-scope File IDs only from clusters with >= 2 distinct non-zero files.
    let mut candidate_file_ids: BTreeSet<String> = BTreeSet::new();
    for rows in members_by_cluster.values() {
        let mut distinct_files = BTreeSet::new();
        for row in rows {
            if row.item.kind == ItemContentKind::File
                && row.item.file.as_ref().is_some_and(|f| f.size > 0)
            {
                distinct_files.insert(row.item.id.clone());
            }
        }
        if distinct_files.len() >= 2 {
            candidate_file_ids.extend(distinct_files);
        }
    }
    if candidate_file_ids.is_empty() {
        return Ok(Vec::new());
    }

    let file_id_list: Vec<String> = candidate_file_ids.into_iter().collect();

    // 3. Batch-resolve File <- Artifact (`trove:representation`) edges AND strictly filter ALL
    //    candidate Artifact IDs through `filter_ids_in_scope()` BEFORE Work resolution or hydration.
    let rep_by_file = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &file_id_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Incoming,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;
    if rep_by_file.is_empty() {
        return Ok(Vec::new());
    }

    let mut candidate_artifact_ids: BTreeSet<String> = BTreeSet::new();
    for rows in rep_by_file.values() {
        for row in rows {
            candidate_artifact_ids.insert(row.item.id.clone());
        }
    }
    let artifact_id_list: Vec<String> = candidate_artifact_ids.into_iter().collect();

    // 4. Batch-resolve Artifact <- Work (`trove:has_artifact`) edges AND strictly filter ALL
    //    candidate Work IDs through `filter_ids_in_scope()`.
    let works_by_artifact = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &artifact_id_list,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Incoming,
        Some(WORK_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;
    if works_by_artifact.is_empty() {
        return Ok(Vec::new());
    }

    // Track which files have >= 1 live visible Work binding, along with their canonical primary
    // `(work_id, work_title)` (matching exact `(work_id, artifact_id, binding_id)` sort order)
    // and bound artifact IDs (only used when `file.latestImport` is referenced by the query).
    struct FileBindingSummary {
        primary_work_id: String,
        primary_work_title: String,
        bound_artifact_ids: BTreeSet<String>,
    }
    let mut binding_summary_by_file: BTreeMap<String, FileBindingSummary> = BTreeMap::new();
    for (file_id, rep_rows) in &rep_by_file {
        let mut best_key: Option<(String, String, String, String)> = None;
        let mut bound_artifacts = BTreeSet::new();
        for rep in rep_rows {
            let art_id = &rep.item.id;
            let Some(work_rows) = works_by_artifact.get(art_id) else {
                continue;
            };
            if work_rows.is_empty() {
                continue;
            }
            bound_artifacts.insert(art_id.clone());
            for work_row in work_rows {
                let candidate = (
                    work_row.item.id.clone(),
                    art_id.clone(),
                    rep.edge.id.clone(),
                    work_row.item.title.clone(),
                );
                if best_key.as_ref().is_none_or(|cur| {
                    (&candidate.0, &candidate.1, &candidate.2) < (&cur.0, &cur.1, &cur.2)
                }) {
                    best_key = Some(candidate);
                }
            }
        }
        if let Some((work_id, _, _, work_title)) = best_key {
            binding_summary_by_file.insert(
                file_id.clone(),
                FileBindingSummary {
                    primary_work_id: work_id,
                    primary_work_title: work_title,
                    bound_artifact_ids: bound_artifacts,
                },
            );
        }
    }
    if binding_summary_by_file.is_empty() {
        return Ok(Vec::new());
    }

    // Deduplicate valid bound files per cluster and drop singleton/empty clusters (< 2) BEFORE
    // hydrating any file/artifact/work properties.
    let mut surviving_clusters: Vec<(&RawCluster, BTreeMap<String, &ItemAssertion>)> = Vec::new();
    let mut needed_file_ids: BTreeSet<String> = BTreeSet::new();
    let mut needed_artifact_ids: BTreeSet<String> = BTreeSet::new();
    let mut needed_work_ids: BTreeSet<String> = BTreeSet::new();

    for cluster in &clusters {
        let Some(raw_members) = members_by_cluster.get(&cluster.cluster_id) else {
            continue;
        };
        let mut deduped: BTreeMap<String, &ItemAssertion> = BTreeMap::new();
        for row in raw_members {
            if row.item.kind != ItemContentKind::File
                || !row.item.file.as_ref().is_some_and(|f| f.size > 0)
            {
                continue;
            }
            if !binding_summary_by_file.contains_key(&row.item.id) {
                continue;
            }
            deduped
                .entry(row.item.id.clone())
                .and_modify(|existing| {
                    if member_dedupe_rank_key(row) < member_dedupe_rank_key(existing) {
                        *existing = row;
                    }
                })
                .or_insert(row);
        }
        if deduped.len() < 2 {
            continue;
        }
        for file_id in deduped.keys() {
            needed_file_ids.insert(file_id.clone());
            if let Some(bsum) = binding_summary_by_file.get(file_id) {
                if needs_latest_import {
                    needed_artifact_ids.extend(bsum.bound_artifact_ids.iter().cloned());
                }
                if needs_work_rating {
                    needed_work_ids.insert(bsum.primary_work_id.clone());
                }
            }
        }
        surviving_clusters.push((cluster, deduped));
    }
    if surviving_clusters.is_empty() {
        return Ok(Vec::new());
    }

    // 5. Hydrate ONLY minimal properties required for clarity ranking, grouping, sorting,
    //    and predicate evaluation. Full display bindings are deferred to Phase 2.
    let mut file_prop_paths = vec![
        MEDIA_BITRATE_BPS,
        MEDIA_CLARITY_SCORE,
        MEDIA_CLARITY_GRADE,
        MEDIA_EFFECTIVE_RESOLUTION,
    ];
    if needs_algo_version {
        file_prop_paths.push(MEDIA_ANALYSIS_VERSION);
    }
    let needed_file_list: Vec<String> = needed_file_ids.into_iter().collect();
    let file_props = batch::fetch_item_properties_batched(
        library,
        &needed_file_list,
        &file_prop_paths,
        read_version,
    )
    .await?;

    let artifact_props = if needs_latest_import && !needed_artifact_ids.is_empty() {
        let art_list: Vec<String> = needed_artifact_ids.into_iter().collect();
        batch::fetch_item_properties_batched(
            library,
            &art_list,
            &[
                TimeField::LatestImport.property(),
                TimeField::LatestImport.civil_property(),
                TimeField::FirstImport.property(),
                TimeField::FirstImport.civil_property(),
            ],
            read_version,
        )
        .await?
    } else {
        BTreeMap::new()
    };

    let work_props = if needs_work_rating && !needed_work_ids.is_empty() {
        let work_list: Vec<String> = needed_work_ids.into_iter().collect();
        batch::fetch_item_properties_batched(library, &work_list, &[RATING100], read_version)
            .await?
    } else {
        BTreeMap::new()
    };

    let import_ms_by_file: BTreeMap<String, i64> = if needs_latest_import {
        let mut map = BTreeMap::new();
        for (file_id, bsum) in &binding_summary_by_file {
            let mut max_ms: Option<i64> = None;
            for art_id in &bsum.bound_artifact_ids {
                if let Some(ms) = artifact_props
                    .get(art_id)
                    .and_then(|p| resolve_artifact_import_ms(p, &tz))
                {
                    max_ms = Some(max_ms.map_or(ms, |cur| cur.max(ms)));
                }
            }
            if let Some(ms) = max_ms {
                map.insert(file_id.clone(), ms);
            }
        }
        map
    } else {
        BTreeMap::new()
    };

    // 6. Compute canonical clarity ranks, filter by predicate, hide clusters with < 2 surviving
    //    members, and emit lightweight `IndexedRow`s.
    let mut indexed = Vec::new();
    for (cluster, deduped) in surviving_clusters {
        let valid_member_count = deduped.len() as u64;
        let mut members: Vec<SimilarIndexMember<'_>> = Vec::with_capacity(deduped.len());
        for (file_id, row) in deduped {
            let item_file = row.item.file.as_ref().expect("checked non-zero file");
            let f_props = file_props.get(&file_id);
            let clarity_score = extract_clarity_score(row, f_props);
            let clarity_grade = extract_clarity_grade(row, f_props);
            let effective_resolution = extract_effective_resolution(row, f_props);
            let bitrate_bps = f_props
                .and_then(|p| p.get(MEDIA_BITRATE_BPS))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let similarity_bps = row
                .edge
                .properties
                .get(SIM_SIMILARITY_BPS)
                .and_then(Value::as_i64);
            let overlap_ms = row
                .edge
                .properties
                .get(SIM_OVERLAP_MS)
                .and_then(Value::as_i64);
            let analysis_version = if needs_algo_version {
                f_props
                    .and_then(|p| p.get(MEDIA_ANALYSIS_VERSION))
                    .and_then(value_as_version_string)
                    .or_else(|| cluster.algo_version.clone())
            } else {
                None
            };
            let bsum = binding_summary_by_file.get(&file_id);
            let primary_work_title = bsum.map(|b| b.primary_work_title.clone());
            let primary_work_rating100 = if needs_work_rating {
                bsum.and_then(|b| {
                    work_props
                        .get(&b.primary_work_id)
                        .and_then(|p| p.get(RATING100))
                        .and_then(Value::as_i64)
                })
            } else {
                None
            };

            members.push(SimilarIndexMember {
                cluster,
                valid_member_count,
                edge_id: row.edge.id.clone(),
                file_id: file_id.clone(),
                file_title: row.item.title.clone(),
                clarity_rank: 0,
                clarity_score,
                clarity_grade,
                effective_resolution,
                bitrate_bps,
                file_size: item_file.size,
                similarity_bps,
                overlap_ms,
                analysis_version,
                latest_import_ms: import_ms_by_file.get(&file_id).copied(),
                primary_work_title,
                primary_work_rating100,
            });
        }

        // Canonical clarity comparator matching `trove-media-analysis/src/cluster.rs`:
        // clarity_score DESC, effective_resolution DESC, bitrate_bps DESC, file_size DESC, file_id ASC.
        members.sort_by(|a, b| {
            b.clarity_score
                .cmp(&a.clarity_score)
                .then_with(|| b.effective_resolution.cmp(&a.effective_resolution))
                .then_with(|| b.bitrate_bps.cmp(&a.bitrate_bps))
                .then_with(|| b.file_size.cmp(&a.file_size))
                .then_with(|| a.file_id.cmp(&b.file_id))
        });
        for (idx, member) in members.iter_mut().enumerate() {
            member.clarity_rank = (idx as i64) + 1;
        }

        let mut surviving = Vec::with_capacity(members.len());
        for member in members {
            if let Some(pred) = &query.predicate
                && !eval_similar_predicate(&member, pred)?
            {
                continue;
            }
            surviving.push(member);
        }
        if surviving.len() < 2 {
            continue;
        }

        for member in surviving {
            let (group_segments, sort_keys) = build_similar_sort_and_groups(&member, query);
            let row_id = format!("{}:{}", member.cluster.cluster_id, member.file_id);
            indexed.push(IndexedRow {
                row_id,
                target: IndexedRowTarget::SimilarMember {
                    cluster_id: member.cluster.cluster_id.clone(),
                    file_id: member.file_id,
                    edge_id: member.edge_id,
                    clarity_rank: member.clarity_rank,
                    valid_member_count: member.valid_member_count,
                },
                group_segments,
                sort_keys,
            });
        }
    }

    Ok(indexed)
}

/// Phase 2: Hydrate full `SimilarMemberRow` details (cluster info, file metadata, full
/// analysis properties, and all scoped live visible Work bindings) ONLY for the selected
/// page rows (`<= 128` rows).
pub(crate) async fn hydrate_similar_page(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    page_rows: &[IndexedRow],
    read_version: &ItemReadVersion,
) -> Result<Vec<ViewResultRow>, ConnectError> {
    if page_rows.is_empty() {
        return Ok(Vec::new());
    }
    let tz = resolve_group_tz(query)?;

    let mut page_cluster_ids = BTreeSet::new();
    let mut page_file_ids = BTreeSet::new();
    for row in page_rows {
        let IndexedRowTarget::SimilarMember {
            cluster_id,
            file_id,
            ..
        } = &row.target
        else {
            return Err(ConnectError::internal(
                "expected SimilarMember indexed row target",
            ));
        };
        page_cluster_ids.insert(cluster_id.clone());
        page_file_ids.insert(file_id.clone());
    }
    let cluster_id_list: Vec<String> = page_cluster_ids.into_iter().collect();
    let file_id_list: Vec<String> = page_file_ids.into_iter().collect();

    // 1. Hydrate ONLY the clusters present on this page.
    let raw_clusters = batch::fetch_items_by_ids(
        library,
        scope,
        &cluster_id_list,
        &CLUSTER_METADATA_PATHS,
        read_version,
    )
    .await?;
    let mut clusters_by_id: BTreeMap<String, RawCluster> = BTreeMap::new();
    for (cluster_id, (_, props)) in raw_clusters {
        if let Some(parsed) = parse_raw_cluster(cluster_id.clone(), &props) {
            clusters_by_id.insert(cluster_id, parsed);
        }
    }

    // 2. Fetch scoped Cluster -> File edges ONLY for this page's clusters, keeping ONLY the
    //    edges referenced by `page_rows`.
    let members_by_cluster = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &cluster_id_list,
        SIMILARITY_MEMBER_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;
    let mut page_edges: BTreeMap<(String, String, String), ItemAssertion> = BTreeMap::new();
    let wanted_keys: BTreeSet<(&str, &str, &str)> = page_rows
        .iter()
        .filter_map(|row| match &row.target {
            IndexedRowTarget::SimilarMember {
                cluster_id,
                file_id,
                edge_id,
                ..
            } => Some((cluster_id.as_str(), file_id.as_str(), edge_id.as_str())),
            _ => None,
        })
        .collect();
    for (cluster_id, edges) in members_by_cluster {
        for edge in edges {
            if wanted_keys.contains(&(
                cluster_id.as_str(),
                edge.item.id.as_str(),
                edge.edge.id.as_str(),
            )) {
                page_edges.insert(
                    (cluster_id.clone(), edge.item.id.clone(), edge.edge.id.clone()),
                    edge,
                );
            }
        }
    }

    // 3. Hydrate full File analysis properties ONLY for this page's `<= 128` files.
    let file_props = batch::fetch_item_properties_batched(
        library,
        &file_id_list,
        &FULL_FILE_ANALYSIS_PATHS,
        read_version,
    )
    .await?;

    // 4. Fetch scoped File <- Artifact <- Work bindings ONLY for this page's `<= 128` files.
    //    Both Artifacts and Works are filtered strictly through `filter_ids_in_scope()` (P0-04).
    let rep_by_file = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &file_id_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Incoming,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut page_artifact_ids = BTreeSet::new();
    for rows in rep_by_file.values() {
        for row in rows {
            page_artifact_ids.insert(row.item.id.clone());
        }
    }
    let page_artifact_list: Vec<String> = page_artifact_ids.into_iter().collect();

    let works_by_artifact = batch::fetch_scoped_assertions_batched(
        library,
        scope,
        &page_artifact_list,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Incoming,
        Some(WORK_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut page_work_ids = BTreeSet::new();
    for rows in works_by_artifact.values() {
        for row in rows {
            page_work_ids.insert(row.item.id.clone());
        }
    }
    let page_work_list: Vec<String> = page_work_ids.into_iter().collect();

    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &page_artifact_list,
        &[
            TimeField::LatestImport.property(),
            TimeField::LatestImport.civil_property(),
            TimeField::FirstImport.property(),
            TimeField::FirstImport.civil_property(),
            MEDIA_ROLE,
        ],
        read_version,
    )
    .await?;
    let work_props =
        batch::fetch_item_properties_batched(library, &page_work_list, &[RATING100], read_version)
            .await?;

    // 5. Build scoped live Work bindings and latest_import_ms ONLY for this page's files.
    let mut bindings_by_file: BTreeMap<String, Vec<SimilarWorkBinding>> = BTreeMap::new();
    let mut import_ms_by_file: BTreeMap<String, i64> = BTreeMap::new();
    for (file_id, rep_rows) in &rep_by_file {
        let mut bindings = Vec::new();
        let mut seen_triples = BTreeSet::new();
        let mut max_import_ms: Option<i64> = None;

        for rep in rep_rows {
            let art_id = &rep.item.id;
            let Some(work_rows) = works_by_artifact.get(art_id) else {
                continue;
            };
            let a_props = artifact_props.get(art_id);
            let art_import = a_props.and_then(|p| resolve_artifact_import_ms(p, &tz));
            let media_role = rep
                .edge
                .properties
                .get(MEDIA_ROLE)
                .and_then(Value::as_str)
                .or_else(|| a_props.and_then(|p| p.get(MEDIA_ROLE)).and_then(Value::as_str))
                .map(str::to_owned);

            for work_row in work_rows {
                let w_id = &work_row.item.id;
                if !seen_triples.insert((w_id.clone(), art_id.clone(), rep.edge.id.clone())) {
                    continue;
                }
                if let Some(ms) = art_import {
                    max_import_ms = Some(max_import_ms.map_or(ms, |cur| cur.max(ms)));
                }
                let rating100 = work_props
                    .get(w_id)
                    .and_then(|p| p.get(RATING100))
                    .and_then(Value::as_i64);
                bindings.push(SimilarWorkBinding {
                    work_id: w_id.clone(),
                    work_title: work_row.item.title.clone(),
                    artifact_id: art_id.clone(),
                    artifact_title: rep.item.title.clone(),
                    binding_id: rep.edge.id.clone(),
                    media_role: media_role.clone(),
                    rating100,
                });
            }
        }
        if !bindings.is_empty() {
            bindings.sort_by(|a, b| {
                (
                    a.work_id.as_str(),
                    a.artifact_id.as_str(),
                    a.binding_id.as_str(),
                )
                    .cmp(&(
                        b.work_id.as_str(),
                        b.artifact_id.as_str(),
                        b.binding_id.as_str(),
                    ))
            });
            bindings_by_file.insert(file_id.clone(), bindings);
            if let Some(ms) = max_import_ms {
                import_ms_by_file.insert(file_id.clone(), ms);
            }
        }
    }

    // 6. Assemble `SimilarMemberRow` payloads in exact selected page order.
    let mut result_rows = Vec::with_capacity(page_rows.len());
    for row in page_rows {
        let IndexedRowTarget::SimilarMember {
            cluster_id,
            file_id,
            edge_id,
            clarity_rank,
            valid_member_count,
        } = &row.target
        else {
            return Err(ConnectError::internal(
                "expected SimilarMember indexed row target",
            ));
        };
        let Some(cluster) = clusters_by_id.get(cluster_id) else {
            return Err(ConnectError::aborted(
                "library version changed during similar page hydration",
            ));
        };
        let Some(edge_row) = page_edges.get(&(cluster_id.clone(), file_id.clone(), edge_id.clone()))
        else {
            return Err(ConnectError::aborted(
                "library version changed during similar page hydration",
            ));
        };
        let Some(item_file) = edge_row.item.file.clone().filter(|f| f.size > 0) else {
            return Err(ConnectError::aborted(
                "library version changed during similar page hydration",
            ));
        };
        let Some(work_bindings) = bindings_by_file.get(file_id).cloned() else {
            return Err(ConnectError::aborted(
                "library version changed during similar page hydration",
            ));
        };

        let cluster_info = SimilarClusterInfo {
            cluster_id: cluster.cluster_id.clone(),
            cluster_key: cluster.cluster_key.clone(),
            cluster_num: cluster.cluster_num,
            tier: cluster.tier.clone(),
            tier_order: cluster.tier_order,
            savings_band: cluster.savings_band.clone(),
            savings_band_order: cluster.savings_band_order,
            reclaimable_bytes: cluster.reclaimable_bytes,
            valid_member_count: *valid_member_count,
            algo_version: cluster.algo_version.clone(),
            media_kind: cluster.media_kind.clone(),
        };

        let f_props = file_props.get(file_id);
        let clarity_score = extract_clarity_score(edge_row, f_props);
        let clarity_grade = extract_clarity_grade(edge_row, f_props);
        let effective_resolution = extract_effective_resolution(edge_row, f_props);
        let bitrate_bps = f_props
            .and_then(|p| p.get(MEDIA_BITRATE_BPS))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let original_rank = edge_row
            .edge
            .properties
            .get(SIM_RANK)
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let original_sort_ordinal = edge_row
            .edge
            .properties
            .get(SIM_SORT_ORDINAL)
            .and_then(Value::as_i64)
            .unwrap_or(i64::MAX);
        let similarity_bps = edge_row
            .edge
            .properties
            .get(SIM_SIMILARITY_BPS)
            .and_then(Value::as_i64);
        let overlap_ms = edge_row
            .edge
            .properties
            .get(SIM_OVERLAP_MS)
            .and_then(Value::as_i64);
        let match_note = edge_row
            .edge
            .properties
            .get(SIM_MATCH_NOTE)
            .and_then(Value::as_str)
            .map(str::to_owned);
        let analysis_version = f_props
            .and_then(|p| p.get(MEDIA_ANALYSIS_VERSION))
            .and_then(value_as_version_string)
            .or_else(|| cluster_info.algo_version.clone());
        let file_size = item_file.size;
        let latest_import_ms = import_ms_by_file.get(file_id).copied();

        let member = SimilarMemberRow {
            cluster: cluster_info,
            edge_id: edge_row.edge.id.clone(),
            file_id: file_id.clone(),
            file_title: edge_row.item.title.clone(),
            file: item_file,
            original_rank,
            original_sort_ordinal,
            clarity_rank: *clarity_rank,
            clarity_score,
            clarity_grade,
            effective_resolution,
            bitrate_bps,
            file_size,
            similarity_bps,
            overlap_ms,
            match_note,
            analysis_version,
            latest_import_ms,
            work_bindings,
        };

        result_rows.push(ViewResultRow {
            row_id: row.row_id.clone(),
            group_path: row
                .group_segments
                .iter()
                .map(|s| s.group_key.clone())
                .collect(),
            sort_keys: row.sort_keys.clone(),
            payload: ViewRowPayload::SimilarMember(Box::new(member)),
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

fn extract_clarity_score(row: &ItemAssertion, f_props: Option<&ItemProperties>) -> i64 {
    row.edge
        .properties
        .get(SIM_CLARITY_SCORE)
        .and_then(Value::as_i64)
        .or_else(|| {
            f_props
                .and_then(|p| p.get(MEDIA_CLARITY_SCORE))
                .and_then(Value::as_i64)
        })
        .unwrap_or(0)
}

fn extract_clarity_grade(row: &ItemAssertion, f_props: Option<&ItemProperties>) -> String {
    row.edge
        .properties
        .get(SIM_CLARITY_GRADE)
        .and_then(Value::as_str)
        .or_else(|| {
            f_props
                .and_then(|p| p.get(MEDIA_CLARITY_GRADE))
                .and_then(Value::as_str)
        })
        .unwrap_or("?")
        .to_owned()
}

fn extract_effective_resolution(row: &ItemAssertion, f_props: Option<&ItemProperties>) -> i64 {
    row.edge
        .properties
        .get(SIM_EFFECTIVE_RESOLUTION)
        .and_then(Value::as_i64)
        .or_else(|| {
            f_props
                .and_then(|p| p.get(MEDIA_EFFECTIVE_RESOLUTION))
                .and_then(Value::as_i64)
        })
        .unwrap_or(0)
}

fn value_as_version_string(v: &Value) -> Option<String> {
    v.as_str()
        .map(str::to_owned)
        .or_else(|| v.as_i64().map(|n| n.to_string()))
}

fn build_similar_sort_and_groups(
    member: &SimilarIndexMember<'_>,
    query: &AppViewQuery,
) -> (Vec<GroupSegment>, Vec<CursorSortKey>) {
    // Group-level random keys depend ONLY on `(seed, parent_scope_stable_ids, group_stable_id)`,
    // ensuring every member of a cluster gets the exact same group-level sort key prefix!
    let mut group_segments = Vec::with_capacity(query.groups.len());
    let mut sort_keys = Vec::new();
    let mut parent_stable_ids: Vec<String> = Vec::new();

    for (lvl, group_field) in query.groups.iter().enumerate() {
        let scope_prefix = &query.groups[..lvl];
        let (g_key, g_label) = similar_group_key(member, group_field);
        let parent_refs: Vec<&str> = parent_stable_ids.iter().map(String::as_str).collect();

        let scope_orders: Vec<_> = query
            .orders
            .iter()
            .filter(|o| o.scope.as_slice() == scope_prefix)
            .collect();

        if scope_orders.is_empty() {
            // Default natural ordering for each Similar hierarchy level.
            match group_field.as_str() {
                "similarity" => {
                    sort_keys.push(CursorSortKey::asc_int(Some(member.cluster.tier_order)));
                }
                "savingsBand" => {
                    sort_keys.push(CursorSortKey::asc_int(Some(
                        member.cluster.savings_band_order,
                    )));
                }
                "cluster" => {
                    sort_keys.push(CursorSortKey::desc_int(
                        i64::try_from(member.cluster.reclaimable_bytes).ok(),
                    ));
                }
                _ => {
                    sort_keys.push(CursorSortKey::text(
                        OrderDirection::Asc,
                        Some(g_key.clone()),
                    ));
                }
            }
        } else {
            for order in scope_orders {
                match &order.kind {
                    OrderKind::Field { field, direction } => {
                        push_similar_field_sort_keys(member, field, *direction, &mut sort_keys);
                    }
                    OrderKind::Random { seed } => {
                        let hex = canonical_random_key_hex(seed, &parent_refs, &g_key);
                        sort_keys.push(CursorSortKey::random_hash(hex));
                    }
                }
            }
        }
        // Deterministic group tie-break by stable group key ASC.
        sort_keys.push(CursorSortKey::text(
            OrderDirection::Asc,
            Some(g_key.clone()),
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
    if leaf_orders.is_empty() {
        push_clarity_sort_keys(member, OrderDirection::Asc, &mut sort_keys);
    } else {
        for order in leaf_orders {
            match &order.kind {
                OrderKind::Field { field, direction } => {
                    push_similar_field_sort_keys(member, field, *direction, &mut sort_keys);
                }
                OrderKind::Random { seed } => {
                    let hex = canonical_random_key_hex(seed, &parent_refs, &member.file_id);
                    sort_keys.push(CursorSortKey::random_hash(hex));
                }
            }
        }
    }
    // Final deterministic tie-breaker: `file_id ASC`.
    sort_keys.push(CursorSortKey::text(
        OrderDirection::Asc,
        Some(member.file_id.clone()),
    ));

    (group_segments, sort_keys)
}

fn similar_group_key(member: &SimilarIndexMember<'_>, field: &str) -> (String, String) {
    match field {
        "similarity" => (member.cluster.tier.clone(), member.cluster.tier.clone()),
        "savingsBand" => (
            member.cluster.savings_band.clone(),
            member.cluster.savings_band.clone(),
        ),
        "cluster" => (
            member.cluster.cluster_id.clone(),
            member.cluster.cluster_key.clone(),
        ),
        "mediaKind" => {
            let kind = member
                .cluster
                .media_kind
                .clone()
                .unwrap_or_else(|| "unknown".into());
            (kind.clone(), kind)
        }
        "clarityGrade" => (member.clarity_grade.clone(), member.clarity_grade.clone()),
        _ => ("unknown".into(), "unknown".into()),
    }
}

fn push_clarity_sort_keys(
    member: &SimilarIndexMember<'_>,
    direction: OrderDirection,
    out: &mut Vec<CursorSortKey>,
) {
    // clarityRank Asc == sharpest first (clarity_score DESC, effective_resolution DESC,
    // bitrate_bps DESC, file_size DESC, file_id ASC).
    let metric_dir = match direction {
        OrderDirection::Asc => OrderDirection::Desc,
        OrderDirection::Desc => OrderDirection::Asc,
    };
    out.push(CursorSortKey::int(metric_dir, Some(member.clarity_score)));
    out.push(CursorSortKey::int(
        metric_dir,
        Some(member.effective_resolution),
    ));
    out.push(CursorSortKey::int(metric_dir, Some(member.bitrate_bps)));
    out.push(CursorSortKey::int(
        metric_dir,
        i64::try_from(member.file_size).ok(),
    ));
    out.push(CursorSortKey::text(
        direction,
        Some(member.file_id.clone()),
    ));
}

fn push_similar_field_sort_keys(
    member: &SimilarIndexMember<'_>,
    field: &str,
    direction: OrderDirection,
    out: &mut Vec<CursorSortKey>,
) {
    match field {
        "similarity" => out.push(CursorSortKey::text(
            direction,
            Some(member.cluster.tier.clone()),
        )),
        "tierOrder" => out.push(CursorSortKey::int(
            direction,
            Some(member.cluster.tier_order),
        )),
        "savingsBand" => out.push(CursorSortKey::text(
            direction,
            Some(member.cluster.savings_band.clone()),
        )),
        "savingsBandOrder" => out.push(CursorSortKey::int(
            direction,
            Some(member.cluster.savings_band_order),
        )),
        "cluster" => out.push(CursorSortKey::text(
            direction,
            Some(member.cluster.cluster_id.clone()),
        )),
        "clusterKey" => out.push(CursorSortKey::text(
            direction,
            Some(member.cluster.cluster_key.clone()),
        )),
        "clusterNum" => out.push(CursorSortKey::int(
            direction,
            Some(member.cluster.cluster_num),
        )),
        "reclaimableBytes" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(member.cluster.reclaimable_bytes).ok(),
        )),
        "memberCount" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(member.valid_member_count).ok(),
        )),
        "clarityRank" => push_clarity_sort_keys(member, direction, out),
        "clarityScore" => out.push(CursorSortKey::int(direction, Some(member.clarity_score))),
        "clarityGrade" => out.push(CursorSortKey::text(
            direction,
            Some(member.clarity_grade.clone()),
        )),
        "effectiveResolution" => out.push(CursorSortKey::int(
            direction,
            Some(member.effective_resolution),
        )),
        "bitrateBps" => out.push(CursorSortKey::int(direction, Some(member.bitrate_bps))),
        "fileSize" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(member.file_size).ok(),
        )),
        "similarityBps" => out.push(CursorSortKey::int(direction, member.similarity_bps)),
        "overlapMs" => out.push(CursorSortKey::int(direction, member.overlap_ms)),
        "mediaKind" => out.push(CursorSortKey::text(
            direction,
            member.cluster.media_kind.clone(),
        )),
        "file.latestImport" => out.push(CursorSortKey::int(direction, member.latest_import_ms)),
        "file.title" => out.push(CursorSortKey::text(
            direction,
            Some(member.file_title.clone()),
        )),
        "work.title" => out.push(CursorSortKey::text(
            direction,
            member.primary_work_title.clone(),
        )),
        "work.rating100" => out.push(CursorSortKey::int(direction, member.primary_work_rating100)),
        _ => out.push(CursorSortKey::text(direction, None)),
    }
}

fn eval_similar_predicate(
    member: &SimilarIndexMember<'_>,
    pred: &AppPredicate,
) -> Result<bool, ConnectError> {
    match pred {
        AppPredicate::All(a) => {
            for child in &a.all {
                if !eval_similar_predicate(member, child)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        AppPredicate::Any(a) => {
            for child in &a.any {
                if eval_similar_predicate(member, child)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        AppPredicate::Not(n) => Ok(!eval_similar_predicate(member, &n.not)?),
        AppPredicate::TimeRange(wrapped) => {
            let (start_ms, end_ms) = wrapped.time_range.resolve_bounds()?;
            let ts = match wrapped.time_range.field.as_str() {
                "file.latestImport" => member.latest_import_ms,
                _ => None,
            };
            let Some(val) = ts else {
                return Ok(false);
            };
            Ok(start_ms.is_none_or(|s| val >= s) && end_ms.is_none_or(|e| val < e))
        }
        AppPredicate::Field(fp) => Ok(eval_similar_field_predicate(member, fp)),
    }
}

fn eval_similar_field_predicate(member: &SimilarIndexMember<'_>, fp: &FieldPredicate) -> bool {
    match fp.field.as_str() {
        "similarity" => eval_text(Some(member.cluster.tier.as_str()), fp),
        "savingsBand" => eval_text(Some(member.cluster.savings_band.as_str()), fp),
        "cluster" => eval_text(Some(member.cluster.cluster_id.as_str()), fp),
        "clusterKey" => eval_text(Some(member.cluster.cluster_key.as_str()), fp),
        "clusterNum" => eval_int(Some(member.cluster.cluster_num), fp),
        "reclaimableBytes" => eval_int(i64::try_from(member.cluster.reclaimable_bytes).ok(), fp),
        "memberCount" => eval_int(i64::try_from(member.valid_member_count).ok(), fp),
        "clarityScore" => eval_int(Some(member.clarity_score), fp),
        "clarityGrade" => eval_text(Some(member.clarity_grade.as_str()), fp),
        "effectiveResolution" => eval_int(Some(member.effective_resolution), fp),
        "bitrateBps" => eval_int(Some(member.bitrate_bps), fp),
        "fileSize" => eval_int(i64::try_from(member.file_size).ok(), fp),
        "similarityBps" => eval_int(member.similarity_bps, fp),
        "overlapMs" => eval_int(member.overlap_ms, fp),
        "algoVersion" => eval_text(member.analysis_version.as_deref(), fp),
        "mediaKind" => eval_text(member.cluster.media_kind.as_deref(), fp),
        "file.latestImport" => eval_int(member.latest_import_ms, fp),
        "file.title" => eval_text(Some(member.file_title.as_str()), fp),
        "work.title" => eval_text(member.primary_work_title.as_deref(), fp),
        "work.rating100" => eval_int(member.primary_work_rating100, fp),
        _ => false,
    }
}
