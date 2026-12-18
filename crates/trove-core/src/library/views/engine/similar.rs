//! 4-level Similar media hierarchy engine (`similarity` -> `savingsBand` -> `cluster` -> `file`).
//!
//! Enforces:
//! - Exact 4 fixed similarity tiers (`01-exact`..`04-edit-match`).
//! - Exact 5 descending reclaimable-savings bands (`>= 2 GiB`, `500 MiB..2 GiB`, `200..500 MiB`,
//!   `50..200 MiB`, `< 50 MiB`), skipping empty bands.
//! - Cluster deduplication by `File ID`, excluding 0-byte, stale, or non-visible bindings,
//!   and hiding clusters with fewer than 2 distinct valid visible files.
//! - Scoped persistent random ordering at any prefix (default `["similarity", "savingsBand"]`)
//!   keeping cluster members strictly contiguous and never crossing bands.
//! - Exact clarity ordering (`clarity_score DESC`, `effective_resolution DESC`, `bitrate_bps DESC`,
//!   `file_size DESC`, `file_id ASC`) preserving original cluster number, clarity rank,
//!   analysis version, and all live visible Work bindings.

use super::{
    CursorSortKey, FlattenedRow, GroupSegment, ViewRowPayload, batch,
    random::canonical_random_key_hex,
    works::{eval_int, eval_text, resolve_artifact_import_ms},
};
use crate::library::{
    ItemContentKind, ItemFile, ItemQueryScope, ItemReadVersion, ItemRelationDirection, Library,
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
use weft_core::ConnectError;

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

pub(crate) async fn evaluate_similar(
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

    // 1. Fetch all visible similarity clusters at `read_version`.
    let cluster_paths = [
        SIM_TIER,
        SIM_SAVINGS_BAND,
        SIM_RECLAIMABLE_BYTES,
        SIM_CLUSTER_KEY,
        SIM_CLUSTER_NUM,
        SIM_ALGO_VERSION,
        SIM_MEDIA_KIND,
    ];
    let raw_clusters = batch::fetch_items_of_type(
        library,
        scope,
        SIMILARITY_CLUSTER_TYPE,
        None,
        &cluster_paths,
        read_version,
    )
    .await?;
    if raw_clusters.is_empty() {
        return Ok(Vec::new());
    }

    // Parse cluster metadata first so we can keep valid tier/band associations.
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

    let mut clusters: Vec<RawCluster> = Vec::with_capacity(raw_clusters.len());
    for (summary, props) in raw_clusters {
        let Some(tier) = props.get(SIM_TIER).and_then(Value::as_str) else {
            continue;
        };
        let Some(tier_order) = tier_order_index(tier) else {
            continue;
        };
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
        let Some(savings_band_order) = savings_band_order_index(&savings_band) else {
            continue;
        };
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
        clusters.push(RawCluster {
            cluster_id: summary.id,
            cluster_key,
            cluster_num,
            tier: tier.to_owned(),
            tier_order,
            savings_band,
            savings_band_order,
            reclaimable_bytes,
            algo_version,
            media_kind,
        });
    }
    if clusters.is_empty() {
        return Ok(Vec::new());
    }

    let cluster_ids: Vec<String> = clusters.iter().map(|c| c.cluster_id.clone()).collect();

    // 2. Batch-fetch outgoing `trove:similarity_member` edges (`Cluster -> File`).
    let members_by_cluster = batch::fetch_assertions_batched(
        library,
        &cluster_ids,
        SIMILARITY_MEMBER_RELATION,
        ItemRelationDirection::Outgoing,
        Some(FILE_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    // Collect candidate non-zero File IDs.
    let mut candidate_file_ids: BTreeSet<String> = BTreeSet::new();
    for rows in members_by_cluster.values() {
        for row in rows {
            if row.item.kind == ItemContentKind::File
                && row.item.file.as_ref().is_some_and(|f| f.size > 0)
            {
                candidate_file_ids.insert(row.item.id.clone());
            }
        }
    }
    if candidate_file_ids.is_empty() {
        return Ok(Vec::new());
    }

    let file_id_list: Vec<String> = candidate_file_ids.into_iter().collect();

    // 3. Batch-resolve File <- Artifact (`trove:representation`) edges.
    let rep_by_file = batch::fetch_assertions_batched(
        library,
        &file_id_list,
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Incoming,
        Some(ARTIFACT_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    let mut candidate_artifact_ids: BTreeSet<String> = BTreeSet::new();
    for rows in rep_by_file.values() {
        for row in rows {
            candidate_artifact_ids.insert(row.item.id.clone());
        }
    }
    let artifact_id_list: Vec<String> = candidate_artifact_ids.into_iter().collect();

    // 4. Batch-resolve Artifact <- Work (`trove:has_artifact`) edges.
    let works_by_artifact = batch::fetch_assertions_batched(
        library,
        &artifact_id_list,
        WORK_ARTIFACT_RELATION,
        ItemRelationDirection::Incoming,
        Some(WORK_TYPE),
        Vec::new(),
        read_version,
    )
    .await?;

    // Collect authorized Work IDs (when scope is constrained, enforce scope visibility).
    let mut work_id_set: BTreeSet<String> = BTreeSet::new();
    for rows in works_by_artifact.values() {
        for row in rows {
            work_id_set.insert(row.item.id.clone());
        }
    }
    let work_id_list: Vec<String> = work_id_set.into_iter().collect();
    let allowed_works = filter_ids_in_scope(library, scope, &work_id_list, read_version).await?;
    let allowed_work_list: Vec<String> = allowed_works.iter().cloned().collect();

    // 5. Batch-hydrate File analysis properties, Artifact import times, and Work ratings (`<= 128` per batch).
    let file_props = batch::fetch_item_properties_batched(
        library,
        &file_id_list,
        &[
            MEDIA_BITRATE_BPS,
            MEDIA_CLARITY_SCORE,
            MEDIA_CLARITY_GRADE,
            MEDIA_EFFECTIVE_RESOLUTION,
            MEDIA_ANALYSIS_VERSION,
        ],
        read_version,
    )
    .await?;
    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &artifact_id_list,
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
        batch::fetch_item_properties_batched(library, &allowed_work_list, &[RATING100], read_version)
            .await?;

    // Build visible Work bindings and latest_import_ms per File.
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
                if !allowed_works.contains(w_id) {
                    continue;
                }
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
                (a.work_id.as_str(), a.artifact_id.as_str(), a.binding_id.as_str()).cmp(&(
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

    // 6. Deduplicate files per cluster, require >= 2 valid visible files per cluster,
    //    compute exact canonical clarity rank, and emit flattened rows.
    let mut flattened = Vec::new();
    for cluster in clusters {
        let Some(raw_members) = members_by_cluster.get(&cluster.cluster_id) else {
            continue;
        };

        // Deduplicate by File ID within this cluster (keeping lowest original rank / ordinal, then edge_id).
        let mut deduped: BTreeMap<String, &weft_core::items::ItemAssertion> = BTreeMap::new();
        for row in raw_members {
            if row.item.kind != ItemContentKind::File {
                continue;
            }
            if !row.item.file.as_ref().is_some_and(|f| f.size > 0) {
                continue;
            }
            // Exclude stale or unauthorized Files with zero visible Work bindings!
            if !bindings_by_file.contains_key(&row.item.id) {
                continue;
            }
            fn rank_key(r: &weft_core::items::ItemAssertion) -> (i64, i64, &str) {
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
            deduped
                .entry(row.item.id.clone())
                .and_modify(|existing| {
                    if rank_key(row) < rank_key(existing) {
                        *existing = row;
                    }
                })
                .or_insert(row);
        }

        // Hide singleton or empty clusters (< 2 distinct valid visible files).
        if deduped.len() < 2 {
            continue;
        }

        let cluster_info = SimilarClusterInfo {
            cluster_id: cluster.cluster_id.clone(),
            cluster_key: cluster.cluster_key.clone(),
            cluster_num: cluster.cluster_num,
            tier: cluster.tier.clone(),
            tier_order: cluster.tier_order,
            savings_band: cluster.savings_band.clone(),
            savings_band_order: cluster.savings_band_order,
            reclaimable_bytes: cluster.reclaimable_bytes,
            valid_member_count: deduped.len() as u64,
            algo_version: cluster.algo_version.clone(),
            media_kind: cluster.media_kind.clone(),
        };

        let mut members: Vec<SimilarMemberRow> = Vec::with_capacity(deduped.len());
        for (file_id, row) in deduped {
            let item_file = row.item.file.clone().expect("checked non-zero file");
            let f_props = file_props.get(&file_id);
            let clarity_score = row
                .edge
                .properties
                .get(SIM_CLARITY_SCORE)
                .and_then(Value::as_i64)
                .or_else(|| {
                    f_props
                        .and_then(|p| p.get(MEDIA_CLARITY_SCORE))
                        .and_then(Value::as_i64)
                })
                .unwrap_or(0);
            let clarity_grade = row
                .edge
                .properties
                .get(SIM_CLARITY_GRADE)
                .and_then(Value::as_str)
                .or_else(|| {
                    f_props
                        .and_then(|p| p.get(MEDIA_CLARITY_GRADE))
                        .and_then(Value::as_str)
                })
                .unwrap_or("?")
                .to_owned();
            let effective_resolution = row
                .edge
                .properties
                .get(SIM_EFFECTIVE_RESOLUTION)
                .and_then(Value::as_i64)
                .or_else(|| {
                    f_props
                        .and_then(|p| p.get(MEDIA_EFFECTIVE_RESOLUTION))
                        .and_then(Value::as_i64)
                })
                .unwrap_or(0);
            let bitrate_bps = f_props
                .and_then(|p| p.get(MEDIA_BITRATE_BPS))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let original_rank = row
                .edge
                .properties
                .get(SIM_RANK)
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let original_sort_ordinal = row
                .edge
                .properties
                .get(SIM_SORT_ORDINAL)
                .and_then(Value::as_i64)
                .unwrap_or(i64::MAX);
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
            let match_note = row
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
            let work_bindings = bindings_by_file.get(&file_id).cloned().unwrap_or_default();
            let latest_import_ms = import_ms_by_file.get(&file_id).copied();

            members.push(SimilarMemberRow {
                cluster: cluster_info.clone(),
                edge_id: row.edge.id.clone(),
                file_id,
                file_title: row.item.title.clone(),
                file: item_file,
                original_rank,
                original_sort_ordinal,
                clarity_rank: 0,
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

        // Filter surviving members by predicate; if < 2 survive for a cluster-level view, hide the cluster.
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

        // Build multi-level group segments and composite scoped sort keys.
        // Group-level random keys depend ONLY on `(seed, parent_scope_stable_ids, group_stable_id)`,
        // ensuring every member of a cluster gets the exact same group-level sort key prefix!
        for member in surviving {
            let mut group_segments = Vec::with_capacity(query.groups.len());
            let mut sort_keys = Vec::new();
            let mut parent_stable_ids: Vec<String> = Vec::new();

            for (lvl, group_field) in query.groups.iter().enumerate() {
                let scope_prefix = &query.groups[..lvl];
                let (g_key, g_label) = similar_group_key(&member, group_field);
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
                                push_similar_field_sort_keys(&member, field, *direction, &mut sort_keys);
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
                push_clarity_sort_keys(&member, OrderDirection::Asc, &mut sort_keys);
            } else {
                for order in leaf_orders {
                    match &order.kind {
                        OrderKind::Field { field, direction } => {
                            push_similar_field_sort_keys(&member, field, *direction, &mut sort_keys);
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

            let row_id = format!("{}:{}", member.cluster.cluster_id, member.file_id);
            flattened.push(FlattenedRow {
                row_id,
                group_segments,
                sort_keys,
                payload: ViewRowPayload::SimilarMember(Box::new(member)),
            });
        }
    }

    Ok(flattened)
}

fn value_as_version_string(v: &Value) -> Option<String> {
    v.as_str()
        .map(str::to_owned)
        .or_else(|| v.as_i64().map(|n| n.to_string()))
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

fn similar_group_key(member: &SimilarMemberRow, field: &str) -> (String, String) {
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
    member: &SimilarMemberRow,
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
    member: &SimilarMemberRow,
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
            i64::try_from(member.cluster.valid_member_count).ok(),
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
            member.work_bindings.first().map(|w| w.work_title.clone()),
        )),
        "work.rating100" => out.push(CursorSortKey::int(
            direction,
            member.work_bindings.first().and_then(|w| w.rating100),
        )),
        _ => out.push(CursorSortKey::text(direction, None)),
    }
}

fn eval_similar_predicate(
    member: &SimilarMemberRow,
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

fn eval_similar_field_predicate(member: &SimilarMemberRow, fp: &FieldPredicate) -> bool {
    match fp.field.as_str() {
        "similarity" => eval_text(Some(member.cluster.tier.as_str()), fp),
        "savingsBand" => eval_text(Some(member.cluster.savings_band.as_str()), fp),
        "cluster" => eval_text(Some(member.cluster.cluster_id.as_str()), fp),
        "clusterKey" => eval_text(Some(member.cluster.cluster_key.as_str()), fp),
        "clusterNum" => eval_int(Some(member.cluster.cluster_num), fp),
        "reclaimableBytes" => eval_int(i64::try_from(member.cluster.reclaimable_bytes).ok(), fp),
        "memberCount" => eval_int(i64::try_from(member.cluster.valid_member_count).ok(), fp),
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
        "work.title" => eval_text(
            member.work_bindings.first().map(|w| w.work_title.as_str()),
            fp,
        ),
        "work.rating100" => eval_int(
            member.work_bindings.first().and_then(|w| w.rating100),
            fp,
        ),
        _ => false,
    }
}
