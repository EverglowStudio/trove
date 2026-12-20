//! 4-level Similar media hierarchy engine (`similarity` -> `savingsBand` -> `cluster` -> `file`),
//! with full Work-title / Work-rating grouping, incremental cluster projection maintenance,
//! and full cluster media sequence resolution.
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
//! - Two-phase execution (`SimilarProjectionState` -> window selection -> `hydrate_similar_page`)
//!   so full cluster/file/binding details are hydrated ONLY for the selected page rows.

use super::{
    CursorSortKey, GroupSegment, IndexedRow, IndexedRowTarget, ViewResultRow, ViewRowPayload,
    batch,
    random::canonical_random_key_hex,
    works::{civil_days_to_midnight_ms, eval_int, eval_text, resolve_artifact_import_ms},
};
use crate::library::{
    ItemChangeSummary, ItemContentKind, ItemFile, ItemProperties, ItemQueryScope, ItemReadVersion,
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
    views::{AppPredicate, AppViewQuery, FieldPredicate, OrderDirection, OrderKind, date_layout},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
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

const ARTIFACT_IMPORT_PATHS: [&str; 4] = [
    TimeField::LatestImport.property(),
    TimeField::LatestImport.civil_property(),
    TimeField::FirstImport.property(),
    TimeField::FirstImport.civil_property(),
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

/// Complete, deterministically ordered member sequence resolved for one Similar cluster at
/// a pinned `read_version` (used by `ViewQueryService::resolve_work_members` and Media Stage).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedSimilarClusterMembers {
    pub cluster: SimilarClusterInfo,
    pub members: Vec<SimilarMemberRow>,
    pub read_version: ItemReadVersion,
}

#[derive(Clone, Debug)]
pub(crate) struct RawCluster {
    pub cluster_id: String,
    pub cluster_key: String,
    pub cluster_num: i64,
    pub tier: String,
    pub tier_order: i64,
    pub savings_band: String,
    pub savings_band_order: i64,
    pub reclaimable_bytes: u64,
    pub algo_version: Option<String>,
    pub media_kind: Option<String>,
}

/// Projected per-member record cached inside `ProjectedSimilarCluster` (timezone-independent).
#[derive(Clone, Debug)]
pub(crate) struct ProjectedSimilarMember {
    pub edge_id: String,
    pub file_id: String,
    pub file_title: String,
    pub clarity_rank: i64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub effective_resolution: i64,
    pub bitrate_bps: i64,
    pub file_size: u64,
    pub similarity_bps: Option<i64>,
    pub overlap_ms: Option<i64>,
    pub analysis_version: Option<String>,
    pub max_import_instant_ms: Option<i64>,
    pub max_import_civil_days: Option<i64>,
    pub primary_work_title: Option<String>,
    pub primary_work_rating100: Option<i64>,
}

impl ProjectedSimilarMember {
    fn resolve_latest_import_ms(&self, tz: &jiff::tz::TimeZone) -> Option<i64> {
        let civil_ms = self
            .max_import_civil_days
            .and_then(|d| civil_days_to_midnight_ms(d, tz));
        match (self.max_import_instant_ms, civil_ms) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }
}

/// Projected per-cluster record cached inside `SimilarProjectionState`.
/// Retains all observed member File/Artifact/Work IDs (even for clusters currently below 2
/// valid members) so incremental invalidation catches singleton-to-active transitions cleanly.
#[derive(Clone, Debug)]
pub(crate) struct ProjectedSimilarCluster {
    pub raw: RawCluster,
    /// Deduplicated valid visible members sorted in canonical clarity order (empty if `< 2`).
    pub members: Vec<ProjectedSimilarMember>,
    pub all_file_ids: Vec<String>,
    pub all_artifact_ids: Vec<String>,
    pub all_work_ids: Vec<String>,
}

/// Versioned, incrementally maintained per-`(space, scope)` Similar cluster projection.
pub(crate) struct SimilarProjectionState {
    pub read_version: ItemReadVersion,
    pub applied_version: Vec<(u64, u32)>,
    pub clusters: BTreeMap<String, Arc<ProjectedSimilarCluster>>,
    pub file_to_clusters: BTreeMap<String, BTreeSet<String>>,
    pub artifact_to_clusters: BTreeMap<String, BTreeSet<String>>,
    pub work_to_clusters: BTreeMap<String, BTreeSet<String>>,
    pub last_used: u64,
}

impl SimilarProjectionState {
    pub(crate) fn insert_cluster(&mut self, cluster: ProjectedSimilarCluster) {
        let cid = cluster.raw.cluster_id.clone();
        self.remove_cluster(&cid);
        for fid in &cluster.all_file_ids {
            self.file_to_clusters
                .entry(fid.clone())
                .or_default()
                .insert(cid.clone());
        }
        for aid in &cluster.all_artifact_ids {
            self.artifact_to_clusters
                .entry(aid.clone())
                .or_default()
                .insert(cid.clone());
        }
        for wid in &cluster.all_work_ids {
            self.work_to_clusters
                .entry(wid.clone())
                .or_default()
                .insert(cid.clone());
        }
        self.clusters.insert(cid, Arc::new(cluster));
    }

    pub(crate) fn remove_cluster(&mut self, cluster_id: &str) {
        let Some(old) = self.clusters.remove(cluster_id) else {
            return;
        };
        for fid in &old.all_file_ids {
            remove_reverse_link(&mut self.file_to_clusters, fid, cluster_id);
        }
        for aid in &old.all_artifact_ids {
            remove_reverse_link(&mut self.artifact_to_clusters, aid, cluster_id);
        }
        for wid in &old.all_work_ids {
            remove_reverse_link(&mut self.work_to_clusters, wid, cluster_id);
        }
    }

    pub(crate) fn lookup_affected_clusters_from_reverse_maps(
        &self,
        changed_ids: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let mut affected = BTreeSet::new();
        for id in changed_ids {
            if self.clusters.contains_key(id) {
                affected.insert(id.clone());
            }
            if let Some(cs) = self.file_to_clusters.get(id) {
                affected.extend(cs.iter().cloned());
            }
            if let Some(cs) = self.artifact_to_clusters.get(id) {
                affected.extend(cs.iter().cloned());
            }
            if let Some(cs) = self.work_to_clusters.get(id) {
                affected.extend(cs.iter().cloned());
            }
        }
        affected
    }

    pub(crate) fn snapshot_clusters(&self) -> Vec<Arc<ProjectedSimilarCluster>> {
        self.clusters.values().cloned().collect()
    }
}

fn remove_reverse_link(map: &mut BTreeMap<String, BTreeSet<String>>, key: &str, cluster_id: &str) {
    if let Some(set) = map.get_mut(key) {
        set.remove(cluster_id);
        if set.is_empty() {
            map.remove(key);
        }
    }
}

/// Output of an async incremental Similar delta computation ready to apply in-place.
pub(crate) struct SimilarProjectionDelta {
    pub read_version: ItemReadVersion,
    pub applied_version: Vec<(u64, u32)>,
    pub upserts: Vec<ProjectedSimilarCluster>,
    pub removals: Vec<String>,
    pub entities_touched: u64,
}

struct SimilarEvalMember<'a> {
    cluster: &'a RawCluster,
    valid_member_count: u64,
    member: &'a ProjectedSimilarMember,
    latest_import_ms: Option<i64>,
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
    let algo_version = props
        .get(SIM_ALGO_VERSION)
        .and_then(value_as_version_string);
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

/// Project a batch of `RawCluster`s into `ProjectedSimilarCluster`s with strict scope admission.
async fn project_raw_clusters(
    library: &Library,
    scope: &ItemQueryScope,
    clusters: Vec<RawCluster>,
    read_version: &ItemReadVersion,
) -> Result<Vec<ProjectedSimilarCluster>, ConnectError> {
    if clusters.is_empty() {
        return Ok(Vec::new());
    }
    let cluster_ids: Vec<String> = clusters.iter().map(|c| c.cluster_id.clone()).collect();

    // 1. Batch-fetch scoped Cluster -> File edges.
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

    let mut all_candidate_files = BTreeSet::new();
    let mut active_candidate_files = BTreeSet::new();
    for rows in members_by_cluster.values() {
        let mut distinct_nonzero = BTreeSet::new();
        for row in rows {
            all_candidate_files.insert(row.item.id.clone());
            if row.item.kind == ItemContentKind::File
                && row.item.file.as_ref().is_some_and(|f| f.size > 0)
            {
                distinct_nonzero.insert(row.item.id.clone());
            }
        }
        if distinct_nonzero.len() >= 2 {
            active_candidate_files.extend(distinct_nonzero);
        }
    }

    if active_candidate_files.is_empty() {
        return Ok(clusters
            .into_iter()
            .map(|raw| {
                let all_file_ids: Vec<String> = members_by_cluster
                    .get(&raw.cluster_id)
                    .map(|rows| {
                        rows.iter()
                            .map(|r| r.item.id.clone())
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .collect()
                    })
                    .unwrap_or_default();
                ProjectedSimilarCluster {
                    raw,
                    members: Vec::new(),
                    all_file_ids,
                    all_artifact_ids: Vec::new(),
                    all_work_ids: Vec::new(),
                }
            })
            .collect());
    }

    let file_id_list: Vec<String> = active_candidate_files.into_iter().collect();

    // 2. Batch-resolve scoped File <- Artifact edges.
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

    let mut candidate_artifact_ids = BTreeSet::new();
    for rows in rep_by_file.values() {
        for row in rows {
            candidate_artifact_ids.insert(row.item.id.clone());
        }
    }
    let artifact_id_list: Vec<String> = candidate_artifact_ids.into_iter().collect();

    // 3. Batch-resolve scoped Artifact <- Work edges.
    let works_by_artifact = if artifact_id_list.is_empty() {
        BTreeMap::new()
    } else {
        batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &artifact_id_list,
            WORK_ARTIFACT_RELATION,
            ItemRelationDirection::Incoming,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?
    };

    struct FileBindingSummary {
        primary_work_id: String,
        primary_work_title: String,
        bound_artifact_ids: BTreeSet<String>,
        bound_work_ids: BTreeSet<String>,
    }
    let mut binding_summary_by_file: BTreeMap<String, FileBindingSummary> = BTreeMap::new();
    for (file_id, rep_rows) in &rep_by_file {
        let mut best_key: Option<(String, String, String, String)> = None;
        let mut bound_artifacts = BTreeSet::new();
        let mut bound_works = BTreeSet::new();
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
                bound_works.insert(work_row.item.id.clone());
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
                    bound_work_ids: bound_works,
                },
            );
        }
    }

    // Deduplicate valid bound files per cluster and collect IDs to hydrate.
    let mut needed_file_ids = BTreeSet::new();
    let mut needed_artifact_ids = BTreeSet::new();
    let mut needed_work_ids = BTreeSet::new();
    let mut cluster_deduped: Vec<(RawCluster, BTreeMap<String, &ItemAssertion>, Vec<String>)> =
        Vec::with_capacity(clusters.len());

    for raw in clusters {
        let raw_members = members_by_cluster.get(&raw.cluster_id);
        let mut all_fids = BTreeSet::new();
        let mut deduped: BTreeMap<String, &ItemAssertion> = BTreeMap::new();
        if let Some(rows) = raw_members {
            for row in rows {
                all_fids.insert(row.item.id.clone());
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
        }
        if deduped.len() >= 2 {
            for fid in deduped.keys() {
                needed_file_ids.insert(fid.clone());
                if let Some(bsum) = binding_summary_by_file.get(fid) {
                    needed_artifact_ids.extend(bsum.bound_artifact_ids.iter().cloned());
                    needed_work_ids.insert(bsum.primary_work_id.clone());
                }
            }
        } else {
            deduped.clear();
        }
        cluster_deduped.push((raw, deduped, all_fids.into_iter().collect()));
    }

    let needed_file_list: Vec<String> = needed_file_ids.into_iter().collect();
    let file_props = batch::fetch_item_properties_batched(
        library,
        &needed_file_list,
        &FULL_FILE_ANALYSIS_PATHS,
        read_version,
    )
    .await?;

    let needed_art_list: Vec<String> = needed_artifact_ids.into_iter().collect();
    let artifact_props = batch::fetch_item_properties_batched(
        library,
        &needed_art_list,
        &ARTIFACT_IMPORT_PATHS,
        read_version,
    )
    .await?;

    let needed_work_list: Vec<String> = needed_work_ids.into_iter().collect();
    let work_props = batch::fetch_item_properties_batched(
        library,
        &needed_work_list,
        &[RATING100],
        read_version,
    )
    .await?;

    // Precompute timezone-independent raw import bounds per bound File.
    let mut import_raw_by_file: BTreeMap<String, (Option<i64>, Option<i64>)> = BTreeMap::new();
    for (file_id, bsum) in &binding_summary_by_file {
        let mut max_instant: Option<i64> = None;
        let mut max_civil: Option<i64> = None;
        for art_id in &bsum.bound_artifact_ids {
            if let Some(p) = artifact_props.get(art_id) {
                for field in [TimeField::LatestImport, TimeField::FirstImport] {
                    if let Some(ms) = p.get(field.property()).and_then(Value::as_i64) {
                        max_instant = Some(max_instant.map_or(ms, |cur| cur.max(ms)));
                        break;
                    }
                    if let Some(days) = p.get(field.civil_property()).and_then(Value::as_i64) {
                        max_civil = Some(max_civil.map_or(days, |cur| cur.max(days)));
                        break;
                    }
                }
            }
        }
        import_raw_by_file.insert(file_id.clone(), (max_instant, max_civil));
    }

    let mut projected = Vec::with_capacity(cluster_deduped.len());
    for (raw, deduped, all_file_ids) in cluster_deduped {
        let mut all_art_ids = BTreeSet::new();
        let mut all_work_ids = BTreeSet::new();
        for fid in &all_file_ids {
            if let Some(bsum) = binding_summary_by_file.get(fid) {
                all_art_ids.extend(bsum.bound_artifact_ids.iter().cloned());
                all_work_ids.extend(bsum.bound_work_ids.iter().cloned());
            }
        }

        let mut members = Vec::with_capacity(deduped.len());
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
            let analysis_version = f_props
                .and_then(|p| p.get(MEDIA_ANALYSIS_VERSION))
                .and_then(value_as_version_string)
                .or_else(|| raw.algo_version.clone());
            let bsum = binding_summary_by_file.get(&file_id);
            let primary_work_title = bsum.map(|b| b.primary_work_title.clone());
            let primary_work_rating100 = bsum.and_then(|b| {
                work_props
                    .get(&b.primary_work_id)
                    .and_then(|p| p.get(RATING100))
                    .and_then(Value::as_i64)
            });
            let (max_import_instant_ms, max_import_civil_days) = import_raw_by_file
                .get(&file_id)
                .copied()
                .unwrap_or((None, None));

            members.push(ProjectedSimilarMember {
                edge_id: row.edge.id.clone(),
                file_id,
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
                max_import_instant_ms,
                max_import_civil_days,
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

        projected.push(ProjectedSimilarCluster {
            raw,
            members,
            all_file_ids,
            all_artifact_ids: all_art_ids.into_iter().collect(),
            all_work_ids: all_work_ids.into_iter().collect(),
        });
    }

    Ok(projected)
}

/// Cold build of a `SimilarProjectionState` for `(space, scope)`.
pub(crate) async fn build_similar_projection_cold(
    library: &Library,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
    applied_version: Vec<(u64, u32)>,
) -> Result<SimilarProjectionState, ConnectError> {
    let raw_clusters = batch::fetch_items_of_type(
        library,
        scope,
        SIMILARITY_CLUSTER_TYPE,
        None,
        &CLUSTER_METADATA_PATHS,
        read_version,
    )
    .await?;

    let parsed: Vec<RawCluster> = raw_clusters
        .into_iter()
        .filter_map(|(summary, props)| parse_raw_cluster(summary.id, &props))
        .collect();

    let projected = project_raw_clusters(library, scope, parsed, read_version).await?;

    let mut state = SimilarProjectionState {
        read_version: read_version.clone(),
        applied_version,
        clusters: BTreeMap::new(),
        file_to_clusters: BTreeMap::new(),
        artifact_to_clusters: BTreeMap::new(),
        work_to_clusters: BTreeMap::new(),
        last_used: 0,
    };
    for cluster in projected {
        state.insert_cluster(cluster);
    }
    Ok(state)
}

/// Incrementally compute ONLY the changed Similar clusters affected by `summary`.
/// Unrelated background Work/Artifact/File imports touch ZERO clusters!
pub(crate) async fn compute_similar_projection_delta(
    library: &Library,
    scope: &ItemQueryScope,
    summary: &ItemChangeSummary,
    mut affected_cluster_ids: BTreeSet<String>,
    read_version: &ItemReadVersion,
    applied_version: Vec<(u64, u32)>,
) -> Result<SimilarProjectionDelta, ConnectError> {
    let mut all_changed: BTreeSet<String> = summary.touched_item_ids.clone();
    all_changed.extend(summary.edge_endpoint_ids.iter().cloned());

    if all_changed.is_empty() && affected_cluster_ids.is_empty() {
        return Ok(SimilarProjectionDelta {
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
        &CLUSTER_METADATA_PATHS,
        read_version,
    )
    .await?;

    let mut changed_file_ids = BTreeSet::new();
    let mut changed_artifact_ids = BTreeSet::new();
    let mut changed_work_ids = BTreeSet::new();
    for (id, (item_sum, _)) in &fetched_changed {
        if item_sum.types.iter().any(|t| t == SIMILARITY_CLUSTER_TYPE) {
            affected_cluster_ids.insert(id.clone());
        }
        if item_sum.types.iter().any(|t| t == FILE_TYPE) {
            changed_file_ids.insert(id.clone());
        }
        if item_sum.types.iter().any(|t| t == ARTIFACT_TYPE) {
            changed_artifact_ids.insert(id.clone());
        }
        if item_sum.types.iter().any(|t| t == WORK_TYPE) {
            changed_work_ids.insert(id.clone());
        }
    }

    // If a changed/restored Work is attached to Artifacts -> Files -> Clusters, trace
    // Work -> Artifact via live scoped edges so restored Works whose reverse-map entry
    // was removed on deletion rediscover their clusters without editing edges.
    if !changed_work_ids.is_empty() {
        let w_list: Vec<String> = changed_work_ids.into_iter().collect();
        let arts_by_work = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &w_list,
            WORK_ARTIFACT_RELATION,
            ItemRelationDirection::Outgoing,
            Some(ARTIFACT_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in arts_by_work.values() {
            for row in rows {
                changed_artifact_ids.insert(row.item.id.clone());
            }
        }
    }

    // If a changed Artifact is attached to a File in a cluster, find those Files -> Clusters.
    if !changed_artifact_ids.is_empty() {
        let a_list: Vec<String> = changed_artifact_ids.into_iter().collect();
        let files_by_art = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &a_list,
            ARTIFACT_FILE_RELATION,
            ItemRelationDirection::Outgoing,
            Some(FILE_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in files_by_art.values() {
            for row in rows {
                changed_file_ids.insert(row.item.id.clone());
            }
        }
    }

    // Check if any changed File belongs to a live Similarity Cluster (incoming `trove:similarity_member`).
    if !changed_file_ids.is_empty() {
        let f_list: Vec<String> = changed_file_ids.into_iter().collect();
        let clusters_by_file = batch::fetch_scoped_assertions_batched(
            library,
            scope,
            &f_list,
            SIMILARITY_MEMBER_RELATION,
            ItemRelationDirection::Incoming,
            Some(SIMILARITY_CLUSTER_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        for rows in clusters_by_file.values() {
            for row in rows {
                affected_cluster_ids.insert(row.item.id.clone());
            }
        }
    }

    let entities_touched = affected_cluster_ids.len() as u64;
    if affected_cluster_ids.is_empty() {
        return Ok(SimilarProjectionDelta {
            read_version: read_version.clone(),
            applied_version,
            upserts: Vec::new(),
            removals: Vec::new(),
            entities_touched: 0,
        });
    }

    let missing_cluster_ids: Vec<String> = affected_cluster_ids
        .iter()
        .filter(|id| !fetched_changed.contains_key(*id))
        .cloned()
        .collect();
    if !missing_cluster_ids.is_empty() {
        let extra = batch::fetch_items_by_ids(
            library,
            scope,
            &missing_cluster_ids,
            &CLUSTER_METADATA_PATHS,
            read_version,
        )
        .await?;
        fetched_changed.extend(extra);
    }

    let mut raw_to_project = Vec::new();
    let mut removals = Vec::new();
    for cid in &affected_cluster_ids {
        let Some((item_sum, props)) = fetched_changed.remove(cid) else {
            removals.push(cid.clone());
            continue;
        };
        if !item_sum.types.iter().any(|t| t == SIMILARITY_CLUSTER_TYPE) {
            removals.push(cid.clone());
            continue;
        }
        if let Some(parsed) = parse_raw_cluster(cid.clone(), &props) {
            raw_to_project.push(parsed);
        } else {
            removals.push(cid.clone());
        }
    }

    let upserts = project_raw_clusters(library, scope, raw_to_project, read_version).await?;

    Ok(SimilarProjectionDelta {
        read_version: read_version.clone(),
        applied_version,
        upserts,
        removals,
        entities_touched,
    })
}

/// Evaluate `query` purely in-memory over projected clusters to build sorted `IndexedRow`s.
pub(crate) fn index_similar_from_clusters(
    clusters: &[Arc<ProjectedSimilarCluster>],
    query: &AppViewQuery,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let tz = resolve_group_tz(query)?;
    let mut indexed = Vec::new();

    for cluster in clusters {
        if cluster.members.len() < 2 {
            continue;
        }
        let valid_member_count = cluster.members.len() as u64;
        let mut surviving = Vec::with_capacity(cluster.members.len());
        for member in &cluster.members {
            let eval_member = SimilarEvalMember {
                cluster: &cluster.raw,
                valid_member_count,
                member,
                latest_import_ms: member.resolve_latest_import_ms(&tz),
            };
            if let Some(pred) = &query.predicate
                && !eval_similar_predicate(&eval_member, pred)?
            {
                continue;
            }
            surviving.push(eval_member);
        }
        if surviving.len() < 2 {
            continue;
        }
        for eval_member in surviving {
            let (group_segments, sort_keys) = build_similar_sort_and_groups(&eval_member, query);
            let row_id = format!(
                "{}:{}",
                eval_member.cluster.cluster_id, eval_member.member.file_id
            );
            indexed.push(IndexedRow {
                row_id,
                target: IndexedRowTarget::SimilarMember {
                    cluster_id: eval_member.cluster.cluster_id.clone(),
                    file_id: eval_member.member.file_id.clone(),
                    edge_id: eval_member.member.edge_id.clone(),
                    clarity_rank: eval_member.member.clarity_rank,
                    valid_member_count: eval_member.valid_member_count,
                },
                group_segments,
                sort_keys,
            });
        }
    }
    Ok(indexed)
}

/// One-shot fallback when no local `Owner` is attached.
pub(crate) async fn index_similar_direct(
    library: &Library,
    query: &AppViewQuery,
    scope: &ItemQueryScope,
    read_version: &ItemReadVersion,
) -> Result<Vec<IndexedRow>, ConnectError> {
    let state = build_similar_projection_cold(library, scope, read_version, Vec::new()).await?;
    let clusters = state.snapshot_clusters();
    index_similar_from_clusters(&clusters, query)
}

/// Resolve the complete ordered visible member sequence of one Similar cluster at a pinned
/// `read_version` (in canonical clarity order, strictly scope-filtered).
pub async fn resolve_similar_cluster_members_at_version(
    library: &Library,
    cluster_id: &str,
    scope: &ItemQueryScope,
    group_tz: Option<&str>,
    read_version: &ItemReadVersion,
) -> Result<ResolvedSimilarClusterMembers, ConnectError> {
    let mut raw_map = batch::fetch_items_by_ids(
        library,
        scope,
        &[cluster_id.to_owned()],
        &CLUSTER_METADATA_PATHS,
        read_version,
    )
    .await?;
    let Some((summary, props)) = raw_map.remove(cluster_id) else {
        return Err(ConnectError::not_found(
            "similarity cluster is not accessible in current scope",
        ));
    };
    if !summary.types.iter().any(|t| t == SIMILARITY_CLUSTER_TYPE) {
        return Err(ConnectError::failed_precondition(
            "target item is not a similarity cluster",
        ));
    }
    let Some(raw) = parse_raw_cluster(cluster_id.to_owned(), &props) else {
        return Err(ConnectError::failed_precondition(
            "similarity cluster is missing required analysis metadata",
        ));
    };

    let projected = project_raw_clusters(library, scope, vec![raw], read_version).await?;
    let Some(cluster) = projected.into_iter().next() else {
        return Err(ConnectError::not_found("similarity cluster not found"));
    };
    let valid_member_count = cluster.members.len() as u64;
    let cluster_info = SimilarClusterInfo {
        cluster_id: cluster.raw.cluster_id.clone(),
        cluster_key: cluster.raw.cluster_key.clone(),
        cluster_num: cluster.raw.cluster_num,
        tier: cluster.raw.tier.clone(),
        tier_order: cluster.raw.tier_order,
        savings_band: cluster.raw.savings_band.clone(),
        savings_band_order: cluster.raw.savings_band_order,
        reclaimable_bytes: cluster.raw.reclaimable_bytes,
        valid_member_count,
        algo_version: cluster.raw.algo_version.clone(),
        media_kind: cluster.raw.media_kind.clone(),
    };
    if cluster.members.is_empty() {
        return Ok(ResolvedSimilarClusterMembers {
            cluster: cluster_info,
            members: Vec::new(),
            read_version: read_version.clone(),
        });
    }

    let query = AppViewQuery {
        group_tz: group_tz.map(str::to_owned),
        ..Default::default()
    };
    let page_rows: Vec<IndexedRow> = cluster
        .members
        .iter()
        .map(|m| IndexedRow {
            row_id: format!("{}:{}", cluster.raw.cluster_id, m.file_id),
            target: IndexedRowTarget::SimilarMember {
                cluster_id: cluster.raw.cluster_id.clone(),
                file_id: m.file_id.clone(),
                edge_id: m.edge_id.clone(),
                clarity_rank: m.clarity_rank,
                valid_member_count,
            },
            group_segments: Vec::new(),
            sort_keys: Vec::new(),
        })
        .collect();

    let hydrated = hydrate_similar_page(library, &query, scope, &page_rows, read_version).await?;
    let members = hydrated
        .into_iter()
        .map(|row| match row.payload {
            ViewRowPayload::SimilarMember(m) => Ok(*m),
            _ => Err(ConnectError::internal("expected SimilarMember row payload")),
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ResolvedSimilarClusterMembers {
        cluster: cluster_info,
        members,
        read_version: read_version.clone(),
    })
}

// ============================================================================
// Phase 2: Bounded Page Hydration
// ============================================================================

/// Phase 2: Hydrate full `SimilarMemberRow` details (cluster info, file metadata, full
/// analysis properties, and all scoped live visible Work bindings) ONLY for the selected
/// page rows (`<= 128` rows, or one full cluster during `resolve_similar_cluster_members`).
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
                    (
                        cluster_id.clone(),
                        edge.item.id.clone(),
                        edge.edge.id.clone(),
                    ),
                    edge,
                );
            }
        }
    }

    // 3. Hydrate full File analysis properties ONLY for this page's files.
    let file_props = batch::fetch_item_properties_batched(
        library,
        &file_id_list,
        &FULL_FILE_ANALYSIS_PATHS,
        read_version,
    )
    .await?;

    // 4. Fetch scoped File <- Artifact <- Work bindings ONLY for this page's files.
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
                .or_else(|| {
                    a_props
                        .and_then(|p| p.get(MEDIA_ROLE))
                        .and_then(Value::as_str)
                })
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
        let Some(edge_row) =
            page_edges.get(&(cluster_id.clone(), file_id.clone(), edge_id.clone()))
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

// ============================================================================
// Grouping, sorting, and predicate evaluation
// ============================================================================

fn resolve_group_tz(query: &AppViewQuery) -> Result<jiff::tz::TimeZone, ConnectError> {
    let tz_name = query.group_tz.as_deref().unwrap_or(date_layout::GROUP_TZ);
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
    eval: &SimilarEvalMember<'_>,
    query: &AppViewQuery,
) -> (Vec<GroupSegment>, Vec<CursorSortKey>) {
    // Group-level random keys depend ONLY on `(seed, parent_scope_stable_ids, group_stable_id)`,
    // ensuring every member of a cluster gets the exact same group-level sort key prefix!
    let mut group_segments = Vec::with_capacity(query.groups.len());
    let mut sort_keys = Vec::new();
    let mut parent_stable_ids: Vec<String> = Vec::new();

    for (lvl, group_field) in query.groups.iter().enumerate() {
        let scope_prefix = &query.groups[..lvl];
        let (g_key, g_label, g_present) = similar_group_key(eval, group_field);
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
                    sort_keys.push(CursorSortKey::asc_int(Some(eval.cluster.tier_order)));
                }
                "savingsBand" => {
                    sort_keys.push(CursorSortKey::asc_int(Some(
                        eval.cluster.savings_band_order,
                    )));
                }
                "cluster" => {
                    sort_keys.push(CursorSortKey::desc_int(
                        i64::try_from(eval.cluster.reclaimable_bytes).ok(),
                    ));
                }
                _ => {
                    sort_keys.push(CursorSortKey::text(
                        OrderDirection::Asc,
                        g_present.then(|| g_key.clone()),
                    ));
                }
            }
        } else {
            for order in scope_orders {
                match &order.kind {
                    OrderKind::Field { field, direction } => {
                        push_similar_field_sort_keys(eval, field, *direction, &mut sort_keys);
                    }
                    OrderKind::Random { seed } => {
                        let hex = canonical_random_key_hex(seed, &parent_refs, &g_key);
                        sort_keys.push(CursorSortKey::random_hash(hex));
                    }
                }
            }
        }
        // Deterministic group tie-break by stable group key ASC (missing group always last).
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
    if leaf_orders.is_empty() {
        push_clarity_sort_keys(eval, OrderDirection::Asc, &mut sort_keys);
    } else {
        for order in leaf_orders {
            match &order.kind {
                OrderKind::Field { field, direction } => {
                    push_similar_field_sort_keys(eval, field, *direction, &mut sort_keys);
                }
                OrderKind::Random { seed } => {
                    let hex = canonical_random_key_hex(seed, &parent_refs, &eval.member.file_id);
                    sort_keys.push(CursorSortKey::random_hash(hex));
                }
            }
        }
    }
    // Final deterministic tie-breaker: `file_id ASC`.
    sort_keys.push(CursorSortKey::text(
        OrderDirection::Asc,
        Some(eval.member.file_id.clone()),
    ));

    (group_segments, sort_keys)
}

fn similar_group_key(eval: &SimilarEvalMember<'_>, field: &str) -> (String, String, bool) {
    match field {
        "similarity" => (eval.cluster.tier.clone(), eval.cluster.tier.clone(), true),
        "savingsBand" => (
            eval.cluster.savings_band.clone(),
            eval.cluster.savings_band.clone(),
            true,
        ),
        "cluster" => (
            eval.cluster.cluster_id.clone(),
            eval.cluster.cluster_key.clone(),
            true,
        ),
        "mediaKind" => match &eval.cluster.media_kind {
            Some(kind) => (kind.clone(), kind.clone(), true),
            None => ("unknown".into(), "unknown".into(), false),
        },
        "clarityGrade" => (
            eval.member.clarity_grade.clone(),
            eval.member.clarity_grade.clone(),
            true,
        ),
        "work.title" => match eval.member.primary_work_title.as_deref() {
            Some(title) if !title.is_empty() => (title.to_owned(), title.to_owned(), true),
            _ => ("untitled".into(), "untitled".into(), false),
        },
        "work.rating100" => match eval.member.primary_work_rating100 {
            Some(r) => (format!("{r:03}"), format!("{r}"), true),
            None => ("unrated".into(), "unrated".into(), false),
        },
        _ => ("unknown".into(), "unknown".into(), false),
    }
}

fn push_clarity_sort_keys(
    eval: &SimilarEvalMember<'_>,
    direction: OrderDirection,
    out: &mut Vec<CursorSortKey>,
) {
    let metric_dir = match direction {
        OrderDirection::Asc => OrderDirection::Desc,
        OrderDirection::Desc => OrderDirection::Asc,
    };
    out.push(CursorSortKey::int(
        metric_dir,
        Some(eval.member.clarity_score),
    ));
    out.push(CursorSortKey::int(
        metric_dir,
        Some(eval.member.effective_resolution),
    ));
    out.push(CursorSortKey::int(
        metric_dir,
        Some(eval.member.bitrate_bps),
    ));
    out.push(CursorSortKey::int(
        metric_dir,
        i64::try_from(eval.member.file_size).ok(),
    ));
    out.push(CursorSortKey::text(
        direction,
        Some(eval.member.file_id.clone()),
    ));
}

fn push_similar_field_sort_keys(
    eval: &SimilarEvalMember<'_>,
    field: &str,
    direction: OrderDirection,
    out: &mut Vec<CursorSortKey>,
) {
    match field {
        "similarity" => out.push(CursorSortKey::text(
            direction,
            Some(eval.cluster.tier.clone()),
        )),
        "tierOrder" => out.push(CursorSortKey::int(direction, Some(eval.cluster.tier_order))),
        "savingsBand" => out.push(CursorSortKey::text(
            direction,
            Some(eval.cluster.savings_band.clone()),
        )),
        "savingsBandOrder" => out.push(CursorSortKey::int(
            direction,
            Some(eval.cluster.savings_band_order),
        )),
        "cluster" => out.push(CursorSortKey::text(
            direction,
            Some(eval.cluster.cluster_id.clone()),
        )),
        "clusterKey" => out.push(CursorSortKey::text(
            direction,
            Some(eval.cluster.cluster_key.clone()),
        )),
        "clusterNum" => out.push(CursorSortKey::int(
            direction,
            Some(eval.cluster.cluster_num),
        )),
        "reclaimableBytes" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(eval.cluster.reclaimable_bytes).ok(),
        )),
        "memberCount" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(eval.valid_member_count).ok(),
        )),
        "clarityRank" => push_clarity_sort_keys(eval, direction, out),
        "clarityScore" => out.push(CursorSortKey::int(
            direction,
            Some(eval.member.clarity_score),
        )),
        "clarityGrade" => out.push(CursorSortKey::text(
            direction,
            Some(eval.member.clarity_grade.clone()),
        )),
        "effectiveResolution" => out.push(CursorSortKey::int(
            direction,
            Some(eval.member.effective_resolution),
        )),
        "bitrateBps" => out.push(CursorSortKey::int(direction, Some(eval.member.bitrate_bps))),
        "fileSize" => out.push(CursorSortKey::int(
            direction,
            i64::try_from(eval.member.file_size).ok(),
        )),
        "similarityBps" => out.push(CursorSortKey::int(direction, eval.member.similarity_bps)),
        "overlapMs" => out.push(CursorSortKey::int(direction, eval.member.overlap_ms)),
        "mediaKind" => out.push(CursorSortKey::text(
            direction,
            eval.cluster.media_kind.clone(),
        )),
        "file.latestImport" => out.push(CursorSortKey::int(direction, eval.latest_import_ms)),
        "file.title" => out.push(CursorSortKey::text(
            direction,
            Some(eval.member.file_title.clone()),
        )),
        "work.title" => out.push(CursorSortKey::text(
            direction,
            eval.member.primary_work_title.clone(),
        )),
        "work.rating100" => out.push(CursorSortKey::int(
            direction,
            eval.member.primary_work_rating100,
        )),
        _ => out.push(CursorSortKey::text(direction, None)),
    }
}

fn eval_similar_predicate(
    eval: &SimilarEvalMember<'_>,
    pred: &AppPredicate,
) -> Result<bool, ConnectError> {
    match pred {
        AppPredicate::All(a) => {
            for child in &a.all {
                if !eval_similar_predicate(eval, child)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        AppPredicate::Any(a) => {
            for child in &a.any {
                if eval_similar_predicate(eval, child)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        AppPredicate::Not(n) => Ok(!eval_similar_predicate(eval, &n.not)?),
        AppPredicate::TimeRange(wrapped) => {
            let (start_ms, end_ms) = wrapped.time_range.resolve_bounds()?;
            let ts = match wrapped.time_range.field.as_str() {
                "file.latestImport" => eval.latest_import_ms,
                _ => None,
            };
            let Some(val) = ts else {
                return Ok(false);
            };
            Ok(start_ms.is_none_or(|s| val >= s) && end_ms.is_none_or(|e| val < e))
        }
        AppPredicate::Field(fp) => Ok(eval_similar_field_predicate(eval, fp)),
    }
}

fn eval_similar_field_predicate(eval: &SimilarEvalMember<'_>, fp: &FieldPredicate) -> bool {
    match fp.field.as_str() {
        "similarity" => eval_text(Some(eval.cluster.tier.as_str()), fp),
        "savingsBand" => eval_text(Some(eval.cluster.savings_band.as_str()), fp),
        "cluster" => eval_text(Some(eval.cluster.cluster_id.as_str()), fp),
        "clusterKey" => eval_text(Some(eval.cluster.cluster_key.as_str()), fp),
        "clusterNum" => eval_int(Some(eval.cluster.cluster_num), fp),
        "reclaimableBytes" => eval_int(i64::try_from(eval.cluster.reclaimable_bytes).ok(), fp),
        "memberCount" => eval_int(i64::try_from(eval.valid_member_count).ok(), fp),
        "clarityScore" => eval_int(Some(eval.member.clarity_score), fp),
        "clarityGrade" => eval_text(Some(eval.member.clarity_grade.as_str()), fp),
        "effectiveResolution" => eval_int(Some(eval.member.effective_resolution), fp),
        "bitrateBps" => eval_int(Some(eval.member.bitrate_bps), fp),
        "fileSize" => eval_int(i64::try_from(eval.member.file_size).ok(), fp),
        "similarityBps" => eval_int(eval.member.similarity_bps, fp),
        "overlapMs" => eval_int(eval.member.overlap_ms, fp),
        "algoVersion" => eval_text(eval.member.analysis_version.as_deref(), fp),
        "mediaKind" => eval_text(eval.cluster.media_kind.as_deref(), fp),
        "file.latestImport" => eval_int(eval.latest_import_ms, fp),
        "file.title" => eval_text(Some(eval.member.file_title.as_str()), fp),
        "work.title" => eval_text(eval.member.primary_work_title.as_deref(), fp),
        "work.rating100" => eval_int(eval.member.primary_work_rating100, fp),
        _ => false,
    }
}
