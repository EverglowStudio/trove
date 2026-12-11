//! Weft CRDT discovery, CRDT cluster hydration on fresh SQLite, Phase 0 reconciliation,
//! Phase 1 parallel analysis + incremental MIH re-clustering, CRDT ignore-marker
//! filtering, and `ChangeSummaryBatchPacker`-bounded Lane 1 & Lane 2 single-flight paced sync.

use crate::{
    cluster::build_clusters,
    contract::{
        ALGO_VERSION, MediaKind, PROP_MEDIA_ANALYSIS_VERSION, PROP_MEDIA_ANALYZED_HASH,
        PROP_MEDIA_BITRATE_BPS, PROP_MEDIA_CLARITY_FLAGS, PROP_MEDIA_CLARITY_GRADE,
        PROP_MEDIA_CLARITY_SCORE, PROP_MEDIA_CODEC, PROP_MEDIA_EFFECTIVE_RESOLUTION,
        PROP_MEDIA_FP_ALGO, PROP_MEDIA_FP_DIGEST, PROP_MEDIA_FPS_MILLI, PROP_MEDIA_PDQ_HEX,
        PROP_MEDIA_VPDQ_SUMMARY, PROP_SIM_ALGO_VERSION, PROP_SIM_CLARITY_GRADE,
        PROP_SIM_CLARITY_SCORE, PROP_SIM_CLUSTER_KEY, PROP_SIM_CLUSTER_NUM,
        PROP_SIM_EFFECTIVE_RESOLUTION, PROP_SIM_IGNORE_SIGNATURE, PROP_SIM_MATCH_NOTE,
        PROP_SIM_MEDIA_KIND, PROP_SIM_MEMBER_COUNT, PROP_SIM_OVERLAP_MS, PROP_SIM_RANK,
        PROP_SIM_RECLAIMABLE_BYTES, PROP_SIM_SAVINGS_BAND, PROP_SIM_SIMILARITY_BPS,
        PROP_SIM_SORT_ORDINAL, PROP_SIM_TIER, SIMILARITY_CLUSTER_EXT_NS, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION, SIMILARITY_SOURCE, SimilarityTier,
        clarity_grade, ensure_similarity_schema, format_cluster_key, is_empty_media_file,
        similarity_cluster_types, sort_ordinal,
    },
    extract::{AnalyzedMedia, ExtractConfig, ExtractError, analyze_media},
    index::{IndexedMedia, MihConfig, MihIndex, PairMatch},
    state::{
        DiscoveredFile, HydratedCrdtCluster, PendingCas, PendingLane1File, StateDb, StateError,
        StoredCluster, StoredClusterMember, current_epoch_ms,
    },
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, watch};
use trove_core::library::{
    ItemContentKind, ItemEdge, ItemEdgePredicate, ItemFilter, ItemMutation, ItemOrderTarget,
    ItemPredicate, ItemProperties, ItemPropertyFilter, ItemPropertyOperator, ItemQuery,
    ItemQueryPageRequest, ItemQueryScope, ItemRef, ItemRelationDirection, ItemScalar, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, CONFIRMED_PROPERTY,
        ChangeSummaryBatchPacker, ChangeSummaryBudgetLimits, EXTERNAL_ID_PROPERTY, ExternalId,
        FILE_TYPE, SOURCE_PROPERTY, facts::MEDIA_KIND,
    },
};
use weft_core::{
    ConnectError,
    items::{ItemPropertyMutation, ItemPropertyValue},
};

const MAX_INLINE_CLUSTER_CREATE_MEMBERS: usize = 24;
const ADAPTIVE_RTT_THRESHOLD_MS: u64 = 500;
const ADAPTIVE_MAX_BACKOFF_MS: u64 = 10_000;

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("weft RPC error: {0}")]
    Connect(#[from] ConnectError),
    #[error("state store error: {0}")]
    State(#[from] StateError),
    #[error("invalid CAS hash for path resolution: {0}")]
    InvalidCasHash(String),
    #[error("unsafe CAS path (symlink or root escape): {0}")]
    UnsafeCasPath(PathBuf),
    #[error("CAS object missing: {0}")]
    CasObjectMissing(PathBuf),
    #[error(
        "refusing to overwrite unrelated existing CRDT cluster key {cluster_key} ({existing_item_id})"
    )]
    ClusterKeyCollision {
        cluster_key: String,
        existing_item_id: String,
    },
    #[error("cancelled")]
    Cancelled,
}

/// Filter selecting which media kinds an analyzer run handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaKindFilter {
    Video,
    Image,
    All,
}

impl MediaKindFilter {
    pub fn matches(self, kind: MediaKind) -> bool {
        match self {
            Self::Video => kind == MediaKind::Video,
            Self::Image => kind == MediaKind::Image,
            Self::All => true,
        }
    }

    pub fn kinds(self) -> &'static [MediaKind] {
        match self {
            Self::Video => &[MediaKind::Video],
            Self::Image => &[MediaKind::Image],
            Self::All => &[MediaKind::Video, MediaKind::Image],
        }
    }

    pub fn single(self) -> Option<MediaKind> {
        match self {
            Self::Video => Some(MediaKind::Video),
            Self::Image => Some(MediaKind::Image),
            Self::All => None,
        }
    }
}

/// Runtime options for one analyzer cycle.
#[derive(Clone, Debug)]
pub struct AnalyzerConfig {
    pub cas_root: PathBuf,
    pub media_kind_filter: MediaKindFilter,
    pub workers: usize,
    pub batch_interval_ms: u64,
    pub cluster_every: usize,
    pub extract: ExtractConfig,
    pub dry_run: bool,
}

/// Metrics returned by one completed pass (`run_analysis_cycle`).
#[derive(Clone, Copy, Debug, Default)]
pub struct CycleReport {
    pub discovered_files: usize,
    pub hydrated_clusters: usize,
    pub phase0_clusters_flushed: usize,
    pub backfilled_cluster_nums: usize,
    pub analyzed_ok: usize,
    pub analyzed_errors: usize,
    pub lane1_files_flushed: usize,
    pub lane2_clusters_flushed: usize,
    pub cancelled: bool,
}

/// Adaptive single-flight batch pacer backing off whenever `Apply` RTT exceeds 500ms.
pub struct AdaptivePacer {
    base_ms: u64,
    current_ms: u64,
    max_ms: u64,
}

impl AdaptivePacer {
    pub fn new(base_ms: u64) -> Self {
        let max_ms = base_ms.saturating_mul(8).max(ADAPTIVE_MAX_BACKOFF_MS);
        Self {
            base_ms,
            current_ms: base_ms,
            max_ms,
        }
    }

    pub async fn pace_after_apply(
        &mut self,
        rtt: Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<(), SyncError> {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        if rtt.as_millis() as u64 > ADAPTIVE_RTT_THRESHOLD_MS {
            let next = (self.current_ms.max(250))
                .saturating_mul(2)
                .min(self.max_ms);
            tracing::warn!(
                rtt_ms = rtt.as_millis() as u64,
                backoff_ms = next,
                "CRDT Apply RTT exceeded 500ms; backing off batch pacing"
            );
            self.current_ms = next;
        } else if self.current_ms > self.base_ms {
            self.current_ms = ((self.current_ms + self.base_ms) / 2).max(self.base_ms);
        }

        if self.current_ms == 0 {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(self.current_ms)) => Ok(()),
            _ = wait_for_shutdown(shutdown) => Err(SyncError::Cancelled),
        }
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            break;
        }
    }
}

/// Resolve a strict 64-character lowercase hex CAS hash to
/// `<cas_root>/<h[0..2]>/<h[2..4]>/<h>`.
pub fn resolve_cas_path(cas_root: &Path, cas_hash: &str) -> Result<PathBuf, SyncError> {
    if cas_hash.len() != 64
        || !cas_hash
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(SyncError::InvalidCasHash(cas_hash.to_owned()));
    }
    Ok(cas_root
        .join(&cas_hash[0..2])
        .join(&cas_hash[2..4])
        .join(cas_hash))
}

/// Validate that `cas_root`, both 2-char shard directories, and the leaf CAS object
/// are NOT symlinks, that the leaf is a regular file, and that its canonicalized path
/// stays strictly inside `canonicalize(cas_root)`.
pub fn validate_cas_object_path(cas_root: &Path, cas_hash: &str) -> Result<PathBuf, SyncError> {
    let leaf = resolve_cas_path(cas_root, cas_hash)?;

    let root_meta = std::fs::symlink_metadata(cas_root)
        .map_err(|_| SyncError::UnsafeCasPath(cas_root.to_path_buf()))?;
    if root_meta.file_type().is_symlink() || !root_meta.file_type().is_dir() {
        return Err(SyncError::UnsafeCasPath(cas_root.to_path_buf()));
    }

    let shard1 = cas_root.join(&cas_hash[0..2]);
    let shard2 = shard1.join(&cas_hash[2..4]);

    for dir in [&shard1, &shard2] {
        match std::fs::symlink_metadata(dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    return Err(SyncError::UnsafeCasPath(dir.to_path_buf()));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(SyncError::CasObjectMissing(leaf));
            }
            Err(_) => return Err(SyncError::UnsafeCasPath(dir.to_path_buf())),
        }
    }

    match std::fs::symlink_metadata(&leaf) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(SyncError::UnsafeCasPath(leaf));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Err(SyncError::CasObjectMissing(leaf));
        }
        Err(_) => return Err(SyncError::UnsafeCasPath(leaf)),
    }

    let canon_root = std::fs::canonicalize(cas_root)
        .map_err(|_| SyncError::UnsafeCasPath(cas_root.to_path_buf()))?;
    let canon_leaf =
        std::fs::canonicalize(&leaf).map_err(|_| SyncError::UnsafeCasPath(leaf.clone()))?;
    if !canon_leaf.starts_with(&canon_root) {
        return Err(SyncError::UnsafeCasPath(leaf));
    }

    Ok(canon_leaf)
}

/// Discover all live represented `trove:file` items matching `media_kind_filter`
/// via keyset-paginated `Library::query` (O(N), avoiding `query_page`'s per-page
/// materialized `COUNT(*)` CTE across the full catalog).
///
/// Matches files that have at least one visible incoming `trove:representation` edge
/// from an alive `trove:artifact` carrying `trove:media_kind = <kind>` (the indexed
/// catalog edge property used by Trove for all cataloged media). Soft-deleted files
/// in Recently Deleted whose `trove:representation` edge is hidden are excluded in SQL.
pub async fn discover_files(
    library: &Library,
    filter: MediaKindFilter,
) -> Result<Vec<DiscoveredFile>, SyncError> {
    let mut discovered = Vec::new();
    let mut seen_ids = BTreeSet::new();

    for &kind in filter.kinds() {
        let predicate = ItemPredicate::And {
            predicates: vec![
                ItemFilter {
                    types: vec![FILE_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                ItemPredicate::Exists {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    direction: ItemRelationDirection::Incoming,
                    edge_predicate: ItemEdgePredicate::Filter {
                        filter: ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![MEDIA_KIND.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(kind.as_str().into()),
                            }],
                        },
                    },
                    target_predicate: Box::new(
                        ItemFilter {
                            types: vec![ARTIFACT_TYPE.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                    ),
                },
            ],
        };

        let mut after = String::new();
        let mut pages = 0usize;
        let kind_start = Instant::now();
        let kind_before = discovered.len();

        loop {
            let page = library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: predicate.clone(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            pages += 1;

            for entry in &page.entries {
                if !entry.item.alive || entry.item.kind != ItemContentKind::File {
                    continue;
                }
                let Some(file) = &entry.item.file else {
                    continue;
                };
                if file.hash.is_empty()
                    || is_empty_media_file(file.size, &file.hash)
                    || !seen_ids.insert(entry.item.id.clone())
                {
                    continue;
                }
                discovered.push(DiscoveredFile {
                    file_item_id: entry.item.id.clone(),
                    cas_hash: file.hash.clone(),
                    file_size: file.size,
                    media_kind: kind,
                    title: entry.item.title.clone(),
                    observed_synced_version: 0,
                });
            }

            if pages.is_multiple_of(100) {
                tracing::info!(
                    media_kind = kind.as_str(),
                    pages,
                    discovered_kind = discovered.len() - kind_before,
                    elapsed_ms = kind_start.elapsed().as_millis() as u64,
                    "discovering catalog media files"
                );
            }

            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }

        tracing::info!(
            media_kind = kind.as_str(),
            pages,
            discovered_kind = discovered.len() - kind_before,
            elapsed_ms = kind_start.elapsed().as_millis() as u64,
            "completed media file discovery for kind"
        );
    }

    Ok(discovered)
}

/// Query all existing live `trove:similarity_cluster` items (and their
/// `trove:similarity_member` edges) from CRDT and hydrate them into SQLite before
/// allocating any new cluster keys, advancing `sqlite_sequence` past `max(cluster_num)`.
pub async fn hydrate_existing_clusters_from_crdt(
    library: &Library,
    state: &mut StateDb,
) -> Result<usize, SyncError> {
    let mut hydrated = Vec::new();
    let mut after = String::new();

    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;

        for entry in &page.entries {
            if !entry.item.alive {
                continue;
            }
            let item = library.get(entry.item.id.clone()).await?;
            let Some(cluster_num) = item
                .properties
                .get(PROP_SIM_CLUSTER_KEY)
                .and_then(Value::as_str)
                .and_then(parse_cluster_num)
                .or_else(|| parse_cluster_num(&item.summary.title))
                .or_else(|| {
                    item.properties
                        .get(PROP_SIM_CLUSTER_NUM)
                        .and_then(Value::as_i64)
                        .filter(|&n| n > 0)
                })
            else {
                continue;
            };
            let cluster_key = format_cluster_key(cluster_num);
            let Some(tier) = item
                .properties
                .get(PROP_SIM_TIER)
                .and_then(Value::as_str)
                .and_then(SimilarityTier::parse)
            else {
                continue;
            };
            let Some(media_kind) = item
                .properties
                .get(PROP_SIM_MEDIA_KIND)
                .and_then(Value::as_str)
                .and_then(MediaKind::parse)
            else {
                continue;
            };

            let edges = list_cluster_member_edges(library, &item.summary.id).await?;
            let mut members = Vec::with_capacity(edges.len());
            for edge in edges {
                let rank = edge
                    .properties
                    .get(PROP_SIM_RANK)
                    .and_then(Value::as_i64)
                    .unwrap_or(1);
                let ord = edge
                    .properties
                    .get(PROP_SIM_SORT_ORDINAL)
                    .and_then(Value::as_i64)
                    .unwrap_or_else(|| sort_ordinal(cluster_num, rank));
                let cs = edge
                    .properties
                    .get(PROP_SIM_CLARITY_SCORE)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let grade = edge
                    .properties
                    .get(PROP_SIM_CLARITY_GRADE)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| clarity_grade(cs).to_owned());
                let eff_res = edge
                    .properties
                    .get(PROP_SIM_EFFECTIVE_RESOLUTION)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let sim_bps = edge
                    .properties
                    .get(PROP_SIM_SIMILARITY_BPS)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let overlap_ms = edge
                    .properties
                    .get(PROP_SIM_OVERLAP_MS)
                    .and_then(Value::as_i64);
                let match_note = edge
                    .properties
                    .get(PROP_SIM_MATCH_NOTE)
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                members.push(StoredClusterMember {
                    file_item_id: edge.child,
                    rank,
                    sort_ordinal: ord,
                    clarity_score: cs,
                    clarity_grade: grade,
                    effective_resolution: eff_res,
                    similarity_bps: sim_bps,
                    overlap_ms,
                    match_note,
                });
            }
            members.sort_by(|a, b| {
                a.rank
                    .cmp(&b.rank)
                    .then_with(|| a.file_item_id.cmp(&b.file_item_id))
            });

            let reclaimable_bytes = item
                .properties
                .get(PROP_SIM_RECLAIMABLE_BYTES)
                .and_then(Value::as_i64)
                .filter(|&v| v >= 0)
                .map(|v| v as u64)
                .unwrap_or(0);
            let savings_band = item
                .properties
                .get(PROP_SIM_SAVINGS_BAND)
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();

            hydrated.push(HydratedCrdtCluster {
                cluster_num,
                cluster_key,
                crdt_item_id: item.summary.id,
                tier,
                media_kind,
                reclaimable_bytes,
                savings_band,
                members,
            });
        }

        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }

    Ok(state.hydrate_crdt_clusters(&hydrated)?)
}

/// Query all alive `trove:similarity_ignore` items from CRDT and return their normalized
/// lowercase `trove:sim:ignore_signature` digests so ignored clusters are dissolved / never recreated.
pub async fn load_ignored_signatures(library: &Library) -> Result<HashSet<String>, SyncError> {
    let mut ignored = HashSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_IGNORE_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;

        for entry in &page.entries {
            if !entry.item.alive {
                continue;
            }
            let item = library.get(entry.item.id.clone()).await?;
            if let Some(sig) = item
                .properties
                .get(PROP_SIM_IGNORE_SIGNATURE)
                .and_then(Value::as_str)
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
            {
                ignored.insert(sig);
            }
        }

        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(ignored)
}

/// Diagnostics for one persisted incremental MIH pair-match update pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PairMatchUpdateStats {
    pub full_rebuild: bool,
    pub indexed_cas: usize,
    pub queried_cas: usize,
    pub pruned_cas: usize,
    pub total_pairs: usize,
}

/// Update persisted SQLite `pair_matches` for one `MediaKind` using incremental MIH
/// querying (`MihIndex::find_matches_for_indices`) for newly analyzed or changed CAS
/// hashes, falling back to full `find_all_matches` only on initial bootstrap, empty
/// cache, material `stop_video_limit` shifts, or when at least half of the corpus changed.
pub fn update_pair_matches_for_kind(
    state: &mut StateDb,
    media_kind: MediaKind,
    config: &MihConfig,
) -> Result<(Vec<PairMatch>, PairMatchUpdateStats), StateError> {
    let pairs_with_digests = state.load_indexed_media_with_digests(media_kind)?;
    let n = pairs_with_digests.len();
    let current_stop_limit = config
        .stop_video_limit
        .unwrap_or_else(|| ((n as f64) * 0.005).ceil().max(50.0) as usize)
        .max(1);

    if n < 2 {
        state.clear_pair_cache(media_kind, current_stop_limit)?;
        return Ok((
            Vec::new(),
            PairMatchUpdateStats {
                full_rebuild: false,
                indexed_cas: n,
                queried_cas: 0,
                pruned_cas: 0,
                total_pairs: 0,
            },
        ));
    }

    let (indexed, digests): (Vec<IndexedMedia>, Vec<String>) =
        pairs_with_digests.into_iter().unzip();
    let idx_by_cas: HashMap<String, usize> = indexed
        .iter()
        .enumerate()
        .map(|(i, m)| (m.id.clone(), i))
        .collect();

    let (cached_stop_limit, cached_cas) = state.pair_cache_state(media_kind)?;
    let stop_limit_shifted_materially = match cached_stop_limit {
        None => true,
        Some(prev) => {
            prev != current_stop_limit
                && current_stop_limit.abs_diff(prev) >= (prev / 10).max(5)
        }
    };

    let mut query_indices = Vec::new();
    for (i, (m, digest)) in indexed.iter().zip(&digests).enumerate() {
        if cached_cas.get(&m.id).map(String::as_str) != Some(digest.as_str()) {
            query_indices.push(i);
        }
    }
    let mut removed_or_changed = Vec::new();
    for (cas, old_digest) in &cached_cas {
        match idx_by_cas.get(cas) {
            None => removed_or_changed.push(cas.clone()),
            Some(&i) if digests[i] != *old_digest => removed_or_changed.push(cas.clone()),
            _ => {}
        }
    }

    let needs_full_rebuild = cached_cas.is_empty()
        || stop_limit_shifted_materially
        || query_indices.len().saturating_mul(2) >= n;

    if needs_full_rebuild {
        let mih = MihIndex::build(&indexed, config);
        let all_matches = mih.find_all_matches(&indexed);
        let cas_digests: Vec<(String, String)> = indexed
            .iter()
            .zip(&digests)
            .map(|(m, d)| (m.id.clone(), d.clone()))
            .collect();
        state.replace_pair_matches(
            media_kind,
            mih.stop_video_limit(),
            &cas_digests,
            &all_matches,
        )?;
        let total_pairs = all_matches.len();
        return Ok((
            all_matches,
            PairMatchUpdateStats {
                full_rebuild: true,
                indexed_cas: n,
                queried_cas: n,
                pruned_cas: removed_or_changed.len(),
                total_pairs,
            },
        ));
    }

    let queried_cas = query_indices.len();
    let pruned_cas = removed_or_changed.len();
    if !removed_or_changed.is_empty() || !query_indices.is_empty() {
        let new_matches = if query_indices.is_empty() {
            Vec::new()
        } else {
            let incremental_cfg = MihConfig {
                stop_video_limit: config.stop_video_limit.or(cached_stop_limit),
            };
            let mih = MihIndex::build(&indexed, &incremental_cfg);
            mih.find_matches_for_indices(&indexed, &query_indices)
        };
        let updated_cas: Vec<(String, String)> = query_indices
            .iter()
            .map(|&i| (indexed[i].id.clone(), digests[i].clone()))
            .collect();
        state.apply_incremental_pair_matches(
            media_kind,
            &removed_or_changed,
            &updated_cas,
            &new_matches,
        )?;
    }

    let persisted = state.load_pair_matches(media_kind, &idx_by_cas)?;
    let total_pairs = persisted.len();
    Ok((
        persisted,
        PairMatchUpdateStats {
            full_rebuild: false,
            indexed_cas: n,
            queried_cas,
            pruned_cas,
            total_pairs,
        },
    ))
}

fn parse_cluster_num(cluster_key: &str) -> Option<i64> {
    let digits = cluster_key.strip_prefix('G')?;
    let num = digits.parse::<i64>().ok()?;
    (num > 0).then_some(num)
}

/// Bounded worker pool helper with shutdown-safe `tx.send()` and explicit receiver drop
/// before joining workers so cancellation NEVER deadlocks even when the result channel is full.
pub async fn run_bounded_worker_pool<I, O, F, Fut, OnResult>(
    items: Vec<I>,
    worker_count: usize,
    channel_capacity: usize,
    shutdown: &mut watch::Receiver<bool>,
    work_fn: F,
    mut on_result: OnResult,
) -> Result<bool, SyncError>
where
    I: Send + 'static,
    O: Send + 'static,
    F: Fn(usize, I) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = O> + Send + 'static,
    OnResult: FnMut(O) -> Result<(), SyncError>,
{
    let queue = Arc::new(Mutex::new(VecDeque::from(items)));
    let work_fn = Arc::new(work_fn);
    let workers = worker_count.max(1);
    let (tx, mut rx) = mpsc::channel::<O>(channel_capacity.max(1));

    let mut handles = Vec::with_capacity(workers);
    for worker_id in 0..workers {
        let queue = Arc::clone(&queue);
        let work_fn = Arc::clone(&work_fn);
        let tx = tx.clone();
        let worker_shutdown = shutdown.clone();

        handles.push(tokio::spawn(async move {
            loop {
                if *worker_shutdown.borrow() {
                    break;
                }
                let next = {
                    let mut guard = queue.lock().await;
                    guard.pop_front()
                };
                let Some(item) = next else {
                    break;
                };
                let mut stop_work = worker_shutdown.clone();
                let res = tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut stop_work) => break,
                    r = (work_fn)(worker_id, item) => r,
                };
                let mut stop_send = worker_shutdown.clone();
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut stop_send) => break,
                    sent = tx.send(res) => {
                        if sent.is_err() {
                            break;
                        }
                    }
                }
            }
        }));
    }
    drop(tx);

    let mut cancelled = false;
    let mut callback_err = None;
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => {
                cancelled = true;
                break;
            }
            maybe_msg = rx.recv() => {
                let Some(res) = maybe_msg else {
                    break;
                };
                if let Err(err) = on_result(res) {
                    if matches!(err, SyncError::Cancelled) {
                        cancelled = true;
                    } else {
                        callback_err = Some(err);
                    }
                    break;
                }
            }
        }
    }

    // Drop `rx` BEFORE awaiting worker join handles so any worker blocked in `tx.send()`
    // wakes up immediately with `Err(SendError)` even if shutdown wasn't yet observed.
    drop(rx);
    for handle in handles {
        let _ = handle.await;
    }

    if let Some(err) = callback_err {
        return Err(err);
    }
    Ok(cancelled)
}

/// Run a complete startup CRDT cluster hydration + Phase 0 (discover + reconcile existing clusters) +
/// Phase 1 (parallel analyze + incremental MIH re-clustering + paced Lane 1 & Lane 2 flush) cycle.
pub async fn run_analysis_cycle(
    library: &Library,
    state: &mut StateDb,
    config: &AnalyzerConfig,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<CycleReport, SyncError> {
    let mut report = CycleReport::default();
    let mut pacer = AdaptivePacer::new(config.batch_interval_ms);

    if !config.dry_run {
        let installed = ensure_similarity_schema(library).await?;
        if installed {
            tracing::info!("installed additive media similarity SchemaSets (v1/v2/v3)");
        }
    }

    // Hydrate existing CRDT clusters before allocating any new `G00001..` keys
    // so a fresh or recreated `media_analysis.sqlite` never collides with existing keys.
    if !state.has_any_clusters()? {
        report.hydrated_clusters = hydrate_existing_clusters_from_crdt(library, state).await?;
        if report.hydrated_clusters > 0 {
            tracing::info!(
                hydrated_clusters = report.hydrated_clusters,
                "hydrated pre-existing CRDT similarity clusters into fresh state DB"
            );
        }
    }

    // === Phase 0: Discover files & reconcile/dissolve existing or already-analyzed clusters ===
    let discovered = discover_files(library, config.media_kind_filter).await?;
    report.discovered_files =
        state.upsert_discovered_files(&discovered, config.media_kind_filter.kinds())?;
    tracing::info!(
        discovered_files = report.discovered_files,
        "phase 0 discovery complete"
    );

    let phase0_inputs = state.load_cluster_inputs(config.media_kind_filter.single())?;
    let existing_tracks_count = state
        .load_indexed_media(config.media_kind_filter.single())?
        .len();
    if existing_tracks_count >= 2 || state.has_any_clusters()? {
        let alive_crdt_ids = list_alive_crdt_cluster_ids(library, shutdown).await?;
        let reactivated = state.reactivate_externally_restored_clusters(
            config.media_kind_filter.kinds(),
            &alive_crdt_ids,
        )?;
        if reactivated > 0 {
            tracing::info!(
                reactivated,
                "reactivated inactive SQLite similarity clusters restored externally in CRDT"
            );
        }
        let ignored_signatures = load_ignored_signatures(library).await?;
        let mut matches = Vec::new();
        for &kind in config.media_kind_filter.kinds() {
            let (kind_matches, _) =
                update_pair_matches_for_kind(state, kind, &MihConfig::default())?;
            matches.extend(kind_matches);
        }
        let mut initial_clusters = build_clusters(&phase0_inputs, &matches);
        if !ignored_signatures.is_empty() {
            initial_clusters.retain(|c| !ignored_signatures.contains(&c.ignore_signature));
        }
        let stats = state.reconcile_clusters_with_ignores(
            &initial_clusters,
            config.media_kind_filter.kinds(),
            false,
            &ignored_signatures,
        )?;
        tracing::info!(?stats, "phase 0 clusters reconciled");
        if !config.dry_run {
            mark_drifted_active_clusters_dirty_with_alive_ids(
                library,
                state,
                config.media_kind_filter,
                &alive_crdt_ids,
                shutdown,
            )
            .await?;
            let flushed = flush_lane2_clusters(library, state, &mut pacer, shutdown).await?;
            report.phase0_clusters_flushed = flushed;
            report.lane2_clusters_flushed += flushed;
        }
    }

    if !config.dry_run {
        report.backfilled_cluster_nums =
            backfill_existing_cluster_nums(library, &mut pacer, shutdown).await?;
        if report.backfilled_cluster_nums > 0 {
            tracing::info!(
                backfilled_cluster_nums = report.backfilled_cluster_nums,
                "backfilled indexed trove:sim:cluster_num on existing CRDT similarity clusters"
            );
        }
        report.lane1_files_flushed += flush_lane1_files(
            library,
            state,
            config.media_kind_filter.single(),
            &mut pacer,
            shutdown,
        )
        .await?;
    }

    // === Phase 1: Parallel analysis + incremental MIH re-clustering & CRDT flush ===
    let now_ms = current_epoch_ms();
    let pending = state.list_pending_cas(config.media_kind_filter.single(), now_ms)?;
    if pending.is_empty() {
        tracing::info!("no unanalyzed CAS files remaining; running final cluster sync");
        if !*shutdown.borrow() {
            recluster_and_flush(
                library,
                state,
                config,
                &mut pacer,
                shutdown,
                &mut report,
                true,
            )
            .await?;
        }
        return Ok(report);
    }

    tracing::info!(
        pending_cas = pending.len(),
        workers = config.workers,
        cluster_every = config.cluster_every,
        "starting phase 1 parallel media analysis"
    );

    let queue = Arc::new(Mutex::new(VecDeque::from(pending)));
    let worker_count = config.workers.max(1);
    let (tx, mut rx) =
        mpsc::channel::<(PendingCas, Result<AnalyzedMedia, ExtractError>)>(worker_count * 2);

    let mut handles = Vec::with_capacity(worker_count);
    for worker_id in 0..worker_count {
        let queue = Arc::clone(&queue);
        let tx = tx.clone();
        let cas_root = config.cas_root.clone();
        let extract_cfg = config.extract.clone();
        let worker_shutdown = shutdown.clone();

        handles.push(tokio::spawn(async move {
            loop {
                if *worker_shutdown.borrow() {
                    break;
                }
                let next = {
                    let mut guard = queue.lock().await;
                    guard.pop_front()
                };
                let Some(item) = next else {
                    break;
                };
                let res = match validate_cas_object_path(&cas_root, &item.cas_hash) {
                    Ok(path) => {
                        let mut stop_work = worker_shutdown.clone();
                        tokio::select! {
                            biased;
                            _ = wait_for_shutdown(&mut stop_work) => break,
                            r = analyze_media(&path, item.media_kind, &extract_cfg) => r,
                        }
                    }
                    Err(SyncError::CasObjectMissing(p)) => Err(ExtractError::MissingFile(p)),
                    Err(err) => Err(ExtractError::ProbeFailed(err.to_string())),
                };
                tracing::debug!(
                    worker_id,
                    cas_hash = %item.cas_hash,
                    ok = res.is_ok(),
                    "analyzed CAS media"
                );
                let mut stop_send = worker_shutdown.clone();
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut stop_send) => break,
                    sent = tx.send((item, res)) => {
                        if sent.is_err() {
                            break;
                        }
                    }
                }
            }
        }));
    }
    drop(tx);

    let mut since_last_cluster = 0usize;
    let cluster_every = config.cluster_every.max(1);
    let mut loop_err: Option<SyncError> = None;

    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => {
                report.cancelled = true;
                break;
            }
            maybe_msg = rx.recv() => {
                let Some((item, result)) = maybe_msg else {
                    break;
                };
                match result {
                    Ok(analyzed) => {
                        if let Err(err) = state.record_cas_success(&item.cas_hash, &analyzed) {
                            loop_err = Some(err.into());
                            break;
                        }
                        report.analyzed_ok += 1;
                        since_last_cluster += 1;
                    }
                    Err(err) => {
                        let retryable = err.is_retryable();
                        tracing::warn!(
                            cas_hash = %item.cas_hash,
                            retryable,
                            error = %err,
                            "CAS media analysis failed; recording status"
                        );
                        if let Err(se) = state.record_cas_error(
                            &item.cas_hash,
                            item.media_kind,
                            &err.to_string(),
                            retryable,
                            current_epoch_ms(),
                        ) {
                            loop_err = Some(se.into());
                            break;
                        }
                        report.analyzed_errors += 1;
                    }
                }

                if since_last_cluster >= cluster_every {
                    since_last_cluster = 0;
                    match recluster_and_flush(
                        library,
                        state,
                        config,
                        &mut pacer,
                        shutdown,
                        &mut report,
                        false,
                    )
                    .await
                    {
                        Ok(()) => {}
                        Err(SyncError::Cancelled) => {
                            report.cancelled = true;
                            break;
                        }
                        Err(err) => {
                            loop_err = Some(err);
                            break;
                        }
                    }
                }
            }
        }
    }

    // Explicitly drop receiver BEFORE awaiting workers so no worker can block on `tx.send()`.
    drop(rx);
    for handle in handles {
        let _ = handle.await;
    }

    if let Some(err) = loop_err {
        return Err(err);
    }

    if !report.cancelled && !*shutdown.borrow() {
        let remaining_pending = state
            .list_pending_cas(config.media_kind_filter.single(), current_epoch_ms())?
            .len();
        let dissolve_unclaimed = remaining_pending == 0;
        recluster_and_flush(
            library,
            state,
            config,
            &mut pacer,
            shutdown,
            &mut report,
            dissolve_unclaimed,
        )
        .await?;
    }

    Ok(report)
}

async fn recluster_and_flush(
    library: &Library,
    state: &mut StateDb,
    config: &AnalyzerConfig,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
    report: &mut CycleReport,
    dissolve_unclaimed: bool,
) -> Result<(), SyncError> {
    let inputs = state.load_cluster_inputs(config.media_kind_filter.single())?;
    let ignored_signatures = load_ignored_signatures(library).await?;

    let mih_started = Instant::now();
    let mut pairs = Vec::new();
    let mut indexed_cas = 0usize;
    let mut queried_cas = 0usize;
    let mut pruned_cas = 0usize;
    let mut full_rebuild = false;
    for &kind in config.media_kind_filter.kinds() {
        let (kind_pairs, update_stats) =
            update_pair_matches_for_kind(state, kind, &MihConfig::default())?;
        indexed_cas += update_stats.indexed_cas;
        queried_cas += update_stats.queried_cas;
        pruned_cas += update_stats.pruned_cas;
        full_rebuild |= update_stats.full_rebuild;
        pairs.extend(kind_pairs);
    }

    let mut clusters = build_clusters(&inputs, &pairs);
    let mut ignored_filtered = 0usize;
    if !ignored_signatures.is_empty() {
        let before = clusters.len();
        clusters.retain(|c| !ignored_signatures.contains(&c.ignore_signature));
        ignored_filtered = before - clusters.len();
    }
    let stats = state.reconcile_clusters_with_ignores(
        &clusters,
        config.media_kind_filter.kinds(),
        dissolve_unclaimed,
        &ignored_signatures,
    )?;
    tracing::info!(
        indexed_cas,
        queried_cas,
        pruned_cas,
        full_rebuild,
        matched_pairs = pairs.len(),
        active_clusters = clusters.len(),
        ignored_filtered,
        mih_ms = mih_started.elapsed().as_millis() as u64,
        ?stats,
        "incremental MIH clustering complete"
    );

    if !config.dry_run {
        report.lane1_files_flushed += flush_lane1_files(
            library,
            state,
            config.media_kind_filter.single(),
            pacer,
            shutdown,
        )
        .await?;
        report.lane2_clusters_flushed +=
            flush_lane2_clusters(library, state, pacer, shutdown).await?;
    }
    Ok(())
}

/// Build the per-file `EditProperties` mutation setting all 13 `trove:media:*` properties.
pub fn build_lane1_file_mutation(file: &PendingLane1File) -> Result<ItemMutation, ConnectError> {
    let summary_val: Value = serde_json::from_str(&file.vpdq_summary_json)
        .map_err(|e| ConnectError::invalid_argument(format!("invalid vpdq_summary json: {e}")))?;
    let mut mutations = Vec::with_capacity(13);
    for (key, val) in [
        (PROP_MEDIA_ANALYZED_HASH, Value::from(file.cas_hash.clone())),
        (
            PROP_MEDIA_ANALYSIS_VERSION,
            Value::from(file.analysis_version),
        ),
        (PROP_MEDIA_FP_ALGO, Value::from(file.fp_algo.clone())),
        (PROP_MEDIA_FP_DIGEST, Value::from(file.fp_digest.clone())),
        (PROP_MEDIA_PDQ_HEX, Value::from(file.pdq_hex.clone())),
        (PROP_MEDIA_CLARITY_SCORE, Value::from(file.clarity_score)),
        (
            PROP_MEDIA_CLARITY_GRADE,
            Value::from(file.clarity_grade.clone()),
        ),
        (PROP_MEDIA_CLARITY_FLAGS, Value::from(file.clarity_flags)),
        (
            PROP_MEDIA_EFFECTIVE_RESOLUTION,
            Value::from(file.effective_resolution),
        ),
        (PROP_MEDIA_CODEC, Value::from(file.codec.clone())),
        (PROP_MEDIA_BITRATE_BPS, Value::from(file.bitrate_bps)),
        (PROP_MEDIA_FPS_MILLI, Value::from(file.fps_milli)),
    ] {
        mutations.push(ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: key.into(),
            value: ItemPropertyValue::Json(val),
        });
    }
    // Store `vpdq_summary` as a single atomic register so re-analysis creates zero CRDT list churn.
    mutations.push(ItemPropertyMutation::MapSet {
        path: Vec::new(),
        key: PROP_MEDIA_VPDQ_SUMMARY.into(),
        value: ItemPropertyValue::Atomic(summary_val),
    });

    Ok(ItemMutation::EditProperties {
        item: ItemRef::Id(file.file_item_id.clone()),
        mutations,
    })
}

/// Flush pending Lane 1 per-file `trove:media:*` updates in `ChangeSummaryBatchPacker` batches.
pub async fn flush_lane1_files(
    library: &Library,
    state: &mut StateDb,
    media_kind: Option<MediaKind>,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let pending = state.list_pending_lane1_files(media_kind)?;
    if pending.is_empty() {
        return Ok(0);
    }

    let limits = ChangeSummaryBudgetLimits::default();
    let mut packer: ChangeSummaryBatchPacker<(String, String, i64, String, i64)> =
        ChangeSummaryBatchPacker::new(limits)?;
    for file in pending {
        let mutation = build_lane1_file_mutation(&file)?;
        packer.push(
            (
                file.file_item_id,
                file.cas_hash,
                file.analysis_version,
                file.analysis_digest,
                file.sync_revision,
            ),
            vec![mutation],
        )?;
    }

    let batches = packer.finish();
    let mut flushed = 0usize;
    for batch in batches {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let mutations = batch.flattened_mutations();
        let revisions: Vec<(&str, i64)> = batch
            .units
            .iter()
            .map(|((file_id, _, _, _, rev), _)| (file_id.as_str(), *rev))
            .collect();
        let command_id =
            deterministic_command_id("trove:media-analysis:file-v1", &revisions, &mutations)?;
        let started = Instant::now();
        let result = library.apply(command_id, None, mutations).await?;
        let rtt = started.elapsed();
        if !result.receipt.applied || !result.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 1 Apply was not durably acknowledged",
            )));
        }
        let synced: Vec<(String, String, i64, String)> = batch
            .units
            .into_iter()
            .map(|((id, hash, ver, digest, _), _)| (id, hash, ver, digest))
            .collect();
        flushed += synced.len();
        state.mark_lane1_synced(&synced)?;
        pacer.pace_after_apply(rtt, shutdown).await?;
    }

    Ok(flushed)
}

/// Flush all dirty Lane 2 clusters (`trove:similarity_cluster` + `trove:similarity_member`)
/// in `ChangeSummaryBatchPacker`-bounded single-flight batches with revision-scoped command IDs.
pub async fn flush_lane2_clusters(
    library: &Library,
    state: &mut StateDb,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let mut dirty = state.list_dirty_clusters()?;
    if dirty.is_empty() {
        return Ok(0);
    }

    // Resolve any missing `crdt_item_id` via `trove:sim-cluster` ExternalId lookup first
    // and refuse to silently overwrite an unrelated existing CRDT cluster key.
    for cluster in &mut dirty {
        if cluster.crdt_item_id.is_none()
            && let Some(existing_id) = lookup_cluster_item_id(library, &cluster.cluster_key).await?
        {
            verify_compatible_crdt_cluster(library, &existing_id, cluster).await?;
            state.set_cluster_crdt_item_id(cluster.cluster_num, &existing_id)?;
            cluster.crdt_item_id = Some(existing_id);
        }
    }

    let mut flushed = 0usize;

    // 1. Partition dirty clusters into:
    //    (a) small brand-new active clusters (`<= 24` members),
    //    (b) other active clusters (existing updates & large creates — processed BEFORE
    //        dissolutions so visible savings bands appear immediately),
    //    (c) dissolved clusters (batch-packed in bounded waves so large cleanups emit
    //        ~50x fewer CRDT operations instead of one transaction per dissolved cluster).
    let mut small_new = Vec::new();
    let mut active_other = Vec::new();
    let mut dissolved = Vec::new();
    for cluster in dirty {
        if !cluster.active {
            dissolved.push(cluster);
        } else if cluster.crdt_item_id.is_none()
            && cluster.members.len() <= MAX_INLINE_CLUSTER_CREATE_MEMBERS
        {
            small_new.push(cluster);
        } else {
            active_other.push(cluster);
        }
    }

    if !small_new.is_empty() {
        let limits = ChangeSummaryBudgetLimits::default();
        let mut packer: ChangeSummaryBatchPacker<(i64, String, String, String, i64)> =
            ChangeSummaryBatchPacker::new(limits)?;
        for cluster in &small_new {
            let temp_id = format!("sim-cluster-{}", cluster.cluster_num);
            let mut muts = Vec::with_capacity(1 + cluster.members.len());
            muts.push(build_cluster_create_mutation(&temp_id, cluster)?);
            for (idx, m) in cluster.members.iter().enumerate() {
                muts.push(build_member_link_mutation(
                    format!("sim-edge-{}-{idx}", cluster.cluster_num),
                    ItemRef::Temp(temp_id.clone()),
                    cluster,
                    m,
                ));
            }
            packer.push(
                (
                    cluster.cluster_num,
                    cluster.cluster_key.clone(),
                    temp_id,
                    cluster.desired_digest.clone(),
                    cluster.sync_revision,
                ),
                muts,
            )?;
        }

        for batch in packer.finish() {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let mutations = batch.flattened_mutations();
            let revisions: Vec<(&str, i64)> = batch
                .units
                .iter()
                .map(|((_, key, _, _, rev), _)| (key.as_str(), *rev))
                .collect();
            let command_id = deterministic_command_id(
                "trove:media-analysis:cluster-v1",
                &revisions,
                &mutations,
            )?;
            let started = Instant::now();
            let result = library.apply(command_id, None, mutations).await?;
            let rtt = started.elapsed();
            if !result.receipt.applied || !result.receipt.durable {
                return Err(SyncError::Connect(ConnectError::internal(
                    "Lane 2 Create Apply was not durably acknowledged",
                )));
            }
            for ((cluster_num, _, temp_id, desired_digest, _), _) in batch.units {
                let item_id = result.created_items.get(&temp_id).map(String::as_str);
                state.mark_cluster_synced(cluster_num, item_id, Some(&desired_digest))?;
                flushed += 1;
            }
            pacer.pace_after_apply(rtt, shutdown).await?;
        }
    }

    // 2. Process updates to existing active clusters (batch-packing small alive updates)
    //    and large brand-new active clusters before dissolved cleanups.
    const ACTIVE_UPDATE_WAVE_SIZE: usize = 64;
    let total_active_other = active_other.len();
    let mut flushed_active_other = 0usize;
    for wave in active_other.chunks(ACTIVE_UPDATE_WAVE_SIZE) {
        let mut update_packer: ChangeSummaryBatchPacker<(i64, String, String, String, i64)> =
            ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
        for cluster in wave {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let Some(existing) = cluster.crdt_item_id.clone() else {
                let temp_id = format!("sim-cluster-{}", cluster.cluster_num);
                let create_muts = vec![build_cluster_create_mutation(&temp_id, cluster)?];
                let cmd_id = deterministic_command_id(
                    "trove:media-analysis:cluster-create-v1",
                    &[(cluster.cluster_key.as_str(), cluster.sync_revision)],
                    &create_muts,
                )?;
                let started = Instant::now();
                let res = library.apply(cmd_id, None, create_muts).await?;
                let rtt = started.elapsed();
                if !res.receipt.applied || !res.receipt.durable {
                    return Err(SyncError::Connect(ConnectError::internal(
                        "Lane 2 large cluster Create was not durably acknowledged",
                    )));
                }
                let created_id = res.created_items.get(&temp_id).cloned().ok_or_else(|| {
                    SyncError::Connect(ConnectError::internal(
                        "cluster Create receipt missing created_items entry",
                    ))
                })?;
                state.set_cluster_crdt_item_id(cluster.cluster_num, &created_id)?;
                pacer.pace_after_apply(rtt, shutdown).await?;

                let mut packer: ChangeSummaryBatchPacker<()> =
                    ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
                for (idx, m) in cluster.members.iter().enumerate() {
                    packer.push(
                        (),
                        vec![build_member_link_mutation(
                            format!("sim-edge-{}-{idx}", cluster.cluster_num),
                            ItemRef::Id(created_id.clone()),
                            cluster,
                            m,
                        )],
                    )?;
                }
                for (batch_idx, batch) in packer.finish().into_iter().enumerate() {
                    if *shutdown.borrow() {
                        return Err(SyncError::Cancelled);
                    }
                    let muts = batch.flattened_mutations();
                    let scope_key = format!("{}#b{batch_idx}", cluster.cluster_key);
                    let cmd = deterministic_command_id(
                        "trove:media-analysis:cluster-links-v1",
                        &[(scope_key.as_str(), cluster.sync_revision)],
                        &muts,
                    )?;
                    let started = Instant::now();
                    let res = library.apply(cmd, None, muts).await?;
                    let rtt = started.elapsed();
                    if !res.receipt.applied || !res.receipt.durable {
                        return Err(SyncError::Connect(ConnectError::internal(
                            "Lane 2 large cluster Link Apply failed",
                        )));
                    }
                    pacer.pace_after_apply(rtt, shutdown).await?;
                }
                state.mark_cluster_synced(
                    cluster.cluster_num,
                    Some(&created_id),
                    Some(&cluster.desired_digest),
                )?;
                flushed += 1;
                flushed_active_other += 1;
                continue;
            };

            let item = library.get(existing.clone()).await?;
            if !item.summary.alive {
                // Tombstoned clusters need Restore in a dedicated first batch before edits/links.
                reconcile_existing_cluster_in_crdt(library, &existing, cluster, pacer, shutdown)
                    .await?;
                state.mark_cluster_synced(
                    cluster.cluster_num,
                    Some(&existing),
                    Some(&cluster.desired_digest),
                )?;
                flushed += 1;
                flushed_active_other += 1;
                continue;
            }
            let existing_edges = list_cluster_member_edges(library, &existing).await?;
            let units =
                compute_existing_cluster_diff(&existing, &item.properties, existing_edges, cluster)?;
            if units.is_empty() {
                state.mark_cluster_synced(
                    cluster.cluster_num,
                    Some(&existing),
                    Some(&cluster.desired_digest),
                )?;
                flushed += 1;
                flushed_active_other += 1;
                continue;
            }
            let flat_muts: Vec<ItemMutation> = units.into_iter().flatten().collect();
            if flat_muts.len() > MAX_INLINE_CLUSTER_CREATE_MEMBERS {
                reconcile_existing_cluster_in_crdt(library, &existing, cluster, pacer, shutdown)
                    .await?;
                state.mark_cluster_synced(
                    cluster.cluster_num,
                    Some(&existing),
                    Some(&cluster.desired_digest),
                )?;
                flushed += 1;
                flushed_active_other += 1;
                continue;
            }
            update_packer.push(
                (
                    cluster.cluster_num,
                    cluster.cluster_key.clone(),
                    existing,
                    cluster.desired_digest.clone(),
                    cluster.sync_revision,
                ),
                flat_muts,
            )?;
        }

        for batch in update_packer.finish() {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let mutations = batch.flattened_mutations();
            let revisions: Vec<(&str, i64)> = batch
                .units
                .iter()
                .map(|((_, key, _, _, rev), _)| (key.as_str(), *rev))
                .collect();
            let command_id = deterministic_command_id(
                "trove:media-analysis:cluster-update-batch-v1",
                &revisions,
                &mutations,
            )?;
            let started = Instant::now();
            let res = library.apply(command_id, None, mutations).await?;
            let rtt = started.elapsed();
            if !res.receipt.applied || !res.receipt.durable {
                return Err(SyncError::Connect(ConnectError::internal(
                    "Lane 2 batched cluster update Apply failed",
                )));
            }
            for ((cluster_num, _, existing_id, desired_digest, _), _) in batch.units {
                state.mark_cluster_synced(
                    cluster_num,
                    Some(&existing_id),
                    Some(&desired_digest),
                )?;
                flushed += 1;
                flushed_active_other += 1;
            }
            pacer.pace_after_apply(rtt, shutdown).await?;
        }
        if total_active_other >= ACTIVE_UPDATE_WAVE_SIZE {
            tracing::info!(
                target: "trove_media_analysis::sync",
                flushed_active_other,
                total_active_other,
                "flushed active similarity cluster update wave"
            );
        }
    }

    // 3. Process dissolved clusters in bounded batch-packed waves.
    const DISSOLVE_WAVE_SIZE: usize = 128;
    let total_dissolved = dissolved.len();
    let mut flushed_dissolved = 0usize;
    for wave in dissolved.chunks(DISSOLVE_WAVE_SIZE) {
        let mut delete_packer: ChangeSummaryBatchPacker<(i64, String, i64)> =
            ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
        for cluster in wave {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let Some(ref item_id) = cluster.crdt_item_id else {
                state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                flushed += 1;
                flushed_dissolved += 1;
                continue;
            };
            let item = match library.get(item_id.clone()).await {
                Ok(item) => item,
                Err(err) if err.code == connectrpc::ErrorCode::NotFound => {
                    state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                    flushed += 1;
                    flushed_dissolved += 1;
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            let existing_edges = match list_cluster_member_edges(library, item_id).await {
                Ok(e) => e,
                Err(err) if err.code == connectrpc::ErrorCode::NotFound => {
                    state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                    flushed += 1;
                    flushed_dissolved += 1;
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            if !item.summary.alive && existing_edges.is_empty() {
                state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                flushed += 1;
                flushed_dissolved += 1;
                continue;
            }
            if existing_edges.len() > MAX_INLINE_CLUSTER_CREATE_MEMBERS {
                delete_cluster_in_crdt(
                    library,
                    item_id,
                    &cluster.cluster_key,
                    cluster.sync_revision,
                    pacer,
                    shutdown,
                )
                .await?;
                state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                flushed += 1;
                flushed_dissolved += 1;
                continue;
            }
            let mut muts = Vec::with_capacity(existing_edges.len() + 1);
            for edge in existing_edges {
                muts.push(ItemMutation::Unlink { edge_id: edge.id });
            }
            if item.summary.alive {
                muts.push(ItemMutation::Delete {
                    item: ItemRef::Id(item_id.clone()),
                });
            }
            delete_packer.push(
                (
                    cluster.cluster_num,
                    cluster.cluster_key.clone(),
                    cluster.sync_revision,
                ),
                muts,
            )?;
        }

        for batch in delete_packer.finish() {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let mutations = batch.flattened_mutations();
            let revisions: Vec<(&str, i64)> = batch
                .units
                .iter()
                .map(|((_, key, rev), _)| (key.as_str(), *rev))
                .collect();
            let command_id = deterministic_command_id(
                "trove:media-analysis:cluster-delete-batch-v1",
                &revisions,
                &mutations,
            )?;
            let started = Instant::now();
            let res = library.apply(command_id, None, mutations).await?;
            let rtt = started.elapsed();
            if !res.receipt.applied || !res.receipt.durable {
                return Err(SyncError::Connect(ConnectError::internal(
                    "Lane 2 batched cluster delete Apply failed",
                )));
            }
            for ((cluster_num, _, _), _) in batch.units {
                state.mark_cluster_synced(cluster_num, None, None)?;
                flushed += 1;
                flushed_dissolved += 1;
            }
            pacer.pace_after_apply(rtt, shutdown).await?;
        }
        if total_dissolved >= DISSOLVE_WAVE_SIZE {
            tracing::info!(
                target: "trove_media_analysis::sync",
                flushed_dissolved,
                total_dissolved,
                "flushed dissolved similarity cluster wave"
            );
        }
    }

    Ok(flushed)
}

/// Refuse to adopt an existing CRDT cluster under `cluster_key` if it clearly belongs
/// to an unrelated cluster (different tier/media_kind or disjoint non-empty member set).
async fn verify_compatible_crdt_cluster(
    library: &Library,
    existing_item_id: &str,
    cluster: &StoredCluster,
) -> Result<(), SyncError> {
    if !cluster.active {
        return Ok(());
    }
    let item = library.get(existing_item_id.into()).await?;
    let existing_tier = item.properties.get(PROP_SIM_TIER).and_then(Value::as_str);
    let existing_kind = item
        .properties
        .get(PROP_SIM_MEDIA_KIND)
        .and_then(Value::as_str);
    if existing_tier != Some(cluster.tier.as_str())
        || existing_kind != Some(cluster.media_kind.as_str())
    {
        return Err(SyncError::ClusterKeyCollision {
            cluster_key: cluster.cluster_key.clone(),
            existing_item_id: existing_item_id.to_owned(),
        });
    }
    let existing_edges = list_cluster_member_edges(library, existing_item_id).await?;
    if !existing_edges.is_empty() {
        let desired_ids: BTreeSet<&str> = cluster
            .members
            .iter()
            .map(|m| m.file_item_id.as_str())
            .collect();
        let shares_member = existing_edges
            .iter()
            .any(|e| desired_ids.contains(e.child.as_str()));
        if !shares_member {
            return Err(SyncError::ClusterKeyCollision {
                cluster_key: cluster.cluster_key.clone(),
                existing_item_id: existing_item_id.to_owned(),
            });
        }
    }
    Ok(())
}

async fn lookup_cluster_item_id(
    library: &Library,
    cluster_key: &str,
) -> Result<Option<String>, ConnectError> {
    let ext = ExternalId {
        namespace: SIMILARITY_CLUSTER_EXT_NS.into(),
        value: cluster_key.into(),
    };
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![CATALOG_TYPE.into(), SIMILARITY_CLUSTER_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![EXTERNAL_ID_PROPERTY.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(ext.key()?),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await?;
    Ok(page
        .entries
        .into_iter()
        .find(|e| e.item.alive)
        .map(|e| e.item.id))
}

async fn list_cluster_member_edges(
    library: &Library,
    cluster_item_id: &str,
) -> Result<Vec<ItemEdge>, ConnectError> {
    let mut edges = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster_item_id.into(),
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;
        for entry in page.entries {
            if let Some(edge) = entry.edge
                && edge.alive
                && edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str)
                    == Some(SIMILARITY_SOURCE)
            {
                edges.push(edge);
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(edges)
}

async fn list_alive_crdt_cluster_ids(
    library: &Library,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<HashSet<String>, SyncError> {
    let mut alive_crdt_ids: HashSet<String> = HashSet::new();
    let mut after = String::new();
    loop {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;

        for entry in &page.entries {
            if entry.item.alive {
                alive_crdt_ids.insert(entry.item.id.clone());
            }
        }

        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(alive_crdt_ids)
}

/// Compare active clean (`dirty = 0`) SQLite clusters in `media_kind_filter` against
/// live CRDT `trove:similarity_cluster` items and mark any externally tombstoned or
/// drifted clusters dirty in SQLite so Lane 2 restores and reconciles them.
pub async fn mark_drifted_active_clusters_dirty(
    library: &Library,
    state: &mut StateDb,
    media_kind_filter: MediaKindFilter,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let alive_crdt_ids = list_alive_crdt_cluster_ids(library, shutdown).await?;
    mark_drifted_active_clusters_dirty_with_alive_ids(
        library,
        state,
        media_kind_filter,
        &alive_crdt_ids,
        shutdown,
    )
    .await
}

async fn mark_drifted_active_clusters_dirty_with_alive_ids(
    library: &Library,
    state: &mut StateDb,
    media_kind_filter: MediaKindFilter,
    alive_crdt_ids: &HashSet<String>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let active_clean: Vec<StoredCluster> = state
        .list_active_clusters()?
        .into_iter()
        .filter(|c| !c.dirty && media_kind_filter.matches(c.media_kind))
        .collect();
    if active_clean.is_empty() {
        return Ok(0);
    }

    let mut drifted_cluster_nums = Vec::new();
    for cluster in &active_clean {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let Some(ref crdt_id) = cluster.crdt_item_id else {
            drifted_cluster_nums.push(cluster.cluster_num);
            continue;
        };
        if !alive_crdt_ids.contains(crdt_id)
            || crdt_cluster_has_drifted(library, crdt_id, cluster).await?
        {
            drifted_cluster_nums.push(cluster.cluster_num);
        }
    }

    if drifted_cluster_nums.is_empty() {
        return Ok(0);
    }
    let marked = state.mark_clusters_dirty(&drifted_cluster_nums)?;
    tracing::info!(
        marked_dirty = marked,
        checked_clusters = active_clean.len(),
        "detected CRDT drift on active similarity clusters; queued for Lane 2 reconciliation"
    );
    Ok(marked)
}

async fn crdt_cluster_has_drifted(
    library: &Library,
    crdt_id: &str,
    cluster: &StoredCluster,
) -> Result<bool, SyncError> {
    let item = match library.get(crdt_id.into()).await {
        Ok(item) => item,
        Err(err) if err.code == connectrpc::ErrorCode::NotFound => return Ok(true),
        Err(err) => return Err(err.into()),
    };
    if !item.summary.alive {
        return Ok(true);
    }

    // Check key cluster properties (leaving legacy `cluster_num` / `cluster_key` repair
    // to `backfill_existing_cluster_nums` when the cluster is alive and otherwise intact).
    let expected_reclaimable = cluster.reclaimable_bytes.min(i64::MAX as u64) as i64;
    let props_match = item.properties.get(PROP_SIM_TIER).and_then(Value::as_str)
        == Some(cluster.tier.as_str())
        && item
            .properties
            .get(PROP_SIM_MEDIA_KIND)
            .and_then(Value::as_str)
            == Some(cluster.media_kind.as_str())
        && item
            .properties
            .get(PROP_SIM_MEMBER_COUNT)
            .and_then(Value::as_i64)
            == Some(cluster.members.len() as i64)
        && item
            .properties
            .get(PROP_SIM_RECLAIMABLE_BYTES)
            .and_then(Value::as_i64)
            == Some(expected_reclaimable)
        && item
            .properties
            .get(PROP_SIM_SAVINGS_BAND)
            .and_then(Value::as_str)
            == Some(cluster.savings_band.as_str())
        && item
            .properties
            .get(PROP_SIM_ALGO_VERSION)
            .and_then(Value::as_i64)
            == Some(ALGO_VERSION);
    if !props_match {
        return Ok(true);
    }

    let existing_edges = list_cluster_member_edges(library, crdt_id).await?;
    if existing_edges.len() != cluster.members.len() {
        return Ok(true);
    }
    let mut edge_by_child: HashMap<&str, &ItemEdge> = HashMap::with_capacity(existing_edges.len());
    for edge in &existing_edges {
        if edge_by_child.insert(edge.child.as_str(), edge).is_some() {
            return Ok(true);
        }
    }
    for member in &cluster.members {
        let Some(&edge) = edge_by_child.get(member.file_item_id.as_str()) else {
            return Ok(true);
        };
        let desired_edge_props = build_member_edge_properties(cluster, member);
        for (k, v) in &desired_edge_props {
            if edge.properties.get(k) != Some(v) {
                return Ok(true);
            }
        }
        for opt_key in [PROP_SIM_OVERLAP_MS, PROP_SIM_MATCH_NOTE] {
            if !desired_edge_props.contains_key(opt_key) && edge.properties.contains_key(opt_key) {
                return Ok(true);
            }
        }
    }

    Ok(false)
}

fn compute_existing_cluster_diff(
    cluster_item_id: &str,
    existing_props: &ItemProperties,
    existing_edges: Vec<ItemEdge>,
    cluster: &StoredCluster,
) -> Result<Vec<Vec<ItemMutation>>, SyncError> {
    let mut units: Vec<Vec<ItemMutation>> = Vec::new();

    let desired_props = build_cluster_properties(cluster)?;
    let mut cluster_prop_muts = Vec::new();
    for (k, v) in desired_props {
        if existing_props.get(&k) != Some(&v) {
            cluster_prop_muts.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: k,
                value: ItemPropertyValue::Json(v),
            });
        }
    }
    if !cluster_prop_muts.is_empty() {
        units.push(vec![ItemMutation::EditProperties {
            item: ItemRef::Id(cluster_item_id.into()),
            mutations: cluster_prop_muts,
        }]);
    }

    let desired_by_file: BTreeMap<&str, &StoredClusterMember> = cluster
        .members
        .iter()
        .map(|m| (m.file_item_id.as_str(), m))
        .collect();
    let mut matched_existing: BTreeMap<String, ItemEdge> = BTreeMap::new();

    for edge in existing_edges {
        if desired_by_file.contains_key(edge.child.as_str())
            && !matched_existing.contains_key(&edge.child)
        {
            matched_existing.insert(edge.child.clone(), edge);
        } else {
            units.push(vec![ItemMutation::Unlink { edge_id: edge.id }]);
        }
    }

    for (idx, member) in cluster.members.iter().enumerate() {
        if let Some(edge) = matched_existing.get(&member.file_item_id) {
            let desired_edge_props = build_member_edge_properties(cluster, member);
            let mut edge_muts = Vec::new();
            for (k, v) in &desired_edge_props {
                if edge.properties.get(k) != Some(v) {
                    edge_muts.push(ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: k.clone(),
                        value: ItemPropertyValue::Json(v.clone()),
                    });
                }
            }
            for opt_key in [PROP_SIM_OVERLAP_MS, PROP_SIM_MATCH_NOTE] {
                if !desired_edge_props.contains_key(opt_key)
                    && edge.properties.contains_key(opt_key)
                {
                    edge_muts.push(ItemPropertyMutation::MapDelete {
                        path: Vec::new(),
                        key: opt_key.into(),
                    });
                }
            }
            if !edge_muts.is_empty() {
                units.push(vec![ItemMutation::EditEdgeProperties {
                    edge_id: edge.id.clone(),
                    mutations: edge_muts,
                }]);
            }
        } else {
            units.push(vec![build_member_link_mutation(
                format!("sim-edge-{}-{idx}", cluster.cluster_num),
                ItemRef::Id(cluster_item_id.into()),
                cluster,
                member,
            )]);
        }
    }

    Ok(units)
}

async fn reconcile_existing_cluster_in_crdt(
    library: &Library,
    cluster_item_id: &str,
    cluster: &StoredCluster,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), SyncError> {
    let item = library.get(cluster_item_id.into()).await?;

    // If the CRDT cluster item was externally tombstoned (e.g. Canonicalize -> Undo),
    // restore it FIRST before inspecting live member edges and applying updates so
    // `EditProperties`/`Link` never write to a tombstoned item and live edges are
    // accurately enumerated without creating duplicates.
    if !item.summary.alive {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let restore_muts = vec![ItemMutation::Restore {
            item: ItemRef::Id(cluster_item_id.into()),
        }];
        let cmd = deterministic_command_id(
            "trove:media-analysis:cluster-restore-v1",
            &[(cluster.cluster_key.as_str(), cluster.sync_revision)],
            &restore_muts,
        )?;
        let started = Instant::now();
        let res = library.apply(cmd, None, restore_muts).await?;
        let rtt = started.elapsed();
        if !res.receipt.applied || !res.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 cluster restore Apply failed",
            )));
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
    }

    let existing_edges = list_cluster_member_edges(library, cluster_item_id).await?;
    let units = compute_existing_cluster_diff(
        cluster_item_id,
        &item.properties,
        existing_edges,
        cluster,
    )?;

    if units.is_empty() {
        return Ok(());
    }

    let mut packer: ChangeSummaryBatchPacker<()> =
        ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
    for muts in units {
        packer.push((), muts)?;
    }

    for (batch_idx, batch) in packer.finish().into_iter().enumerate() {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let muts = batch.flattened_mutations();
        let scope_key = format!("{}#u{batch_idx}", cluster.cluster_key);
        let cmd = deterministic_command_id(
            "trove:media-analysis:cluster-update-v1",
            &[(scope_key.as_str(), cluster.sync_revision)],
            &muts,
        )?;
        let started = Instant::now();
        let res = library.apply(cmd, None, muts).await?;
        let rtt = started.elapsed();
        if !res.receipt.applied || !res.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 cluster update Apply failed",
            )));
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
    }
    Ok(())
}

async fn delete_cluster_in_crdt(
    library: &Library,
    cluster_item_id: &str,
    cluster_key: &str,
    sync_revision: i64,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), SyncError> {
    let item = match library.get(cluster_item_id.into()).await {
        Ok(item) => item,
        Err(err) if err.code == connectrpc::ErrorCode::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    let existing_edges = match list_cluster_member_edges(library, cluster_item_id).await {
        Ok(e) => e,
        Err(err) if err.code == connectrpc::ErrorCode::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    if !item.summary.alive && existing_edges.is_empty() {
        return Ok(());
    }

    let mut packer: ChangeSummaryBatchPacker<()> =
        ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
    for edge in existing_edges {
        packer.push((), vec![ItemMutation::Unlink { edge_id: edge.id }])?;
    }
    if item.summary.alive {
        packer.push(
            (),
            vec![ItemMutation::Delete {
                item: ItemRef::Id(cluster_item_id.into()),
            }],
        )?;
    }

    for (batch_idx, batch) in packer.finish().into_iter().enumerate() {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let muts = batch.flattened_mutations();
        let scope_key = format!("{cluster_key}#d{batch_idx}");
        let cmd = deterministic_command_id(
            "trove:media-analysis:cluster-delete-v1",
            &[(scope_key.as_str(), sync_revision)],
            &muts,
        )?;
        let started = Instant::now();
        let res = library.apply(cmd, None, muts).await?;
        let rtt = started.elapsed();
        if !res.receipt.applied || !res.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 cluster delete Apply failed",
            )));
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
    }
    Ok(())
}

/// Scan all live `trove:similarity_cluster` items in CRDT and idempotently backfill or
/// repair `trove:sim:cluster_num` (and keep `trove:sim:cluster_key` in lockstep) inside
/// `ChangeSummaryBatchPacker`-bounded single-flight batches.
pub async fn backfill_existing_cluster_nums(
    library: &Library,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let mut to_update: Vec<(String, i64, String, bool, String)> = Vec::new();
    let mut after = String::new();
    let paths = vec![
        vec![PROP_SIM_CLUSTER_KEY.to_owned()],
        vec![PROP_SIM_CLUSTER_NUM.to_owned()],
    ];

    loop {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let page = library
            .query_page(ItemQueryPageRequest {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                limit: 128,
                paths: paths.clone(),
            })
            .await?;

        let page_ver = format!("{}@{}", page.version.epoch, page.version.change_head);
        for (entry, prop_entry) in page.page.entries.iter().zip(&page.properties) {
            if !entry.item.alive {
                continue;
            }
            let mut prop_key: Option<&str> = None;
            let mut prop_num: Option<i64> = None;
            let mut prop_num_present = false;
            for rv in &prop_entry.values {
                if rv.path.len() == 1 {
                    if rv.path[0] == PROP_SIM_CLUSTER_KEY {
                        prop_key = rv.value.as_ref().and_then(Value::as_str);
                    } else if rv.path[0] == PROP_SIM_CLUSTER_NUM {
                        prop_num_present = rv.value.is_some();
                        prop_num = rv.value.as_ref().and_then(Value::as_i64);
                    }
                }
            }

            let Some(cluster_num) = prop_key
                .and_then(parse_cluster_num)
                .or_else(|| parse_cluster_num(&entry.item.title))
            else {
                continue;
            };
            let canonical_key = format_cluster_key(cluster_num);
            let needs_num = prop_num != Some(cluster_num);
            let needs_key = prop_key != Some(canonical_key.as_str());
            if !needs_num && !needs_key {
                continue;
            }

            let observed_key = prop_key.unwrap_or("missing");
            let observed_num = if let Some(n) = prop_num {
                n.to_string()
            } else if prop_num_present {
                "invalid".to_owned()
            } else {
                "missing".to_owned()
            };
            let observed_tag = format!("{page_ver}:{observed_key}:{observed_num}");
            to_update.push((
                entry.item.id.clone(),
                cluster_num,
                canonical_key,
                needs_key,
                observed_tag,
            ));
        }

        if !page.page.has_more || page.page.through.is_empty() {
            break;
        }
        after = page.page.through;
    }

    if to_update.is_empty() {
        return Ok(0);
    }

    let mut packer: ChangeSummaryBatchPacker<(String, i64)> =
        ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default())?;
    for (item_id, cluster_num, canonical_key, needs_key, observed_tag) in to_update {
        let mut prop_muts = Vec::with_capacity(if needs_key { 2 } else { 1 });
        if needs_key {
            prop_muts.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: PROP_SIM_CLUSTER_KEY.into(),
                value: ItemPropertyValue::Json(Value::from(canonical_key)),
            });
        }
        prop_muts.push(ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: PROP_SIM_CLUSTER_NUM.into(),
            value: ItemPropertyValue::Json(Value::from(cluster_num)),
        });
        let scope_key = format!("{item_id}:{observed_tag}");
        packer.push(
            (scope_key, cluster_num),
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(item_id),
                mutations: prop_muts,
            }],
        )?;
    }

    let mut backfilled = 0usize;
    for batch in packer.finish() {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let mutations = batch.flattened_mutations();
        let revisions: Vec<(&str, i64)> = batch
            .units
            .iter()
            .map(|((scope_key, num), _)| (scope_key.as_str(), *num))
            .collect();
        let command_id = deterministic_command_id(
            "trove:media-analysis:cluster-num-v1",
            &revisions,
            &mutations,
        )?;
        let started = Instant::now();
        let result = library.apply(command_id, None, mutations).await?;
        let rtt = started.elapsed();
        if !result.receipt.applied || !result.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "cluster_num backfill Apply was not durably acknowledged",
            )));
        }
        backfilled += batch.units.len();
        pacer.pace_after_apply(rtt, shutdown).await?;
    }

    Ok(backfilled)
}

fn build_cluster_properties(cluster: &StoredCluster) -> Result<ItemProperties, ConnectError> {
    let ext = ExternalId {
        namespace: SIMILARITY_CLUSTER_EXT_NS.into(),
        value: cluster.cluster_key.clone(),
    };
    let mut props = ItemProperties::new();
    props.insert(EXTERNAL_ID_PROPERTY.into(), ext.key()?.into());
    props.insert(PROP_SIM_TIER.into(), cluster.tier.as_str().into());
    props.insert(
        PROP_SIM_MEDIA_KIND.into(),
        cluster.media_kind.as_str().into(),
    );
    props.insert(
        PROP_SIM_CLUSTER_KEY.into(),
        cluster.cluster_key.clone().into(),
    );
    props.insert(PROP_SIM_CLUSTER_NUM.into(), cluster.cluster_num.into());
    props.insert(
        PROP_SIM_MEMBER_COUNT.into(),
        (cluster.members.len() as i64).into(),
    );
    props.insert(
        PROP_SIM_RECLAIMABLE_BYTES.into(),
        (cluster.reclaimable_bytes.min(i64::MAX as u64) as i64).into(),
    );
    props.insert(
        PROP_SIM_SAVINGS_BAND.into(),
        cluster.savings_band.clone().into(),
    );
    props.insert(PROP_SIM_ALGO_VERSION.into(), ALGO_VERSION.into());
    Ok(props)
}

fn build_cluster_create_mutation(
    temp_id: &str,
    cluster: &StoredCluster,
) -> Result<ItemMutation, ConnectError> {
    Ok(ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::Metadata,
        types: similarity_cluster_types(),
        title: cluster.cluster_key.clone(),
        properties: build_cluster_properties(cluster)?,
        file: None,
    })
}

fn build_member_edge_properties(
    cluster: &StoredCluster,
    member: &StoredClusterMember,
) -> ItemProperties {
    let mut props = ItemProperties::new();
    props.insert(SOURCE_PROPERTY.into(), SIMILARITY_SOURCE.into());
    props.insert(CONFIRMED_PROPERTY.into(), false.into());
    props.insert(
        PROP_SIM_CLUSTER_KEY.into(),
        cluster.cluster_key.clone().into(),
    );
    props.insert(PROP_SIM_RANK.into(), member.rank.into());
    props.insert(PROP_SIM_SORT_ORDINAL.into(), member.sort_ordinal.into());
    props.insert(PROP_SIM_CLARITY_SCORE.into(), member.clarity_score.into());
    props.insert(
        PROP_SIM_CLARITY_GRADE.into(),
        member.clarity_grade.clone().into(),
    );
    props.insert(
        PROP_SIM_EFFECTIVE_RESOLUTION.into(),
        member.effective_resolution.into(),
    );
    props.insert(PROP_SIM_SIMILARITY_BPS.into(), member.similarity_bps.into());
    props.insert(
        PROP_SIM_MEDIA_KIND.into(),
        cluster.media_kind.as_str().into(),
    );
    if let Some(ov) = member.overlap_ms {
        props.insert(PROP_SIM_OVERLAP_MS.into(), ov.into());
    }
    if let Some(ref note) = member.match_note {
        props.insert(PROP_SIM_MATCH_NOTE.into(), note.clone().into());
    }
    props
}

fn build_member_link_mutation(
    temp_id: String,
    parent: ItemRef,
    cluster: &StoredCluster,
    member: &StoredClusterMember,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id,
        parent,
        child: ItemRef::Id(member.file_item_id.clone()),
        relation: SIMILARITY_MEMBER_RELATION.into(),
        types: Vec::new(),
        name: String::new(),
        properties: build_member_edge_properties(cluster, member),
        order: ItemOrderTarget::End,
    }
}

/// Deterministic reconciliation-scoped BLAKE3 `command_id` derived from
/// `(prefix, (scope_key, sync_revision)..., canonical JSON mutations)`.
///
/// Retrying an identical in-flight batch at the same `sync_revision` yields the
/// exact same `command_id` (Weft idempotent replay), while any state oscillation
/// (`A -> B -> A -> B`) increments `sync_revision` and never collides with a prior receipt.
pub fn deterministic_command_id(
    prefix: &str,
    revisions: &[(&str, i64)],
    mutations: &[ItemMutation],
) -> Result<String, ConnectError> {
    let encoded = serde_json::to_vec(mutations)
        .map_err(|e| ConnectError::invalid_argument(format!("failed to serialize batch: {e}")))?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(prefix.as_bytes());
    hasher.update(b"\0");
    for &(scope, rev) in revisions {
        hasher.update(scope.as_bytes());
        hasher.update(b":");
        hasher.update(&rev.to_le_bytes());
        hasher.update(b";");
    }
    hasher.update(b"\0");
    hasher.update(&encoded);
    let hash = hasher.finalize().to_hex();
    Ok(format!("{prefix}:{hash}"))
}
