//! Weft CRDT discovery, CRDT cluster hydration on fresh SQLite, Phase 0 reconciliation,
//! Phase 1 parallel analysis + incremental MIH re-clustering, CRDT ignore-marker
//! filtering, and `ChangeSummaryBatchPacker`-bounded Lane 1 & Lane 2 single-flight paced sync.

use crate::{
    cluster::build_clusters,
    contract::{
        ALGO_VERSION, MediaKind, SIMILARITY_SOURCE, SimilarityTier, clarity_grade,
        format_cluster_key, is_empty_media_file, similarity_cluster_types, sort_ordinal,
    },
    extract::{AnalyzedMedia, ExtractConfig, ExtractError, analyze_media},
    index::{IndexedMedia, MihConfig, MihIndex, PairMatch},
    state::{
        DiscoveredFile, DiscoveryWatermark, HydratedCrdtCluster, PendingCas, PendingLane1File,
        SchemaVerifiedMarker, StateDb, StateError, StoredCluster, StoredClusterMember,
        current_epoch_ms,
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
    ItemChangeSummary, ItemContentKind, ItemEdge, ItemEdgePredicate, ItemFilter, ItemMutation,
    ItemOrderTarget, ItemPredicate, ItemProperties, ItemPropertyFilter, ItemPropertyOperator,
    ItemQuery, ItemQueryPageRequest, ItemQueryScope, ItemReadVersion, ItemRef,
    ItemRelationDirection, ItemScalar, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, CONFIRMED_PROPERTY,
        ChangeSummaryBatchPacker, ChangeSummaryBudget, ChangeSummaryBudgetLimits,
        EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE, SOURCE_PROPERTY,
        facts::MEDIA_KIND,
        schema::{
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS, MEDIA_CLARITY_FLAGS,
            MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION,
            MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI, MEDIA_PDQ_HEX, MEDIA_VPDQ_SUMMARY,
            SIM_ALGO_VERSION, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION, SIM_IGNORE_SIGNATURE, SIM_MATCH_NOTE,
            SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_BAND, SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER,
            SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_TYPE,
            SIMILARITY_MEMBER_RELATION, ensure_similarity_schema,
        },
    },
};
use weft_core::{
    ConnectError,
    items::{ItemPropertyMutation, ItemPropertyValue, MAX_ITEM_MUTATIONS, MAX_ITEM_PAGE},
};

const ADAPTIVE_RTT_THRESHOLD_MS: u64 = 500;
const ADAPTIVE_MAX_BACKOFF_MS: u64 = 10_000;
const RPC_RETRY_MAX_RETRIES: usize = 8;
const RPC_RETRY_INITIAL_BACKOFF_MS: u64 = 50;
const RPC_RETRY_MAX_BACKOFF_MS: u64 = 2_000;
const MAX_SUMMARY_PAGES: usize = 64;
const MAX_SUMMARY_STALE_RETRIES: usize = 2;
const MAX_ARTIFACT_PROBES: usize = 64;
const MAX_ARTIFACT_CHILD_PAGES: usize = 16;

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
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Video => "video",
            Self::Image => "image",
            Self::All => "all",
        }
    }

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

/// Discovery execution mode selected for one analyzer cycle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DiscoveryMode {
    #[default]
    Full,
    Incremental,
    Idle,
}

impl DiscoveryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Incremental => "incremental",
            Self::Idle => "idle",
        }
    }
}

/// Metrics returned by one completed pass (`run_analysis_cycle`).
#[derive(Clone, Copy, Debug, Default)]
pub struct CycleReport {
    pub discovery_mode: DiscoveryMode,
    pub summary_pages: usize,
    pub candidate_files: usize,
    pub files_changed: usize,
    pub discovered_files: usize,
    pub hydrated_clusters: usize,
    pub phase0_clusters_flushed: usize,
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

/// Resolves only when the shutdown flag becomes `true` (never solely because a
/// caller dropped a `false` watch sender before invoking a non-blocking RPC).
async fn wait_for_shutdown_true(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Return whether `err` represents a transient NAS rolling-cutover RPC error
/// (`Unavailable`, `Aborted`, or fenced/demoting host `FailedPrecondition`).
///
/// Permanent domain or schema `FailedPrecondition` errors (such as incompatible
/// similarity schema declarations or duplicate cluster keys) return `false`.
pub fn is_transient_cutover_error(err: &ConnectError) -> bool {
    match err.code {
        connectrpc::ErrorCode::Unavailable | connectrpc::ErrorCode::Aborted => true,
        connectrpc::ErrorCode::FailedPrecondition => is_fenced_host_precondition(err),
        _ => false,
    }
}

fn is_fenced_host_precondition(err: &ConnectError) -> bool {
    let msg = err
        .message
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    msg.contains("fenced")
        || msg.contains("writer epoch")
        || msg.contains("standby")
        || msg.contains("draining")
        || msg.contains("demoting")
        || msg.contains("read-only")
        || msg.contains("readonly")
        || msg.contains("owner closed")
        || msg.contains("owner is closed")
}

/// Transient transport/fencing errors safe to retry with the same Lane 1
/// `expected_version`. `Aborted` (`StaleVersion`) is handled by replanning the
/// remaining Lane 1 chunk against a fresh catalog snapshot instead.
fn is_transient_lane1_apply_error(err: &ConnectError) -> bool {
    match err.code {
        connectrpc::ErrorCode::Unavailable => true,
        connectrpc::ErrorCode::FailedPrecondition => is_fenced_host_precondition(err),
        _ => false,
    }
}

fn retry_delay_ms(attempt: usize) -> u64 {
    let shift = attempt.min(10) as u32;
    RPC_RETRY_INITIAL_BACKOFF_MS
        .saturating_mul(1u64 << shift)
        .min(RPC_RETRY_MAX_BACKOFF_MS)
}

async fn sleep_cancellable(
    delay: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), SyncError> {
    if *shutdown.borrow() {
        return Err(SyncError::Cancelled);
    }
    if delay.is_zero() {
        return Ok(());
    }
    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => Err(SyncError::Cancelled),
        _ = tokio::time::sleep(delay) => Ok(()),
    }
}

async fn retry_rpc_with_policy<T, F, Fut, P>(
    op_name: &'static str,
    shutdown: &mut watch::Receiver<bool>,
    mut should_retry: P,
    mut op: F,
) -> Result<T, SyncError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ConnectError>>,
    P: FnMut(&ConnectError) -> bool,
{
    for attempt in 0..=RPC_RETRY_MAX_RETRIES {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let outcome = tokio::select! {
            biased;
            _ = wait_for_shutdown_true(shutdown) => return Err(SyncError::Cancelled),
            res = op() => res,
        };
        match outcome {
            Ok(value) => return Ok(value),
            Err(err) if attempt < RPC_RETRY_MAX_RETRIES && should_retry(&err) => {
                let delay_ms = retry_delay_ms(attempt);
                tracing::warn!(
                    op = op_name,
                    attempt = attempt + 1,
                    max_retries = RPC_RETRY_MAX_RETRIES,
                    code = ?err.code,
                    error = %err,
                    backoff_ms = delay_ms,
                    "transient RPC error during cutover; retrying"
                );
                sleep_cancellable(Duration::from_millis(delay_ms), shutdown).await?;
            }
            Err(err) => return Err(err.into()),
        }
    }
    unreachable!("retry loop always returns on the final attempt")
}

async fn retry_transient_rpc<T, F, Fut>(
    op_name: &'static str,
    shutdown: &mut watch::Receiver<bool>,
    op: F,
) -> Result<T, SyncError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, ConnectError>>,
{
    retry_rpc_with_policy(op_name, shutdown, is_transient_cutover_error, op).await
}

async fn retry_apply_with_rtt(
    op_name: &'static str,
    library: &Library,
    command_id: &str,
    expected_version: Option<weft_core::items::ItemVersion>,
    mutations: &[ItemMutation],
    shutdown: &mut watch::Receiver<bool>,
    mut should_retry: impl FnMut(&ConnectError) -> bool,
) -> Result<(weft_core::items::ItemMutationResult, Duration, usize), SyncError> {
    for attempt in 0..=RPC_RETRY_MAX_RETRIES {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        let started = Instant::now();
        let outcome = tokio::select! {
            biased;
            _ = wait_for_shutdown_true(shutdown) => return Err(SyncError::Cancelled),
            res = library.apply(
                command_id.to_owned(),
                expected_version.clone(),
                mutations.to_vec(),
            ) => res,
        };
        match outcome {
            Ok(result) => return Ok((result, started.elapsed(), attempt)),
            Err(err) if attempt < RPC_RETRY_MAX_RETRIES && should_retry(&err) => {
                let delay_ms = retry_delay_ms(attempt);
                tracing::warn!(
                    op = op_name,
                    command_id,
                    attempt = attempt + 1,
                    max_retries = RPC_RETRY_MAX_RETRIES,
                    code = ?err.code,
                    error = %err,
                    backoff_ms = delay_ms,
                    "transient CRDT Apply error during cutover; retrying idempotent command"
                );
                sleep_cancellable(Duration::from_millis(delay_ms), shutdown).await?;
            }
            Err(err) => return Err(err.into()),
        }
    }
    unreachable!("retry loop always returns on the final attempt")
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
    let (_never_cancel_tx, mut shutdown) = watch::channel(false);
    discover_files_with_shutdown(library, filter, &mut shutdown).await
}

fn represented_file_predicate(kind: MediaKind) -> ItemPredicate {
    ItemPredicate::And {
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
    }
}

async fn discover_files_with_shutdown(
    library: &Library,
    filter: MediaKindFilter,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Vec<DiscoveredFile>, SyncError> {
    let mut discovered = Vec::new();
    let mut seen_ids = BTreeSet::new();

    for &kind in filter.kinds() {
        let predicate = represented_file_predicate(kind);

        let mut after = String::new();
        let mut pages = 0usize;
        let kind_start = Instant::now();
        let kind_before = discovered.len();

        loop {
            let page = retry_transient_rpc("discover_files.query", shutdown, || {
                library.query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: predicate.clone(),
                        order: Vec::new(),
                    },
                    after.clone(),
                    128,
                )
            })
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

#[derive(Debug)]
struct IncrementalPlan {
    through: ItemReadVersion,
    summary_pages: usize,
    candidate_file_ids: BTreeSet<String>,
    clusters_touched_in_crdt: bool,
    ignores_touched_in_crdt: bool,
}

#[derive(Debug)]
enum IncrementalSummaryOutcome {
    Plan(IncrementalPlan),
    FallbackFullScan {
        reason: &'static str,
        definitions_changed: bool,
        summary_pages: usize,
    },
}

fn absorb_change_summary(
    summary: &ItemChangeSummary,
    candidate_file_ids: &mut BTreeSet<String>,
    existing_artifact_candidates: &mut BTreeSet<String>,
    artifact_type_removed: &mut bool,
    clusters_touched_in_crdt: &mut bool,
    ignores_touched_in_crdt: &mut bool,
) {
    if summary.files_changed {
        candidate_file_ids.extend(summary.file_item_ids.iter().cloned());
    }
    if summary.membership_types.contains(FILE_TYPE)
        || summary.removed_membership_types.contains(FILE_TYPE)
        || summary.removed_membership_types_unknown
        || summary.untyped_membership
    {
        candidate_file_ids.extend(summary.membership_item_ids.iter().cloned());
    }
    if summary.title_types.contains(FILE_TYPE) || summary.untyped_titles {
        candidate_file_ids.extend(summary.title_item_ids.iter().cloned());
    }
    if summary.relations.contains(ARTIFACT_FILE_RELATION) {
        candidate_file_ids.extend(summary.edge_endpoint_ids.iter().cloned());
        for added in &summary.added_edges {
            if added.relation == ARTIFACT_FILE_RELATION {
                candidate_file_ids.insert(added.child.clone());
            }
        }
    }

    let artifact_membership_touched = summary.membership_types.contains(ARTIFACT_TYPE)
        || summary.removed_membership_types.contains(ARTIFACT_TYPE)
        || summary.removed_membership_types_unknown
        || summary.untyped_membership;
    if artifact_membership_touched {
        if summary.removed_membership_types.contains(ARTIFACT_TYPE)
            || summary.removed_membership_types_unknown
            || summary.untyped_membership
        {
            *artifact_type_removed = true;
        }
        for id in &summary.membership_item_ids {
            if !summary.created_item_ids.contains(id) {
                existing_artifact_candidates.insert(id.clone());
            }
        }
    }

    if summary.touched_types.contains(SIMILARITY_CLUSTER_TYPE)
        || summary.membership_types.contains(SIMILARITY_CLUSTER_TYPE)
        || summary
            .removed_membership_types
            .contains(SIMILARITY_CLUSTER_TYPE)
        || summary.removed_membership_types_unknown
        || summary.untyped_membership
        || summary.relations.contains(SIMILARITY_MEMBER_RELATION)
    {
        *clusters_touched_in_crdt = true;
    }

    if summary.touched_types.contains(SIMILARITY_IGNORE_TYPE)
        || summary.membership_types.contains(SIMILARITY_IGNORE_TYPE)
        || summary
            .removed_membership_types
            .contains(SIMILARITY_IGNORE_TYPE)
        || summary.removed_membership_types_unknown
        || summary.untyped_membership
    {
        *ignores_touched_in_crdt = true;
    }
}

async fn collect_incremental_changes(
    library: &Library,
    from: &ItemReadVersion,
    mut latest: ItemReadVersion,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<IncrementalSummaryOutcome, SyncError> {
    let mut cursor = from.clone();
    let mut summary_pages = 0usize;
    let mut stale_retries = 0usize;
    let mut candidate_file_ids = BTreeSet::new();
    let mut existing_artifact_candidates = BTreeSet::new();
    let mut artifact_type_removed = false;
    let mut clusters_touched_in_crdt = false;
    let mut ignores_touched_in_crdt = false;

    while cursor != latest {
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        if summary_pages >= MAX_SUMMARY_PAGES {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "max_summary_pages_exceeded",
                definitions_changed: false,
                summary_pages,
            });
        }
        summary_pages += 1;

        let page_res = retry_rpc_with_policy(
            "discover_incremental.change_summary_page",
            shutdown,
            is_transient_lane1_apply_error,
            || {
                library.change_summary_page(
                    cursor.clone(),
                    latest.clone(),
                    Some(latest.change_head),
                    true,
                    false,
                )
            },
        )
        .await;

        let resp = match page_res {
            Ok(resp) => resp,
            Err(SyncError::Cancelled) => return Err(SyncError::Cancelled),
            Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::Aborted => {
                if stale_retries < MAX_SUMMARY_STALE_RETRIES {
                    stale_retries += 1;
                    let refreshed =
                        retry_transient_rpc("discover_incremental.refresh_state", shutdown, || {
                            library.state()
                        })
                        .await?;
                    latest = ItemReadVersion::from(&refreshed);
                    if latest.epoch != from.epoch || latest.change_head < cursor.change_head {
                        return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                            reason: "epoch_or_head_regressed",
                            definitions_changed: false,
                            summary_pages,
                        });
                    }
                    continue;
                }
                return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                    reason: "stale_version_retries_exhausted",
                    definitions_changed: false,
                    summary_pages,
                });
            }
            Err(SyncError::Connect(err))
                if err.code == connectrpc::ErrorCode::Unavailable
                    || is_fenced_host_precondition(&err) =>
            {
                return Err(err.into());
            }
            Err(SyncError::Connect(err)) => {
                tracing::warn!(
                    code = ?err.code,
                    error = %err,
                    "change_summary_page unavailable; falling back to full scan"
                );
                return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                    reason: "summary_rpc_error",
                    definitions_changed: false,
                    summary_pages,
                });
            }
            Err(err) => return Err(err),
        };

        if !resp.available {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "summary_unavailable",
                definitions_changed: false,
                summary_pages,
            });
        }
        let (Some(through), Some(summary)) = (resp.through, resp.summary) else {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "summary_missing_payload",
                definitions_changed: false,
                summary_pages,
            });
        };
        if through.epoch != latest.epoch
            || through.change_head <= cursor.change_head
            || through.change_head > latest.change_head
        {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "summary_non_advancing_cursor",
                definitions_changed: false,
                summary_pages,
            });
        }
        if summary.definitions_changed {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "definitions_changed",
                definitions_changed: true,
                summary_pages,
            });
        }
        if summary.items_overflow || summary.edges_overflow || summary.sets_overflow {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "summary_overflow",
                definitions_changed: false,
                summary_pages,
            });
        }

        absorb_change_summary(
            &summary,
            &mut candidate_file_ids,
            &mut existing_artifact_candidates,
            &mut artifact_type_removed,
            &mut clusters_touched_in_crdt,
            &mut ignores_touched_in_crdt,
        );
        cursor = through;
    }

    // Parent `trove:artifact` safety: an existing artifact that lost visibility or
    // `ARTIFACT_TYPE` without directly modifying its `trove:representation` edge must
    // fail closed to a full scan so orphaned child files are unlinked identically to
    // full discovery. An existing artifact that gained/restored visibility collects its
    // live `trove:representation` children as candidate files.
    if !existing_artifact_candidates.is_empty() {
        if existing_artifact_candidates.len() > MAX_ARTIFACT_PROBES {
            return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                reason: "artifact_probe_cap_exceeded",
                definitions_changed: false,
                summary_pages,
            });
        }
        for artifact_id in existing_artifact_candidates {
            let item =
                match retry_transient_rpc("discover_incremental.get_artifact", shutdown, || {
                    library.get(artifact_id.clone())
                })
                .await
                {
                    Ok(item) => item,
                    Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
                        return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                            reason: "artifact_not_found",
                            definitions_changed: false,
                            summary_pages,
                        });
                    }
                    Err(err) => return Err(err),
                };
            let has_artifact_type = item.summary.types.iter().any(|t| t == ARTIFACT_TYPE);
            if item.summary.alive && has_artifact_type {
                let mut after = String::new();
                let mut child_pages = 0usize;
                loop {
                    if child_pages >= MAX_ARTIFACT_CHILD_PAGES {
                        return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                            reason: "artifact_children_page_cap_exceeded",
                            definitions_changed: false,
                            summary_pages,
                        });
                    }
                    child_pages += 1;
                    let page = retry_transient_rpc(
                        "discover_incremental.artifact_children",
                        shutdown,
                        || {
                            library.query(
                                ItemQuery {
                                    scope: ItemQueryScope::Children {
                                        parent: artifact_id.clone(),
                                        relation: ARTIFACT_FILE_RELATION.into(),
                                    },
                                    predicate: ItemFilter::default().into(),
                                    order: Vec::new(),
                                },
                                after.clone(),
                                MAX_ITEM_PAGE,
                            )
                        },
                    )
                    .await?;
                    for entry in &page.entries {
                        candidate_file_ids.insert(entry.item.id.clone());
                    }
                    if !page.has_more || page.through.is_empty() {
                        break;
                    }
                    after = page.through;
                }
            } else if (!item.summary.alive && has_artifact_type) || artifact_type_removed {
                return Ok(IncrementalSummaryOutcome::FallbackFullScan {
                    reason: "artifact_hidden_or_untyped",
                    definitions_changed: false,
                    summary_pages,
                });
            }
        }
    }

    Ok(IncrementalSummaryOutcome::Plan(IncrementalPlan {
        through: latest,
        summary_pages,
        candidate_file_ids,
        clusters_touched_in_crdt,
        ignores_touched_in_crdt,
    }))
}

async fn evaluate_candidate_files(
    library: &Library,
    candidates: &BTreeSet<String>,
    filter: MediaKindFilter,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Vec<DiscoveredFile>, SyncError> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let candidate_vec: Vec<String> = candidates.iter().cloned().collect();
    let mut matched = Vec::new();
    let mut seen_ids = BTreeSet::new();

    for &kind in filter.kinds() {
        let base_predicate = represented_file_predicate(kind);
        for chunk in candidate_vec.chunks(MAX_ITEM_PAGE as usize) {
            let predicate = ItemPredicate::And {
                predicates: vec![
                    ItemPredicate::Ids {
                        ids: chunk.to_vec(),
                    },
                    base_predicate.clone(),
                ],
            };
            let mut after = String::new();
            loop {
                let page = retry_transient_rpc("discover_incremental.evaluate", shutdown, || {
                    library.query(
                        ItemQuery {
                            scope: ItemQueryScope::All,
                            predicate: predicate.clone(),
                            order: Vec::new(),
                        },
                        after.clone(),
                        MAX_ITEM_PAGE,
                    )
                })
                .await?;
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
                    matched.push(DiscoveredFile {
                        file_item_id: entry.item.id.clone(),
                        cas_hash: file.hash.clone(),
                        file_size: file.size,
                        media_kind: kind,
                        title: entry.item.title.clone(),
                        observed_synced_version: 0,
                    });
                }
                if !page.has_more || page.through.is_empty() {
                    break;
                }
                after = page.through;
            }
        }
    }

    Ok(matched)
}

/// Query all existing live `trove:similarity_cluster` items (and their
/// `trove:similarity_member` edges) from CRDT and hydrate them into SQLite before
/// allocating any new cluster keys, advancing `sqlite_sequence` past `max(cluster_num)`.
pub async fn hydrate_existing_clusters_from_crdt(
    library: &Library,
    state: &mut StateDb,
) -> Result<usize, SyncError> {
    let (_never_cancel_tx, mut shutdown) = watch::channel(false);
    hydrate_existing_clusters_from_crdt_with_shutdown(library, state, &mut shutdown).await
}

async fn hydrate_existing_clusters_from_crdt_with_shutdown(
    library: &Library,
    state: &mut StateDb,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let mut hydrated = Vec::new();
    let mut seen = HashSet::new();
    let mut after = String::new();

    loop {
        let page = retry_transient_rpc("hydrate_clusters.query", shutdown, || {
            library.query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
        })
        .await?;

        for entry in &page.entries {
            if !entry.item.alive {
                continue;
            }
            let item = retry_transient_rpc("hydrate_clusters.get", shutdown, || {
                library.get(entry.item.id.clone())
            })
            .await?;
            let cluster_num = item
                .properties
                .get(SIM_CLUSTER_NUM)
                .and_then(Value::as_i64)
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    ConnectError::failed_precondition(
                        "missing or invalid similarity cluster number",
                    )
                })?;
            let cluster_key = format_cluster_key(cluster_num);
            let external_key = ExternalId {
                namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                value: cluster_key.clone(),
            }
            .key()?;
            if item
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(Value::as_str)
                != Some(external_key.as_str())
                || item.properties.get(SIM_CLUSTER_KEY).and_then(Value::as_str)
                    != Some(cluster_key.as_str())
                || !seen.insert(cluster_num)
            {
                return Err(ConnectError::failed_precondition(
                    "inconsistent or duplicate similarity cluster key",
                )
                .into());
            }
            let Some(tier) = item
                .properties
                .get(SIM_TIER)
                .and_then(Value::as_str)
                .and_then(SimilarityTier::parse)
            else {
                continue;
            };
            let Some(media_kind) = item
                .properties
                .get(SIM_MEDIA_KIND)
                .and_then(Value::as_str)
                .and_then(MediaKind::parse)
            else {
                continue;
            };

            let edges = list_cluster_member_edges(library, &item.summary.id, shutdown).await?;
            let mut members = Vec::with_capacity(edges.len());
            for edge in edges {
                let rank = edge
                    .properties
                    .get(SIM_RANK)
                    .and_then(Value::as_i64)
                    .unwrap_or(1);
                let ord = edge
                    .properties
                    .get(SIM_SORT_ORDINAL)
                    .and_then(Value::as_i64)
                    .unwrap_or_else(|| sort_ordinal(cluster_num, rank));
                let cs = edge
                    .properties
                    .get(SIM_CLARITY_SCORE)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let grade = edge
                    .properties
                    .get(SIM_CLARITY_GRADE)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .unwrap_or_else(|| clarity_grade(cs).to_owned());
                let eff_res = edge
                    .properties
                    .get(SIM_EFFECTIVE_RESOLUTION)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let sim_bps = edge
                    .properties
                    .get(SIM_SIMILARITY_BPS)
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let overlap_ms = edge.properties.get(SIM_OVERLAP_MS).and_then(Value::as_i64);
                let match_note = edge
                    .properties
                    .get(SIM_MATCH_NOTE)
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
                .get(SIM_RECLAIMABLE_BYTES)
                .and_then(Value::as_i64)
                .filter(|&v| v >= 0)
                .map(|v| v as u64)
                .unwrap_or(0);
            let savings_band = item
                .properties
                .get(SIM_SAVINGS_BAND)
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
    let (_never_cancel_tx, mut shutdown) = watch::channel(false);
    load_ignored_signatures_with_shutdown(library, &mut shutdown).await
}

async fn load_ignored_signatures_with_shutdown(
    library: &Library,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<HashSet<String>, SyncError> {
    let mut ignored = HashSet::new();
    let mut after = String::new();
    loop {
        let page = retry_transient_rpc("load_ignored_signatures.query", shutdown, || {
            library.query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_IGNORE_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
        })
        .await?;

        for entry in &page.entries {
            if !entry.item.alive {
                continue;
            }
            let item = retry_transient_rpc("load_ignored_signatures.get", shutdown, || {
                library.get(entry.item.id.clone())
            })
            .await?;
            if let Some(sig) = item
                .properties
                .get(SIM_IGNORE_SIGNATURE)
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
            prev != current_stop_limit && current_stop_limit.abs_diff(prev) >= (prev / 10).max(5)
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
    if *shutdown.borrow() {
        return Err(SyncError::Cancelled);
    }
    let mut report = CycleReport::default();
    let mut pacer = AdaptivePacer::new(config.batch_interval_ms);
    let workspace_id = library.space().workspace_id;
    let filter_key = config.media_kind_filter.as_str();

    // Capture the live space version first so idle/incremental cycles can prove
    // whether schema verification, hydration, discovery, and cluster drift checks
    // are needed before issuing any broad CRDT queries.
    let initial_state = retry_transient_rpc("discover.state", shutdown, || library.state()).await?;
    let initial_version = ItemReadVersion::from(&initial_state);

    let persisted_watermark = state.discovery_watermark()?;
    let schema_verified = state.similarity_schema_verified()?;
    let clusters_reconcile_pending = state.clusters_reconcile_pending()?;

    let watermark_matches = persisted_watermark.as_ref().is_some_and(|w| {
        !w.epoch.is_empty()
            && !initial_version.epoch.is_empty()
            && w.workspace_id == workspace_id
            && w.media_kind_filter == filter_key
            && w.epoch == initial_version.epoch
            && initial_version.change_head >= w.change_head
    });

    let mut discovery_mode = DiscoveryMode::Full;
    let mut incremental_plan: Option<IncrementalPlan> = None;
    let mut definitions_changed = false;
    let mut clusters_touched_in_crdt = false;
    let mut ignores_touched_in_crdt = false;
    let mut fallback_reason: Option<&'static str> = None;

    if watermark_matches {
        let wm = persisted_watermark.as_ref().expect("checked above");
        if wm.change_head == initial_version.change_head {
            discovery_mode = DiscoveryMode::Idle;
        } else {
            let from = ItemReadVersion {
                epoch: wm.epoch.clone(),
                change_head: wm.change_head,
            };
            match Box::pin(collect_incremental_changes(
                library,
                &from,
                initial_version.clone(),
                shutdown,
            ))
            .await?
            {
                IncrementalSummaryOutcome::Plan(plan) => {
                    discovery_mode = DiscoveryMode::Incremental;
                    clusters_touched_in_crdt = plan.clusters_touched_in_crdt;
                    ignores_touched_in_crdt = plan.ignores_touched_in_crdt;
                    incremental_plan = Some(plan);
                }
                IncrementalSummaryOutcome::FallbackFullScan {
                    reason,
                    definitions_changed: defs_changed,
                    summary_pages,
                } => {
                    discovery_mode = DiscoveryMode::Full;
                    definitions_changed = defs_changed;
                    fallback_reason = Some(reason);
                    report.summary_pages = summary_pages;
                }
            }
        }
    } else if persisted_watermark.is_some() {
        fallback_reason = Some("watermark_mismatch");
    }

    if let Some(reason) = fallback_reason {
        tracing::info!(
            reason,
            summary_pages = report.summary_pages,
            "falling back to full media file discovery"
        );
    }

    // For full scans, `full_scan_start` MUST be captured strictly BEFORE schema
    // verification, initial cluster hydration, file discovery, and Phase 0 drift
    // checks so any concurrent schema/cluster/file write racing those steps has
    // `change_head > full_scan_start.change_head` and is guaranteed to replay on
    // the next cycle.
    let mut full_scan_start: Option<ItemReadVersion> =
        (!initial_version.epoch.is_empty()).then(|| initial_version.clone());
    let mut schema_verified_to_persist: Option<SchemaVerifiedMarker> = None;

    let verified_target_epoch = incremental_plan
        .as_ref()
        .map(|p| p.through.epoch.clone())
        .unwrap_or_else(|| initial_version.epoch.clone());
    let schema_already_verified = !config.dry_run
        && matches!(
            discovery_mode,
            DiscoveryMode::Idle | DiscoveryMode::Incremental
        )
        && !definitions_changed
        && schema_verified.as_ref().is_some_and(|m| {
            !m.epoch.is_empty()
                && m.workspace_id == workspace_id
                && m.epoch == verified_target_epoch
        });

    if !config.dry_run && !schema_already_verified {
        let installed = retry_transient_rpc("ensure_similarity_schema", shutdown, || {
            Box::pin(ensure_similarity_schema(library))
        })
        .await?;
        if installed {
            tracing::info!("installed current media similarity schema");
            // Schema installation wrote new definitions; switch to Full scan,
            // capture `full_scan_start` AFTER our own install commit, and re-verify
            // schema strictly AFTER `full_scan_start` so any concurrent definition
            // edit racing install/hydration/discovery is never masked by the watermark.
            discovery_mode = DiscoveryMode::Full;
            incremental_plan = None;
            let post_install = ItemReadVersion::from(
                &retry_transient_rpc("ensure_similarity_schema.state", shutdown, || {
                    library.state()
                })
                .await?,
            );
            let reinstalled =
                retry_transient_rpc("ensure_similarity_schema.reverify", shutdown, || {
                    Box::pin(ensure_similarity_schema(library))
                })
                .await?;
            if !reinstalled && !post_install.epoch.is_empty() {
                schema_verified_to_persist = Some(SchemaVerifiedMarker {
                    workspace_id: workspace_id.clone(),
                    epoch: post_install.epoch.clone(),
                });
                full_scan_start = Some(post_install);
            } else {
                // Fail closed if schema changed concurrently during re-verify.
                full_scan_start = None;
            }
        } else if !verified_target_epoch.is_empty() {
            schema_verified_to_persist = Some(SchemaVerifiedMarker {
                workspace_id: workspace_id.clone(),
                epoch: verified_target_epoch,
            });
        }
    }

    // Hydrate existing CRDT clusters before allocating any new `G00001..` keys
    // so a fresh or recreated `media_analysis.sqlite` never collides with existing keys.
    // On idle/incremental cycles where CRDT confirmed no cluster changes, skip the empty scan.
    let should_hydrate = !state.has_any_clusters()?
        && (discovery_mode == DiscoveryMode::Full || clusters_touched_in_crdt);
    if should_hydrate {
        report.hydrated_clusters = Box::pin(hydrate_existing_clusters_from_crdt_with_shutdown(
            library, state, shutdown,
        ))
        .await?;
        if report.hydrated_clusters > 0 {
            tracing::info!(
                hydrated_clusters = report.hydrated_clusters,
                "hydrated pre-existing CRDT similarity clusters into fresh state DB"
            );
        }
    }

    // === Phase 0: Discover files & reconcile/dissolve existing or already-analyzed clusters ===
    report.discovery_mode = discovery_mode;
    let files_changed_in_cycle: bool;
    let watermark_to_persist: Option<DiscoveryWatermark>;

    match discovery_mode {
        DiscoveryMode::Full => {
            let discovered = Box::pin(discover_files_with_shutdown(
                library,
                config.media_kind_filter,
                shutdown,
            ))
            .await?;
            report.discovered_files = state.upsert_discovered_files_with_opts(
                &discovered,
                config.media_kind_filter.kinds(),
                !config.dry_run,
                config.dry_run,
            )?;
            report.files_changed = report.discovered_files;
            files_changed_in_cycle = true;
            watermark_to_persist = full_scan_start.and_then(|scan_start| {
                (!scan_start.epoch.is_empty()).then(|| DiscoveryWatermark {
                    workspace_id: workspace_id.clone(),
                    epoch: scan_start.epoch,
                    change_head: scan_start.change_head,
                    media_kind_filter: filter_key.to_owned(),
                })
            });
        }
        DiscoveryMode::Incremental => {
            let plan = incremental_plan.expect("incremental plan must exist in incremental mode");
            report.summary_pages = plan.summary_pages;
            report.candidate_files = plan.candidate_file_ids.len();
            if plan.candidate_file_ids.is_empty() {
                report.files_changed = 0;
                report.discovered_files =
                    state.count_alive_discovered_files(config.media_kind_filter.single())?;
                files_changed_in_cycle = false;
            } else {
                let matched = Box::pin(evaluate_candidate_files(
                    library,
                    &plan.candidate_file_ids,
                    config.media_kind_filter,
                    shutdown,
                ))
                .await?;
                let outcome = state.reconcile_discovered_candidates_with_opts(
                    &plan.candidate_file_ids,
                    &matched,
                    config.media_kind_filter.kinds(),
                    !config.dry_run,
                    config.dry_run,
                )?;
                report.files_changed = outcome.changed_files;
                report.discovered_files = outcome.alive_in_scope;
                files_changed_in_cycle = outcome.changed_files > 0;
            }
            watermark_to_persist = (!plan.through.epoch.is_empty()).then(|| DiscoveryWatermark {
                workspace_id: workspace_id.clone(),
                epoch: plan.through.epoch,
                change_head: plan.through.change_head,
                media_kind_filter: filter_key.to_owned(),
            });
        }
        DiscoveryMode::Idle => {
            report.summary_pages = 0;
            report.candidate_files = 0;
            report.files_changed = 0;
            report.discovered_files =
                state.count_alive_discovered_files(config.media_kind_filter.single())?;
            files_changed_in_cycle = false;
            watermark_to_persist = None;
        }
    }

    tracing::info!(
        discovery_mode = report.discovery_mode.as_str(),
        summary_pages = report.summary_pages,
        candidate_files = report.candidate_files,
        files_changed = report.files_changed,
        discovered_files = report.discovered_files,
        "phase 0 discovery complete"
    );

    let now_ms = current_epoch_ms();
    let pending = state.list_pending_cas(config.media_kind_filter.single(), now_ms)?;
    let has_pending_lane1 = if config.dry_run {
        false
    } else {
        state.has_pending_lane1_files(config.media_kind_filter.single())?
    };
    let has_dirty_clusters = state.has_dirty_clusters()?;

    let need_cluster_reconcile = discovery_mode == DiscoveryMode::Full
        || files_changed_in_cycle
        || clusters_touched_in_crdt
        || ignores_touched_in_crdt
        || clusters_reconcile_pending
        || report.hydrated_clusters > 0;

    if need_cluster_reconcile {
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
            let ignored_signatures =
                load_ignored_signatures_with_shutdown(library, shutdown).await?;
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
                pending.is_empty(),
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
            }
        }
        // Persist Phase 0 watermark and schema verification marker ONLY AFTER
        // schema verification, hydration, discovery, and cluster drift checks have
        // all committed cleanly to SQLite.
        if !config.dry_run {
            state.commit_phase0_progress(
                watermark_to_persist.as_ref(),
                schema_verified_to_persist.as_ref(),
                pending.is_empty(),
            )?;
            let flushed =
                Box::pin(flush_lane2_clusters(library, state, &mut pacer, shutdown)).await?;
            report.phase0_clusters_flushed = flushed;
            report.lane2_clusters_flushed += flushed;
            report.lane1_files_flushed += Box::pin(flush_lane1_files(
                library,
                state,
                config.media_kind_filter.single(),
                &mut pacer,
                shutdown,
            ))
            .await?;
        }
        if pending.is_empty() {
            if *shutdown.borrow() {
                report.cancelled = true;
            }
            return Ok(report);
        }
    } else {
        if !config.dry_run
            && (watermark_to_persist.is_some() || schema_verified_to_persist.is_some())
        {
            state.commit_phase0_progress(
                watermark_to_persist.as_ref(),
                schema_verified_to_persist.as_ref(),
                false,
            )?;
        }
        if !config.dry_run {
            if has_dirty_clusters {
                let flushed =
                    Box::pin(flush_lane2_clusters(library, state, &mut pacer, shutdown)).await?;
                report.phase0_clusters_flushed = flushed;
                report.lane2_clusters_flushed += flushed;
            }
            if has_pending_lane1 {
                report.lane1_files_flushed += Box::pin(flush_lane1_files(
                    library,
                    state,
                    config.media_kind_filter.single(),
                    &mut pacer,
                    shutdown,
                ))
                .await?;
            }
        }
        if pending.is_empty() {
            tracing::info!(
                discovery_mode = report.discovery_mode.as_str(),
                "no CRDT media/cluster changes and local queues empty; skipping cluster drift scan and recluster"
            );
            if *shutdown.borrow() {
                report.cancelled = true;
            }
            return Ok(report);
        }
    }

    // === Phase 1: Parallel analysis + incremental MIH re-clustering & CRDT flush ===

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
    // `stop_new_work` halts new queue pops and cancels in-flight extractions without
    // discarding already-completed results waiting to be committed to SQLite.
    let (stop_new_work_tx, stop_new_work_rx) = watch::channel(false);
    // `abort_send` is only triggered on fatal loop errors right before `rx` is dropped.
    let (abort_send_tx, abort_send_rx) = watch::channel(false);

    let mut handles = Vec::with_capacity(worker_count);
    for worker_id in 0..worker_count {
        let queue = Arc::clone(&queue);
        let tx = tx.clone();
        let cas_root = config.cas_root.clone();
        let extract_cfg = config.extract.clone();
        let worker_shutdown = shutdown.clone();
        let worker_stop = stop_new_work_rx.clone();
        let worker_abort = abort_send_rx.clone();

        handles.push(tokio::spawn(async move {
            loop {
                if *worker_shutdown.borrow() || *worker_stop.borrow() || *worker_abort.borrow() {
                    break;
                }
                let next = {
                    let mut guard = queue.lock().await;
                    guard.pop_front()
                };
                let Some(item) = next else {
                    break;
                };
                if *worker_shutdown.borrow() || *worker_stop.borrow() || *worker_abort.borrow() {
                    break;
                }
                let res = match validate_cas_object_path(&cas_root, &item.cas_hash) {
                    Ok(path) => {
                        let mut stop_work = worker_shutdown.clone();
                        let mut stop_new = worker_stop.clone();
                        let mut abort_work = worker_abort.clone();
                        tokio::select! {
                            biased;
                            _ = wait_for_shutdown_true(&mut stop_work) => break,
                            _ = wait_for_shutdown_true(&mut stop_new) => break,
                            _ = wait_for_shutdown_true(&mut abort_work) => break,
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
                let mut abort_send = worker_abort.clone();
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown_true(&mut abort_send) => break,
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
                let _ = stop_new_work_tx.send(true);
                break;
            }
            maybe_msg = rx.recv() => {
                let Some((item, result)) = maybe_msg else {
                    break;
                };
                match persist_phase1_result(state, &mut report, &item, result) {
                    Ok(true) => since_last_cluster += 1,
                    Ok(false) => {}
                    Err(err) => {
                        loop_err = Some(err);
                        break;
                    }
                }

                if since_last_cluster >= cluster_every {
                    since_last_cluster = 0;
                    match Box::pin(recluster_and_flush(
                        library,
                        state,
                        config,
                        &mut pacer,
                        shutdown,
                        &mut report,
                        false,
                    ))
                    .await
                    {
                        Ok(()) => {}
                        Err(SyncError::Cancelled) => {
                            report.cancelled = true;
                            let _ = stop_new_work_tx.send(true);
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

    if loop_err.is_none() && report.cancelled {
        // Graceful shutdown: drain and commit every already-analyzed result still in
        // `rx` or waiting in worker `tx.send()` before closing SQLite so a restarted or
        // upgraded analyzer resumes cleanly without re-analyzing completed items.
        while let Some((item, result)) = rx.recv().await {
            if let Err(err) = persist_phase1_result(state, &mut report, &item, result) {
                loop_err = Some(err);
                break;
            }
        }
    }

    if loop_err.is_some() {
        let _ = stop_new_work_tx.send(true);
        let _ = abort_send_tx.send(true);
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
        let need_final_recluster = report.analyzed_ok > 0
            || state.clusters_reconcile_pending()?
            || (!config.dry_run
                && (state.has_pending_lane1_files(config.media_kind_filter.single())?
                    || state.has_dirty_clusters()?));
        if need_final_recluster {
            match Box::pin(recluster_and_flush(
                library,
                state,
                config,
                &mut pacer,
                shutdown,
                &mut report,
                dissolve_unclaimed,
            ))
            .await
            {
                Ok(()) => {}
                Err(SyncError::Cancelled) => {
                    report.cancelled = true;
                }
                Err(err) => return Err(err),
            }
        }
    }

    Ok(report)
}

fn persist_phase1_result(
    state: &mut StateDb,
    report: &mut CycleReport,
    item: &PendingCas,
    result: Result<AnalyzedMedia, ExtractError>,
) -> Result<bool, SyncError> {
    match result {
        Ok(analyzed) => {
            state.record_cas_success(&item.cas_hash, &analyzed)?;
            report.analyzed_ok += 1;
            Ok(true)
        }
        Err(err) => {
            let retryable = err.is_retryable();
            tracing::warn!(
                cas_hash = %item.cas_hash,
                retryable,
                error = %err,
                "CAS media analysis failed; recording status"
            );
            state.record_cas_error(
                &item.cas_hash,
                item.media_kind,
                &err.to_string(),
                retryable,
                current_epoch_ms(),
            )?;
            report.analyzed_errors += 1;
            Ok(false)
        }
    }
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
    let ignored_signatures = load_ignored_signatures_with_shutdown(library, shutdown).await?;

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
    if dissolve_unclaimed && !config.dry_run {
        state.set_clusters_reconcile_pending(false)?;
    }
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

fn lane1_properties(file: &PendingLane1File) -> Result<ItemProperties, ConnectError> {
    let summary_val: Value = serde_json::from_str(&file.vpdq_summary_json)
        .map_err(|e| ConnectError::invalid_argument(format!("invalid vpdq_summary json: {e}")))?;
    Ok([
        (MEDIA_ANALYZED_HASH, Value::from(file.cas_hash.clone())),
        (MEDIA_ANALYSIS_VERSION, Value::from(file.analysis_version)),
        (MEDIA_FP_ALGO, Value::from(file.fp_algo.clone())),
        (MEDIA_FP_DIGEST, Value::from(file.fp_digest.clone())),
        (MEDIA_PDQ_HEX, Value::from(file.pdq_hex.clone())),
        (MEDIA_CLARITY_SCORE, Value::from(file.clarity_score)),
        (MEDIA_CLARITY_GRADE, Value::from(file.clarity_grade.clone())),
        (MEDIA_CLARITY_FLAGS, Value::from(file.clarity_flags)),
        (
            MEDIA_EFFECTIVE_RESOLUTION,
            Value::from(file.effective_resolution),
        ),
        (MEDIA_CODEC, Value::from(file.codec.clone())),
        (MEDIA_BITRATE_BPS, Value::from(file.bitrate_bps)),
        (MEDIA_FPS_MILLI, Value::from(file.fps_milli)),
        (MEDIA_VPDQ_SUMMARY, summary_val),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value))
    .collect())
}

fn lane1_mutation(file: &PendingLane1File, properties: ItemProperties) -> ItemMutation {
    let mutations = properties
        .into_iter()
        .map(|(key, value)| {
            // Keep the summary in one register to avoid CRDT list churn.
            let value = if key == MEDIA_VPDQ_SUMMARY {
                ItemPropertyValue::Atomic(value)
            } else {
                ItemPropertyValue::Json(value)
            };
            ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key,
                value,
            }
        })
        .collect();
    ItemMutation::EditProperties {
        item: ItemRef::Id(file.file_item_id.clone()),
        mutations,
    }
}

/// Flush Lane 1 in receipt order. An atomic JSON register still contributes
/// every removed descendant to the change summary when it is overwritten.
pub async fn flush_lane1_files(
    library: &Library,
    state: &mut StateDb,
    media_kind: Option<MediaKind>,
    pacer: &mut AdaptivePacer,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<usize, SyncError> {
    let pending = state.list_pending_lane1_files(media_kind)?;
    let mut flushed = 0usize;
    for chunk in pending.chunks(MAX_ITEM_PAGE as usize) {
        let mut remaining: Vec<PendingLane1File> = chunk.to_vec();
        let mut replan_attempts = 0usize;

        'chunk: while !remaining.is_empty() {
            if *shutdown.borrow() {
                return Err(SyncError::Cancelled);
            }
            let desired = remaining
                .iter()
                .map(lane1_properties)
                .collect::<Result<Vec<_>, _>>()?;
            let mut expected =
                retry_transient_rpc("flush_lane1.state", shutdown, || library.state()).await?;
            let ids: Vec<String> = remaining
                .iter()
                .map(|file| file.file_item_id.clone())
                .collect();
            let paths: Vec<Vec<String>> = desired[0].keys().map(|key| vec![key.clone()]).collect();
            let page = retry_transient_rpc("flush_lane1.query_page", shutdown, || {
                library.query_page(ItemQueryPageRequest {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemPredicate::Ids { ids: ids.clone() },
                        order: Vec::new(),
                    },
                    paths: paths.clone(),
                    after: String::new(),
                    limit: MAX_ITEM_PAGE,
                })
            })
            .await?;
            if page.version != ItemReadVersion::from(&expected) {
                if replan_attempts < RPC_RETRY_MAX_RETRIES {
                    let delay_ms = retry_delay_ms(replan_attempts);
                    replan_attempts += 1;
                    tracing::warn!(
                        attempt = replan_attempts,
                        max_retries = RPC_RETRY_MAX_RETRIES,
                        backoff_ms = delay_ms,
                        "catalog version advanced while reading Lane 1 snapshot; retrying chunk"
                    );
                    sleep_cancellable(Duration::from_millis(delay_ms), shutdown).await?;
                    continue 'chunk;
                }
                return Err(ConnectError::aborted(
                    "catalog changed while reading pending media files",
                )
                .into());
            }
            if page.page.entries.len() != remaining.len() {
                return Err(ConnectError::aborted(
                    "catalog changed while reading pending media files",
                )
                .into());
            }
            let mut snapshots = BTreeMap::new();
            let mut packer = ChangeSummaryBatchPacker::with_defaults();
            let mut already_applied = Vec::new();
            let mut synced_ids: HashSet<String> = HashSet::new();
            // Both the state query and the explicit-ID graph query order by UUID.
            for (((file, properties), entry), row) in remaining
                .iter()
                .zip(desired)
                .zip(page.page.entries)
                .zip(page.properties)
            {
                if entry.item.id != file.file_item_id
                    || entry
                        .item
                        .file
                        .as_ref()
                        .is_none_or(|f| f.hash != file.cas_hash)
                {
                    return Err(ConnectError::aborted("pending media file version changed").into());
                }
                let previous: ItemProperties = row
                    .values
                    .into_iter()
                    .filter_map(|value| Some((value.path.into_iter().next()?, value.value?)))
                    .collect();
                if previous == properties {
                    // A previous run may have stopped after Apply but before marking SQLite.
                    already_applied.push(lane1_receipt(file));
                    synced_ids.insert(file.file_item_id.clone());
                    continue;
                }
                snapshots.insert(entry.item.id, previous);
                packer.push_with_snapshots(
                    file,
                    vec![lane1_mutation(file, properties)],
                    &snapshots,
                )?;
            }
            if !already_applied.is_empty() {
                state.mark_lane1_synced(&already_applied)?;
                flushed += already_applied.len();
            }

            let mut needs_replan = false;
            for batch in packer.finish() {
                if *shutdown.borrow() {
                    return Err(SyncError::Cancelled);
                }
                let mutations = batch.flattened_mutations();
                let mut revisions = vec![(expected.epoch.as_str(), expected.change_head as i64)];
                revisions.extend(
                    batch
                        .units
                        .iter()
                        .map(|(file, _)| (file.file_item_id.as_str(), file.sync_revision)),
                );
                let command_id = deterministic_command_id(
                    "trove:media-analysis:file-v1",
                    &revisions,
                    &mutations,
                )?;
                let apply_res = retry_apply_with_rtt(
                    "flush_lane1.apply",
                    library,
                    &command_id,
                    Some(expected.applied_version.clone()),
                    &mutations,
                    shutdown,
                    is_transient_lane1_apply_error,
                )
                .await;
                let (result, rtt, attempts) = match apply_res {
                    Ok(v) => v,
                    Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::Aborted => {
                        if replan_attempts < RPC_RETRY_MAX_RETRIES {
                            let delay_ms = retry_delay_ms(replan_attempts);
                            replan_attempts += 1;
                            tracing::warn!(
                                attempt = replan_attempts,
                                max_retries = RPC_RETRY_MAX_RETRIES,
                                error = %err,
                                backoff_ms = delay_ms,
                                "Lane 1 Apply hit stale catalog version; replanning remaining chunk"
                            );
                            sleep_cancellable(Duration::from_millis(delay_ms), shutdown).await?;
                            needs_replan = true;
                            break;
                        }
                        return Err(err.into());
                    }
                    Err(err) => return Err(err),
                };
                if !result.receipt.applied || !result.receipt.durable {
                    return Err(ConnectError::internal(
                        "Lane 1 Apply was not durably acknowledged",
                    )
                    .into());
                }
                if result.receipt.duplicate {
                    if attempts > 0 {
                        // A prior attempt committed right before a cutover transport drop;
                        // mark this batch synced and continue or replan remaining files.
                        let synced: Vec<_> = batch
                            .units
                            .into_iter()
                            .map(|(file, _)| {
                                synced_ids.insert(file.file_item_id.clone());
                                lane1_receipt(file)
                            })
                            .collect();
                        state.mark_lane1_synced(&synced)?;
                        flushed += synced.len();
                        replan_attempts = 0;
                        let exact_next = result.state.epoch == expected.epoch
                            && result.state.change_head == expected.change_head + 1;
                        pacer.pace_after_apply(rtt, shutdown).await?;
                        if exact_next {
                            expected = result.state;
                            continue;
                        }
                        needs_replan = true;
                        break;
                    }
                    if replan_attempts < RPC_RETRY_MAX_RETRIES {
                        let delay_ms = retry_delay_ms(replan_attempts);
                        replan_attempts += 1;
                        tracing::warn!(
                            attempt = replan_attempts,
                            max_retries = RPC_RETRY_MAX_RETRIES,
                            backoff_ms = delay_ms,
                            "Lane 1 batch returned duplicate receipt; replanning remaining chunk"
                        );
                        sleep_cancellable(Duration::from_millis(delay_ms), shutdown).await?;
                        needs_replan = true;
                        break;
                    }
                    return Err(ConnectError::aborted(
                        "media analysis batch was concurrently applied",
                    )
                    .into());
                }
                expected = result.state;
                let synced: Vec<_> = batch
                    .units
                    .into_iter()
                    .map(|(file, _)| {
                        synced_ids.insert(file.file_item_id.clone());
                        lane1_receipt(file)
                    })
                    .collect();
                state.mark_lane1_synced(&synced)?;
                flushed += synced.len();
                replan_attempts = 0;
                pacer.pace_after_apply(rtt, shutdown).await?;
            }

            remaining.retain(|file| !synced_ids.contains(&file.file_item_id));
            if !needs_replan {
                debug_assert!(remaining.is_empty());
                break 'chunk;
            }
        }
    }
    Ok(flushed)
}

fn lane1_receipt(file: &PendingLane1File) -> (String, String, i64, String) {
    (
        file.file_item_id.clone(),
        file.cas_hash.clone(),
        file.analysis_version,
        file.analysis_digest.clone(),
    )
}

// Keep a whole cluster in one command whenever its actual changes fit.
// Adding a member costs a relation record; removing it only touches endpoints.
fn cluster_fits(mutations: &[ItemMutation]) -> bool {
    mutations.len() <= MAX_ITEM_MUTATIONS
        && ChangeSummaryBudget::from_mutations(mutations)
            .fits_limits(&ChangeSummaryBudgetLimits::default())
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
        if *shutdown.borrow() {
            return Err(SyncError::Cancelled);
        }
        if cluster.crdt_item_id.is_none()
            && let Some(existing_id) =
                lookup_cluster_item_id(library, &cluster.cluster_key, shutdown).await?
        {
            verify_compatible_crdt_cluster(library, &existing_id, cluster, shutdown).await?;
            state.set_cluster_crdt_item_id(cluster.cluster_num, &existing_id)?;
            cluster.crdt_item_id = Some(existing_id);
        }
    }

    let mut flushed = 0usize;

    // 1. New clusters that fit are atomic, including all their member links.
    let limits = ChangeSummaryBudgetLimits::default();
    let mut packer = ChangeSummaryBatchPacker::new(limits)?;
    let mut active_other = Vec::new();
    let mut dissolved = Vec::new();
    for cluster in dirty {
        if !cluster.active {
            dissolved.push(cluster);
            continue;
        }
        if cluster.crdt_item_id.is_some() || cluster.members.len() >= limits.max_distinct_ids {
            active_other.push(cluster);
            continue;
        }
        let temp_id = format!("sim-cluster-{}", cluster.cluster_num);
        let mut muts = Vec::with_capacity(1 + cluster.members.len());
        muts.push(build_cluster_create_mutation(&temp_id, &cluster)?);
        for (idx, member) in cluster.members.iter().enumerate() {
            muts.push(build_member_link_mutation(
                format!("sim-edge-{}-{idx}", cluster.cluster_num),
                ItemRef::Temp(temp_id.clone()),
                &cluster,
                member,
            ));
        }
        if !cluster_fits(&muts) {
            active_other.push(cluster);
            continue;
        }
        packer.push(
            (
                cluster.cluster_num,
                cluster.cluster_key,
                temp_id,
                cluster.desired_digest,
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
        let command_id =
            deterministic_command_id("trove:media-analysis:cluster-v1", &revisions, &mutations)?;
        let (result, rtt, _) = retry_apply_with_rtt(
            "flush_lane2.create_batch",
            library,
            &command_id,
            None,
            &mutations,
            shutdown,
            is_transient_cutover_error,
        )
        .await?;
        if !result.receipt.applied || !result.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 Create Apply was not durably acknowledged",
            )));
        }
        for ((cluster_num, _, temp_id, desired_digest, _), _) in batch.units {
            let item_id = result.created_items.get(&temp_id).ok_or_else(|| {
                ConnectError::internal("cluster Create receipt missing created_items entry")
            })?;
            state.mark_cluster_synced(cluster_num, Some(item_id), Some(&desired_digest))?;
            flushed += 1;
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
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
                let (res, rtt, _) = retry_apply_with_rtt(
                    "flush_lane2.create_large",
                    library,
                    &cmd_id,
                    None,
                    &create_muts,
                    shutdown,
                    is_transient_cutover_error,
                )
                .await?;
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
                    let (res, rtt, _) = retry_apply_with_rtt(
                        "flush_lane2.link_large",
                        library,
                        &cmd,
                        None,
                        &muts,
                        shutdown,
                        is_transient_cutover_error,
                    )
                    .await?;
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

            let item = retry_transient_rpc("flush_lane2.get_existing", shutdown, || {
                library.get(existing.clone())
            })
            .await?;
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
            let existing_edges = list_cluster_member_edges(library, &existing, shutdown).await?;
            let units = compute_existing_cluster_diff(
                &existing,
                &item.properties,
                existing_edges,
                cluster,
            )?;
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
            if !cluster_fits(&flat_muts) {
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
            let (res, rtt, _) = retry_apply_with_rtt(
                "flush_lane2.update_batch",
                library,
                &command_id,
                None,
                &mutations,
                shutdown,
                is_transient_cutover_error,
            )
            .await?;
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
            let item = match retry_transient_rpc("flush_lane2.get_dissolved", shutdown, || {
                library.get(item_id.clone())
            })
            .await
            {
                Ok(item) => item,
                Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
                    state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                    flushed += 1;
                    flushed_dissolved += 1;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let existing_edges = match list_cluster_member_edges(library, item_id, shutdown).await {
                Ok(e) => e,
                Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
                    state.mark_cluster_synced(cluster.cluster_num, None, None)?;
                    flushed += 1;
                    flushed_dissolved += 1;
                    continue;
                }
                Err(err) => return Err(err),
            };
            if !item.summary.alive && existing_edges.is_empty() {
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
            if !cluster_fits(&muts) {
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
            let (res, rtt, _) = retry_apply_with_rtt(
                "flush_lane2.delete_batch",
                library,
                &command_id,
                None,
                &mutations,
                shutdown,
                is_transient_cutover_error,
            )
            .await?;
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
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), SyncError> {
    let item = retry_transient_rpc("verify_compatible_crdt_cluster.get", shutdown, || {
        library.get(existing_item_id.into())
    })
    .await?;
    let existing_tier = item.properties.get(SIM_TIER).and_then(Value::as_str);
    let existing_kind = item.properties.get(SIM_MEDIA_KIND).and_then(Value::as_str);
    if existing_tier != Some(cluster.tier.as_str())
        || existing_kind != Some(cluster.media_kind.as_str())
        || item.properties.get(SIM_CLUSTER_NUM).and_then(Value::as_i64) != Some(cluster.cluster_num)
        || item.properties.get(SIM_CLUSTER_KEY).and_then(Value::as_str)
            != Some(cluster.cluster_key.as_str())
    {
        return Err(SyncError::ClusterKeyCollision {
            cluster_key: cluster.cluster_key.clone(),
            existing_item_id: existing_item_id.to_owned(),
        });
    }
    if !cluster.active {
        return Ok(());
    }
    let existing_edges = list_cluster_member_edges(library, existing_item_id, shutdown).await?;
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
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<String>, SyncError> {
    let ext = ExternalId {
        namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
        value: cluster_key.into(),
    };
    let ext_key = ext.key()?;
    let page = retry_transient_rpc("lookup_cluster_item_id.query", shutdown, || {
        library.query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![CATALOG_TYPE.into(), SIMILARITY_CLUSTER_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![EXTERNAL_ID_PROPERTY.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(ext_key.clone()),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
    })
    .await?;
    if page.has_more || page.entries.len() > 1 {
        return Err(
            ConnectError::failed_precondition("ambiguous similarity cluster identity").into(),
        );
    }
    Ok(page.entries.into_iter().next().map(|entry| entry.item.id))
}

async fn list_cluster_member_edges(
    library: &Library,
    cluster_item_id: &str,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Vec<ItemEdge>, SyncError> {
    let mut edges = Vec::new();
    let mut after = String::new();
    loop {
        let page = retry_transient_rpc("list_cluster_member_edges.query", shutdown, || {
            library.query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster_item_id.into(),
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
        })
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
        let page = retry_transient_rpc("list_alive_crdt_cluster_ids.query", shutdown, || {
            library.query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
        })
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
            || crdt_cluster_has_drifted(library, crdt_id, cluster, shutdown).await?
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
    shutdown: &mut watch::Receiver<bool>,
) -> Result<bool, SyncError> {
    let item = match retry_transient_rpc("crdt_cluster_has_drifted.get", shutdown, || {
        library.get(crdt_id.into())
    })
    .await
    {
        Ok(item) => item,
        Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
            return Ok(true);
        }
        Err(err) => return Err(err),
    };
    if !item.summary.alive {
        return Ok(true);
    }

    // Reconcile drift only against this database's known cluster identity.
    let expected_reclaimable = cluster.reclaimable_bytes.min(i64::MAX as u64) as i64;
    let props_match = item.properties.get(SIM_CLUSTER_NUM).and_then(Value::as_i64)
        == Some(cluster.cluster_num)
        && item.properties.get(SIM_CLUSTER_KEY).and_then(Value::as_str)
            == Some(cluster.cluster_key.as_str())
        && item.properties.get(SIM_TIER).and_then(Value::as_str) == Some(cluster.tier.as_str())
        && item.properties.get(SIM_MEDIA_KIND).and_then(Value::as_str)
            == Some(cluster.media_kind.as_str())
        && item
            .properties
            .get(SIM_MEMBER_COUNT)
            .and_then(Value::as_i64)
            == Some(cluster.members.len() as i64)
        && item
            .properties
            .get(SIM_RECLAIMABLE_BYTES)
            .and_then(Value::as_i64)
            == Some(expected_reclaimable)
        && item
            .properties
            .get(SIM_SAVINGS_BAND)
            .and_then(Value::as_str)
            == Some(cluster.savings_band.as_str())
        && item
            .properties
            .get(SIM_ALGO_VERSION)
            .and_then(Value::as_i64)
            == Some(ALGO_VERSION);
    if !props_match {
        return Ok(true);
    }

    let existing_edges = match list_cluster_member_edges(library, crdt_id, shutdown).await {
        Ok(edges) => edges,
        Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
            return Ok(true);
        }
        Err(err) => return Err(err),
    };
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
        for opt_key in [SIM_OVERLAP_MS, SIM_MATCH_NOTE] {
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
            for opt_key in [SIM_OVERLAP_MS, SIM_MATCH_NOTE] {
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
    let item = retry_transient_rpc("reconcile_cluster.get", shutdown, || {
        library.get(cluster_item_id.into())
    })
    .await?;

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
        let (res, rtt, _) = retry_apply_with_rtt(
            "reconcile_cluster.restore",
            library,
            &cmd,
            None,
            &restore_muts,
            shutdown,
            is_transient_cutover_error,
        )
        .await?;
        if !res.receipt.applied || !res.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 cluster restore Apply failed",
            )));
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
    }

    let existing_edges = list_cluster_member_edges(library, cluster_item_id, shutdown).await?;
    let units =
        compute_existing_cluster_diff(cluster_item_id, &item.properties, existing_edges, cluster)?;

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
        let (res, rtt, _) = retry_apply_with_rtt(
            "reconcile_cluster.update",
            library,
            &cmd,
            None,
            &muts,
            shutdown,
            is_transient_cutover_error,
        )
        .await?;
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
    let item = match retry_transient_rpc("delete_cluster.get", shutdown, || {
        library.get(cluster_item_id.into())
    })
    .await
    {
        Ok(item) => item,
        Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
            return Ok(());
        }
        Err(err) => return Err(err),
    };
    let existing_edges = match list_cluster_member_edges(library, cluster_item_id, shutdown).await {
        Ok(e) => e,
        Err(SyncError::Connect(err)) if err.code == connectrpc::ErrorCode::NotFound => {
            return Ok(());
        }
        Err(err) => return Err(err),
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
        let (res, rtt, _) = retry_apply_with_rtt(
            "delete_cluster.apply",
            library,
            &cmd,
            None,
            &muts,
            shutdown,
            is_transient_cutover_error,
        )
        .await?;
        if !res.receipt.applied || !res.receipt.durable {
            return Err(SyncError::Connect(ConnectError::internal(
                "Lane 2 cluster delete Apply failed",
            )));
        }
        pacer.pace_after_apply(rtt, shutdown).await?;
    }
    Ok(())
}

fn build_cluster_properties(cluster: &StoredCluster) -> Result<ItemProperties, ConnectError> {
    let ext = ExternalId {
        namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
        value: cluster.cluster_key.clone(),
    };
    let mut props = ItemProperties::new();
    props.insert(EXTERNAL_ID_PROPERTY.into(), ext.key()?.into());
    props.insert(SIM_TIER.into(), cluster.tier.as_str().into());
    props.insert(SIM_MEDIA_KIND.into(), cluster.media_kind.as_str().into());
    props.insert(SIM_CLUSTER_KEY.into(), cluster.cluster_key.clone().into());
    props.insert(SIM_CLUSTER_NUM.into(), cluster.cluster_num.into());
    props.insert(
        SIM_MEMBER_COUNT.into(),
        (cluster.members.len() as i64).into(),
    );
    props.insert(
        SIM_RECLAIMABLE_BYTES.into(),
        (cluster.reclaimable_bytes.min(i64::MAX as u64) as i64).into(),
    );
    props.insert(SIM_SAVINGS_BAND.into(), cluster.savings_band.clone().into());
    props.insert(SIM_ALGO_VERSION.into(), ALGO_VERSION.into());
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
    props.insert(SIM_CLUSTER_KEY.into(), cluster.cluster_key.clone().into());
    props.insert(SIM_RANK.into(), member.rank.into());
    props.insert(SIM_SORT_ORDINAL.into(), member.sort_ordinal.into());
    props.insert(SIM_CLARITY_SCORE.into(), member.clarity_score.into());
    props.insert(
        SIM_CLARITY_GRADE.into(),
        member.clarity_grade.clone().into(),
    );
    props.insert(
        SIM_EFFECTIVE_RESOLUTION.into(),
        member.effective_resolution.into(),
    );
    props.insert(SIM_SIMILARITY_BPS.into(), member.similarity_bps.into());
    props.insert(SIM_MEDIA_KIND.into(), cluster.media_kind.as_str().into());
    if let Some(ov) = member.overlap_ms {
        props.insert(SIM_OVERLAP_MS.into(), ov.into());
    }
    if let Some(ref note) = member.match_note {
        props.insert(SIM_MATCH_NOTE.into(), note.clone().into());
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
