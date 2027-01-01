//! App-level scoped query, Work aggregation, Similar 4-level hierarchy, persistent
//! random ordering, incremental change-log projections, bounded version-bound compact
//! index caching (>200k scale), and keyset pagination engine.

pub mod batch;
pub mod cursor;
pub mod random;
pub mod similar;
pub mod works;

pub use cursor::{
    CursorSortKey, PageDirection, SortAtom, VIEW_CURSOR_VERSION, ViewAnchor, ViewCursor,
    canonicalize_scope, cursor_binding_digest, scope_binding_digest,
};
pub use random::{
    canonical_random_key, canonical_random_key_hex, compare_random_siblings, generate_random_seed,
};
pub use similar::{
    ResolvedSimilarClusterMembers, SimilarClusterInfo, SimilarMemberRow, SimilarWorkBinding,
    resolve_similar_cluster_members_at_version,
};
pub use works::{
    AggregatedWork, AggregatedWorkMember, ResolvedWorkMembers, WorkRepresentation,
    is_work_auxiliary_role, is_work_non_content_role, order_work_artifacts,
    resolve_work_members_at_version, select_primary_work_member, work_member_sort_key,
    work_representation_rank,
};

use super::{DEFAULT_PAGE_SIZE, FieldRegistry, ViewSource, ViewSpec};
use crate::library::{
    ItemChangeSummary, ItemQueryScope, ItemReadVersion, ItemSpaceKey, ItemVersion, Library,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
};
use weft_core::ConnectError;

const MAX_APP_PAGE_LIMIT: u32 = 128;
const MAX_VIEW_INDEX_CACHE_ENTRIES: usize = 32;
/// Default total-row budget across all resident compact sorted view indices.
/// Sized >= 2,000,000 rows so large views (>200k rows) stay indexed without per-page rescans.
pub const DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS: usize = 2_000_000;

const MAX_WORK_PROJECTIONS: usize = 8;
const MAX_SIMILAR_PROJECTIONS: usize = 4;
const MAX_INCREMENTAL_SUMMARY_PAGES: usize = 16;
const MAX_INCREMENTAL_TOUCHED_ITEMS: usize = 4_096;

/// Read-only diagnostics for `AppViewEngine`'s bounded version-bound index cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewIndexCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
    pub evictions: u64,
    pub total_rows: usize,
    pub max_total_rows: usize,
}

/// Read-only diagnostics for `AppViewEngine`'s incremental change-log fact projections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewProjectionStats {
    /// Total full cold projection builds (cold start, epoch change, overflow, or scope boundary change).
    pub full_builds: u64,
    /// Total incremental delta updates applied via the change log without a full rescan.
    pub incremental_updates: u64,
    /// Total projection reuses at the exact same `(epoch, change_head, applied_version)` (e.g. re-seed or sibling view).
    pub projection_reuses: u64,
    /// Cumulative number of Works or Similar clusters recomputed across all incremental updates.
    pub incremental_entities_updated: u64,
    /// Number of Works or Similar clusters recomputed in the most recent incremental update.
    pub last_incremental_entities_updated: u64,
    /// Number of resident Work projections.
    pub work_projections: usize,
    /// Number of resident Similar projections.
    pub similar_projections: usize,
}

/// Request parameters for executing one page of a `trove:view` app query.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewQueryRequest {
    /// Authorized graph visibility scope (defaults to `ItemQueryScope::All`).
    #[serde(default = "default_query_scope")]
    pub scope: ItemQueryScope,
    /// Keyset cursor from a previous `ViewQueryPage` (`next_cursor` or `prev_cursor`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Optional anchor for viewport relocation after cursor invalidation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ViewAnchor>,
    /// Optional pinned read version (when `Some`, fails with `Aborted` if library changed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_read_version: Option<ItemReadVersion>,
    /// Page window size (`1..=128`, defaults to `DEFAULT_PAGE_SIZE = 64`).
    #[serde(default = "default_page_limit")]
    pub limit: u32,
}

fn default_query_scope() -> ItemQueryScope {
    ItemQueryScope::All
}

fn default_page_limit() -> u32 {
    DEFAULT_PAGE_SIZE
}

impl Default for ViewQueryRequest {
    fn default() -> Self {
        Self {
            scope: ItemQueryScope::All,
            cursor: None,
            anchor: None,
            expected_read_version: None,
            limit: DEFAULT_PAGE_SIZE,
        }
    }
}

/// Section header emitted for grouped rows on a `ViewQueryPage`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewSectionHeader {
    pub level: usize,
    pub group_field: String,
    pub group_key: String,
    pub label: String,
    /// Full stable group-key path from root (`level = 0`) down to this section.
    pub path: Vec<String>,
    /// True when this section already opened on an earlier page so clients stitch
    /// adjacent pages without rendering a duplicate header.
    pub continued_from_previous: bool,
    /// Total visible leaf rows belonging to this section at this snapshot.
    pub total_items: u64,
}

/// Typed row payload emitted by `AppViewEngine`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ViewRowPayload {
    Work(Box<AggregatedWork>),
    SimilarMember(Box<SimilarMemberRow>),
}

/// One ordered leaf row in a `ViewQueryPage`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewResultRow {
    pub row_id: String,
    pub group_path: Vec<String>,
    pub sort_keys: Vec<CursorSortKey>,
    pub payload: ViewRowPayload,
}

/// One bounded, snapshot-consistent page of grouped and sorted app view rows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewQueryPage {
    pub read_version: ItemReadVersion,
    pub query_digest: String,
    pub seed_digest: String,
    pub sections: Vec<ViewSectionHeader>,
    pub rows: Vec<ViewResultRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_cursor: Option<String>,
    pub has_more: bool,
    pub has_previous: bool,
    pub total_rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_index: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_exact: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct GroupSegment {
    pub group_field: String,
    pub group_key: String,
    pub label: String,
}

#[derive(Clone, Debug)]
pub(crate) enum IndexedRowTarget {
    Work,
    SimilarMember {
        cluster_id: String,
        file_id: String,
        edge_id: String,
        clarity_rank: i64,
        valid_member_count: u64,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct IndexedRow {
    pub row_id: String,
    pub target: IndexedRowTarget,
    pub group_segments: Vec<GroupSegment>,
    pub sort_keys: Vec<CursorSortKey>,
}

#[derive(Clone, Debug)]
enum CompactRowTarget {
    Work,
    SimilarMember {
        cluster_id: Box<str>,
        file_id: Box<str>,
        edge_id: Box<str>,
        clarity_rank: i64,
        valid_member_count: u64,
    },
}

#[derive(Clone, Debug)]
struct CompactIndexedRow {
    row_id: Box<str>,
    target: CompactRowTarget,
    group_path_idx: u32,
    sort_keys: Box<[CursorSortKey]>,
}

impl CompactIndexedRow {
    fn to_indexed_row(&self, group_paths: &[Vec<GroupSegment>]) -> IndexedRow {
        let target = match &self.target {
            CompactRowTarget::Work => IndexedRowTarget::Work,
            CompactRowTarget::SimilarMember {
                cluster_id,
                file_id,
                edge_id,
                clarity_rank,
                valid_member_count,
            } => IndexedRowTarget::SimilarMember {
                cluster_id: cluster_id.to_string(),
                file_id: file_id.to_string(),
                edge_id: edge_id.to_string(),
                clarity_rank: *clarity_rank,
                valid_member_count: *valid_member_count,
            },
        };
        IndexedRow {
            row_id: self.row_id.to_string(),
            target,
            group_segments: group_paths
                .get(self.group_path_idx as usize)
                .cloned()
                .unwrap_or_default(),
            sort_keys: self.sort_keys.to_vec(),
        }
    }
}

#[derive(Clone, Debug)]
struct CachedViewIndex {
    /// Exact snapshot count. A shorter rows vector holds only complete leading days.
    total_rows: u64,
    rows: Vec<CompactIndexedRow>,
    /// Deduplicated table of distinct group-segment paths referenced by `group_path_idx`.
    group_paths: Vec<Vec<GroupSegment>>,
    section_counts: BTreeMap<Vec<String>, u64>,
}

impl CachedViewIndex {
    fn from_rows(rows: Vec<IndexedRow>) -> Self {
        let mut group_paths: Vec<Vec<GroupSegment>> = Vec::new();
        let mut group_intern: HashMap<Vec<GroupSegment>, u32> = HashMap::new();
        let mut compact: Vec<CompactIndexedRow> = Vec::with_capacity(rows.len());

        for row in rows {
            let group_path_idx = if let Some(&idx) = group_intern.get(&row.group_segments) {
                idx
            } else {
                let idx = group_paths.len() as u32;
                group_intern.insert(row.group_segments.clone(), idx);
                group_paths.push(row.group_segments);
                idx
            };
            let target = match row.target {
                IndexedRowTarget::Work => CompactRowTarget::Work,
                IndexedRowTarget::SimilarMember {
                    cluster_id,
                    file_id,
                    edge_id,
                    clarity_rank,
                    valid_member_count,
                } => CompactRowTarget::SimilarMember {
                    cluster_id: cluster_id.into_boxed_str(),
                    file_id: file_id.into_boxed_str(),
                    edge_id: edge_id.into_boxed_str(),
                    clarity_rank,
                    valid_member_count,
                },
            };
            compact.push(CompactIndexedRow {
                row_id: row.row_id.into_boxed_str(),
                target,
                group_path_idx,
                sort_keys: row.sort_keys.into_boxed_slice(),
            });
        }

        compact.sort_by(|a, b| {
            a.sort_keys
                .cmp(&b.sort_keys)
                .then_with(|| a.row_id.cmp(&b.row_id))
        });

        let mut section_counts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
        for row in &compact {
            let segs = &group_paths[row.group_path_idx as usize];
            if segs.is_empty() {
                continue;
            }
            let mut prefix = Vec::with_capacity(segs.len());
            for seg in segs {
                prefix.push(seg.group_key.clone());
                *section_counts.entry(prefix.clone()).or_insert(0) += 1;
            }
        }
        Self {
            total_rows: compact.len() as u64,
            rows: compact,
            group_paths,
            section_counts,
        }
    }

    fn complete(&self) -> bool {
        self.total_rows == self.rows.len() as u64
    }

    fn covers(&self, window: &SelectedPageWindow) -> bool {
        self.complete() || (window.end < self.rows.len() && window.anchor_exact != Some(false))
    }

    fn group_segments(&self, row: &CompactIndexedRow) -> &[GroupSegment] {
        self.group_paths
            .get(row.group_path_idx as usize)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ViewIndexCacheKey {
    space: ItemSpaceKey,
    epoch: String,
    change_head: u64,
    applied_version: Vec<(u64, u32)>,
    query_digest: String,
    seed_digest: String,
}

fn canonical_applied_version_key(version: &ItemVersion) -> Vec<(u64, u32)> {
    let mut pairs: Vec<(u64, u32)> = version.iter().map(|pv| (pv.peer_id, pv.counter)).collect();
    pairs.sort_unstable();
    pairs
}

struct CachedIndexEntry {
    index: Arc<CachedViewIndex>,
    last_used: u64,
}

struct ViewIndexCacheInner {
    entries: BTreeMap<ViewIndexCacheKey, CachedIndexEntry>,
    clock: u64,
    total_rows: usize,
    max_entries: usize,
    max_total_rows: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

#[derive(Clone)]
struct SharedViewIndexCache(Arc<Mutex<ViewIndexCacheInner>>);

impl SharedViewIndexCache {
    fn new(max_entries: usize, max_total_rows: usize) -> Self {
        Self(Arc::new(Mutex::new(ViewIndexCacheInner {
            entries: BTreeMap::new(),
            clock: 0,
            total_rows: 0,
            max_entries: max_entries.max(1),
            max_total_rows: max_total_rows.max(1),
            hits: 0,
            misses: 0,
            evictions: 0,
        })))
    }

    fn get(&self, key: &ViewIndexCacheKey) -> Option<Arc<CachedViewIndex>> {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        inner.clock = inner.clock.wrapping_add(1);
        let tick = inner.clock;
        if let Some(entry) = inner.entries.get_mut(key) {
            entry.last_used = tick;
            let index = Arc::clone(&entry.index);
            inner.hits += 1;
            return Some(index);
        }
        inner.misses += 1;
        None
    }

    fn insert(&self, key: ViewIndexCacheKey, index: Arc<CachedViewIndex>) {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let row_count = index.rows.len();
        if !index.complete()
            && inner
                .entries
                .get(&key)
                .is_some_and(|entry| entry.index.complete())
        {
            return;
        }

        // Immediately evict obsolete snapshot versions for this same space so memory
        // never lingers after the library advances.
        let stale_keys: Vec<ViewIndexCacheKey> = inner
            .entries
            .keys()
            .filter(|k| {
                k.space == key.space
                    && (k.epoch != key.epoch
                        || k.change_head < key.change_head
                        || (k.change_head == key.change_head
                            && k.applied_version != key.applied_version))
            })
            .cloned()
            .collect();
        for stale_key in stale_keys {
            if let Some(removed) = inner.entries.remove(&stale_key) {
                inner.total_rows = inner.total_rows.saturating_sub(removed.index.rows.len());
                inner.evictions += 1;
            }
        }

        if row_count > inner.max_total_rows {
            return;
        }

        if let Some(prev) = inner.entries.remove(&key) {
            inner.total_rows = inner.total_rows.saturating_sub(prev.index.rows.len());
        }

        while !inner.entries.is_empty()
            && (inner.entries.len() >= inner.max_entries
                || inner.total_rows + row_count > inner.max_total_rows)
        {
            let Some(lru_key) = inner
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(removed) = inner.entries.remove(&lru_key) {
                inner.total_rows = inner.total_rows.saturating_sub(removed.index.rows.len());
                inner.evictions += 1;
            }
        }

        inner.clock = inner.clock.wrapping_add(1);
        let tick = inner.clock;
        inner.entries.insert(
            key,
            CachedIndexEntry {
                index,
                last_used: tick,
            },
        );
        inner.total_rows += row_count;
    }

    fn stats(&self) -> ViewIndexCacheStats {
        let inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        ViewIndexCacheStats {
            hits: inner.hits,
            misses: inner.misses,
            entries: inner.entries.len(),
            evictions: inner.evictions,
            total_rows: inner.total_rows,
            max_total_rows: inner.max_total_rows,
        }
    }
}

// ============================================================================
// Incremental Projection Cache (shared per Client/Owner session)
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct WorkProjectionKey {
    space: ItemSpaceKey,
    scope_digest: String,
    sql_filter_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SimilarProjectionKey {
    space: ItemSpaceKey,
    scope_digest: String,
}

struct ProjectionCacheInner {
    #[cfg(not(target_arch = "wasm32"))]
    recent: Option<Arc<works::recent::RecentFacts>>,
    work_projections: BTreeMap<WorkProjectionKey, works::WorkProjectionState>,
    similar_projections: BTreeMap<SimilarProjectionKey, similar::SimilarProjectionState>,
    clock: u64,
    stats: ViewProjectionStats,
}

#[derive(Clone)]
struct SharedViewProjectionCache(Arc<Mutex<ProjectionCacheInner>>);

impl SharedViewProjectionCache {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(ProjectionCacheInner {
            #[cfg(not(target_arch = "wasm32"))]
            recent: None,
            work_projections: BTreeMap::new(),
            similar_projections: BTreeMap::new(),
            clock: 0,
            stats: ViewProjectionStats::default(),
        })))
    }

    fn stats(&self) -> ViewProjectionStats {
        let inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        ViewProjectionStats {
            work_projections: inner.work_projections.len(),
            similar_projections: inner.similar_projections.len(),
            ..inner.stats
        }
    }

    fn record_full_build(&self) {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        inner.stats.full_builds += 1;
    }

    fn record_reuse(&self) {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        inner.stats.projection_reuses += 1;
    }

    fn insert_work_projection(
        &self,
        key: WorkProjectionKey,
        mut state: works::WorkProjectionState,
    ) {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        inner.clock = inner.clock.wrapping_add(1);
        state.last_used = inner.clock;
        inner.work_projections.insert(key, state);
        while inner.work_projections.len() > MAX_WORK_PROJECTIONS {
            let Some(lru) = inner
                .work_projections
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            inner.work_projections.remove(&lru);
        }
    }

    fn insert_similar_projection(
        &self,
        key: SimilarProjectionKey,
        mut state: similar::SimilarProjectionState,
    ) {
        let mut inner = self.0.lock().unwrap_or_else(|e| e.into_inner());
        inner.clock = inner.clock.wrapping_add(1);
        state.last_used = inner.clock;
        inner.similar_projections.insert(key, state);
        while inner.similar_projections.len() > MAX_SIMILAR_PROJECTIONS {
            let Some(lru) = inner
                .similar_projections
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            inner.similar_projections.remove(&lru);
        }
    }
}

fn scope_touched_by_change(scope: &ItemQueryScope, summary: &ItemChangeSummary) -> bool {
    match scope {
        ItemQueryScope::All => false,
        ItemQueryScope::Roots { relation } => {
            summary.relations.contains(relation) || summary.lifecycle_membership
        }
        ItemQueryScope::Children { parent, relation }
        | ItemQueryScope::Parents {
            child: parent,
            relation,
        } => {
            summary.relations.contains(relation)
                || summary.touched_item_ids.contains(parent)
                || summary.edge_endpoint_ids.contains(parent)
        }
        ItemQueryScope::Reachable { root, relation, .. } => {
            summary.relations.contains(relation)
                || summary.lifecycle_membership
                || summary.touched_item_ids.contains(root)
                || summary.edge_endpoint_ids.contains(root)
        }
    }
}

enum PostWorkDelta {
    Ready(Vec<Arc<works::ProjectedWorkFact>>),
    NeedLayers(works::WorkProjectionLayers, Vec<String>),
    RetryLayersChanged,
    Fallthrough,
}

/// Short-lived execution handle borrowing a `Library`.
/// Shares both a bounded, version-bound compact LRU index cache (>200k scale) and an
/// incremental change-log fact projection cache through the underlying `Client` so
/// repeated pagination, re-seeding, and post-write refreshes avoid full library rescans.
pub struct AppViewEngine<'a> {
    library: &'a Library,
    cache: SharedViewIndexCache,
    projections: SharedViewProjectionCache,
}

impl<'a> AppViewEngine<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        let cache = library.client.session_state(|| {
            SharedViewIndexCache::new(
                MAX_VIEW_INDEX_CACHE_ENTRIES,
                DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS,
            )
        });
        let projections = library.client.session_state(SharedViewProjectionCache::new);
        Self {
            library,
            cache,
            projections,
        }
    }

    /// Read-only diagnostics for the bounded version-bound compact index cache.
    pub fn cache_stats(&self) -> ViewIndexCacheStats {
        self.cache.stats()
    }

    /// Read-only diagnostics for incremental change-log fact projection maintenance.
    pub fn projection_stats(&self) -> ViewProjectionStats {
        self.projections.stats()
    }

    /// Execute one bounded page for an in-memory validated `ViewSpec`.
    pub async fn query_spec(
        &self,
        spec: &ViewSpec,
        request: ViewQueryRequest,
    ) -> Result<ViewQueryPage, ConnectError> {
        self.query_spec_with_display_fields(spec, request, &[])
            .await
    }

    /// Execute one bounded page for an in-memory validated `ViewSpec` with optional
    /// additional display field keys to hydrate alongside `spec.presentation`.
    pub async fn query_spec_with_display_fields(
        &self,
        spec: &ViewSpec,
        request: ViewQueryRequest,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        spec.validate()?;
        if !(1..=MAX_APP_PAGE_LIMIT).contains(&request.limit) {
            return Err(ConnectError::invalid_argument(format!(
                "view query limit must be in 1..={MAX_APP_PAGE_LIMIT}"
            )));
        }
        if request.cursor.is_some() && request.anchor.is_some() {
            return Err(ConnectError::invalid_argument(
                "specify either cursor or anchor, not both",
            ));
        }
        let registry = FieldRegistry::builtin();
        for field in extra_display_fields {
            if registry.get(spec.source.kind(), field).is_none() {
                return Err(ConnectError::invalid_argument(format!(
                    "display field `{field}` is not registered for source `{:?}`",
                    spec.source.kind()
                )));
            }
        }

        let canonical_scope = cursor::canonicalize_scope(&request.scope)?;
        let space = self.library.space();

        let state = self.library.state().await?;
        let read_version = ItemReadVersion::from(&state);
        if let Some(expected) = &request.expected_read_version
            && *expected != read_version
        {
            return Err(ConnectError::aborted(
                "library version changed before view query",
            ));
        }

        let structural_query_digest = spec.query.query_digest(&spec.source)?;
        let scope_digest = cursor::scope_binding_digest(&space, &canonical_scope)?;
        let query_digest = cursor::cursor_binding_digest(&structural_query_digest, &scope_digest);
        let seed_digest = spec.query.seed_digest()?;
        let applied_key = canonical_applied_version_key(&state.applied_version);

        let decoded_cursor = match &request.cursor {
            Some(token) => {
                let parsed = ViewCursor::decode(token)?;
                parsed.validate_against(
                    &query_digest,
                    &scope_digest,
                    &seed_digest,
                    &read_version,
                )?;
                Some(parsed)
            }
            None => None,
        };

        let cache_key = ViewIndexCacheKey {
            space: space.clone(),
            epoch: read_version.epoch.clone(),
            change_head: read_version.change_head,
            applied_version: applied_key.clone(),
            query_digest: query_digest.clone(),
            seed_digest: seed_digest.clone(),
        };

        // Phase 1: Retrieve cached version-bound sorted index, or build/incrementally refresh it
        // from our versioned fact projection before full page hydration.
        let select = |index: &CachedViewIndex| {
            select_page_window(
                index,
                &read_version,
                &query_digest,
                &scope_digest,
                &seed_digest,
                decoded_cursor.as_ref(),
                request.anchor.as_ref(),
                request.limit as usize,
            )
        };
        let cached = self.cache.get(&cache_key);
        let (index, window) = if let Some(index) = &cached
            && let window = select(index)?
            && index.covers(&window)
        {
            (Arc::clone(index), window)
        } else {
            let first_page =
                (cached.is_none() && decoded_cursor.is_none() && request.anchor.is_none())
                    .then_some(request.limit as usize);
            let built = self
                .build_index(
                    spec,
                    &cache_key,
                    &canonical_scope,
                    &scope_digest,
                    &read_version,
                    first_page,
                )
                .await?;

            let mid_state = self.library.state().await?;
            let mid_version = ItemReadVersion::from(&mid_state);
            if mid_version != read_version || mid_state.applied_version != state.applied_version {
                return Err(ConnectError::aborted(
                    "library version changed during view query",
                ));
            }

            let built = Arc::new(built);
            let window = select(&built)?;
            self.cache.insert(cache_key, Arc::clone(&built));
            (built, window)
        };

        let selected_rows: Vec<IndexedRow> = index.rows[window.start..window.end]
            .iter()
            .map(|r| r.to_indexed_row(&index.group_paths))
            .collect();

        // Phase 2: Hydrate ONLY the selected `<= limit` page rows!
        let hydrated_rows = match &spec.source {
            ViewSource::Works => {
                works::hydrate_works_page(
                    self.library,
                    &spec.query,
                    &spec.presentation,
                    extra_display_fields,
                    &canonical_scope,
                    &selected_rows,
                    &read_version,
                )
                .await?
            }
            ViewSource::Similar => {
                similar::hydrate_similar_page(
                    self.library,
                    &spec.query,
                    &canonical_scope,
                    &selected_rows,
                    &read_version,
                )
                .await?
            }
            other => {
                return Err(ConnectError::unimplemented(format!(
                    "app view engine does not execute source `{:?}` directly",
                    other.kind()
                )));
            }
        };

        // Confirm snapshot consistency after all batched reads.
        let after_state = self.library.state().await?;
        let after_version = ItemReadVersion::from(&after_state);
        if after_version != read_version || after_state.applied_version != state.applied_version {
            return Err(ConnectError::aborted(
                "library version changed during view query",
            ));
        }

        Ok(ViewQueryPage {
            read_version,
            query_digest,
            seed_digest,
            sections: window.sections,
            rows: hydrated_rows,
            next_cursor: window.next_cursor,
            prev_cursor: window.prev_cursor,
            has_more: window.has_more,
            has_previous: window.has_previous,
            total_rows: index.total_rows,
            anchor_index: window.anchor_index,
            anchor_exact: window.anchor_exact,
        })
    }

    /// Load a persisted `trove:view` by Item ID and execute one page of its app query.
    pub async fn query_view(
        &self,
        item_id: String,
        request: ViewQueryRequest,
    ) -> Result<ViewQueryPage, ConnectError> {
        let record = self.library.view_store().get(item_id).await?;
        self.query_spec(&record.spec, request).await
    }

    /// Relocate a viewport around `anchor` after cursor invalidation (e.g. re-randomize,
    /// query edit, or library version change).
    pub async fn locate_anchor(
        &self,
        spec: &ViewSpec,
        scope: ItemQueryScope,
        anchor: ViewAnchor,
        limit: u32,
    ) -> Result<ViewQueryPage, ConnectError> {
        self.locate_anchor_with_display_fields(spec, scope, anchor, limit, &[])
            .await
    }

    /// Relocate a viewport around `anchor` with optional extra display fields.
    pub async fn locate_anchor_with_display_fields(
        &self,
        spec: &ViewSpec,
        scope: ItemQueryScope,
        anchor: ViewAnchor,
        limit: u32,
        extra_display_fields: &[String],
    ) -> Result<ViewQueryPage, ConnectError> {
        self.query_spec_with_display_fields(
            spec,
            ViewQueryRequest {
                scope,
                cursor: None,
                anchor: Some(anchor),
                expected_read_version: None,
                limit,
            },
            extra_display_fields,
        )
        .await
    }

    /// Resolve the complete ordered visible media member sequence for one Work within `scope`,
    /// using the unified canonical member ordering and representation selection contract.
    pub async fn resolve_work_members(
        &self,
        work_id: &str,
        scope: &ItemQueryScope,
        expected_read_version: Option<&ItemReadVersion>,
        group_tz: Option<&str>,
    ) -> Result<ResolvedWorkMembers, ConnectError> {
        let canonical_scope = cursor::canonicalize_scope(scope)?;
        let before = self.library.state().await?;
        let read_version = ItemReadVersion::from(&before);
        if let Some(expected) = expected_read_version
            && *expected != read_version
        {
            return Err(ConnectError::aborted(
                "library version changed before resolving work members",
            ));
        }
        let resolved = works::resolve_work_members_at_version(
            self.library,
            work_id,
            &canonical_scope,
            group_tz,
            &read_version,
        )
        .await?;
        let after = self.library.state().await?;
        if ItemReadVersion::from(&after) != read_version
            || after.applied_version != before.applied_version
        {
            return Err(ConnectError::aborted(
                "library version changed while resolving work members",
            ));
        }
        Ok(resolved)
    }

    /// Resolve the complete ordered visible member sequence for one Similar cluster within `scope`.
    pub async fn resolve_similar_cluster_members(
        &self,
        cluster_id: &str,
        scope: &ItemQueryScope,
        expected_read_version: Option<&ItemReadVersion>,
        group_tz: Option<&str>,
    ) -> Result<ResolvedSimilarClusterMembers, ConnectError> {
        let canonical_scope = cursor::canonicalize_scope(scope)?;
        let before = self.library.state().await?;
        let read_version = ItemReadVersion::from(&before);
        if let Some(expected) = expected_read_version
            && *expected != read_version
        {
            return Err(ConnectError::aborted(
                "library version changed before resolving similar cluster members",
            ));
        }
        let resolved = similar::resolve_similar_cluster_members_at_version(
            self.library,
            cluster_id,
            &canonical_scope,
            group_tz,
            &read_version,
        )
        .await?;
        let after = self.library.state().await?;
        if ItemReadVersion::from(&after) != read_version
            || after.applied_version != before.applied_version
        {
            return Err(ConnectError::aborted(
                "library version changed while resolving similar cluster members",
            ));
        }
        Ok(resolved)
    }

    // ------------------------------------------------------------------------
    // Incremental Work & Similar projection coordination
    // ------------------------------------------------------------------------

    async fn build_index(
        &self,
        spec: &ViewSpec,
        key: &ViewIndexCacheKey,
        scope: &ItemQueryScope,
        scope_digest: &str,
        version: &ItemReadVersion,
        #[cfg_attr(target_arch = "wasm32", allow(unused_variables))] first_page: Option<usize>,
    ) -> Result<CachedViewIndex, ConnectError> {
        let space = &key.space;
        let applied = &key.applied_version;
        let query = &spec.query;
        let rows = match &spec.source {
            ViewSource::Works => {
                #[cfg(not(target_arch = "wasm32"))]
                if *scope == ItemQueryScope::All
                    && *query == super::presets::recent_imports_query()
                    && let Some(index) =
                        works::recent::index(self, query, space, version, applied, first_page)
                            .await?
                {
                    return Ok(index);
                }
                self.index_works_incremental(query, space, scope, scope_digest, version, applied)
                    .await?
            }
            ViewSource::Similar => {
                self.index_similar_incremental(query, space, scope, scope_digest, version, applied)
                    .await?
            }
            other => {
                return Err(ConnectError::unimplemented(format!(
                    "app view engine does not execute source `{:?}` directly",
                    other.kind()
                )));
            }
        };
        Ok(CachedViewIndex::from_rows(rows))
    }

    async fn index_works_incremental(
        &self,
        query: &super::AppViewQuery,
        space: &ItemSpaceKey,
        scope: &ItemQueryScope,
        scope_digest: &str,
        read_version: &ItemReadVersion,
        applied_key: &[(u64, u32)],
    ) -> Result<Vec<IndexedRow>, ConnectError> {
        if self.library.local_owner().is_none() {
            self.projections.record_full_build();
            return works::index_works_direct(self.library, query, scope, read_version).await;
        }

        let sql_filter = query
            .predicate
            .as_ref()
            .and_then(works::PushedWorkPredicate::from_app_predicate);
        let sql_filter_digest = sql_filter.as_ref().map(works::PushedWorkPredicate::digest);
        let needed_layers = works::WorkProjectionLayers::from_query(query);

        let full_key = WorkProjectionKey {
            space: space.clone(),
            scope_digest: scope_digest.to_owned(),
            sql_filter_digest: None,
        };
        let filtered_key = sql_filter_digest.as_ref().map(|d| WorkProjectionKey {
            space: space.clone(),
            scope_digest: scope_digest.to_owned(),
            sql_filter_digest: Some(d.clone()),
        });

        // Pick best matching resident projection (prefer complete space projection over filtered).
        enum WorkProbe {
            ExactMatch {
                key: WorkProjectionKey,
                missing_layers: works::WorkProjectionLayers,
                work_ids_for_backfill: Vec<String>,
                facts: Vec<Arc<works::ProjectedWorkFact>>,
            },
            NeedsDelta {
                key: WorkProjectionKey,
                base_version: ItemReadVersion,
                base_applied_version: Vec<(u64, u32)>,
                sql_filter: Option<works::PushedWorkPredicate>,
            },
            ColdBuild,
        }

        let probe = {
            let mut inner = self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
            inner.clock = inner.clock.wrapping_add(1);
            let tick = inner.clock;

            let chosen_key = if inner.work_projections.get(&full_key).is_some_and(|p| {
                p.read_version.epoch == read_version.epoch
                    && p.read_version.change_head <= read_version.change_head
            }) {
                Some(full_key.clone())
            } else if let Some(ref fkey) = filtered_key
                && inner.work_projections.get(fkey).is_some_and(|p| {
                    p.read_version.epoch == read_version.epoch
                        && p.read_version.change_head <= read_version.change_head
                })
            {
                Some(fkey.clone())
            } else {
                None
            };

            if let Some(key) = chosen_key {
                let proj = inner.work_projections.get_mut(&key).expect("checked key");
                proj.last_used = tick;
                if proj.read_version == *read_version
                    && proj.applied_version.as_slice() == applied_key
                {
                    let missing = proj.layers.missing_for(needed_layers);
                    if missing.any() {
                        WorkProbe::ExactMatch {
                            key,
                            missing_layers: missing,
                            work_ids_for_backfill: proj.works.keys().cloned().collect(),
                            facts: Vec::new(),
                        }
                    } else {
                        WorkProbe::ExactMatch {
                            key,
                            missing_layers: missing,
                            work_ids_for_backfill: Vec::new(),
                            facts: proj.snapshot_facts(),
                        }
                    }
                } else if proj.read_version.change_head < read_version.change_head {
                    WorkProbe::NeedsDelta {
                        key,
                        base_version: proj.read_version.clone(),
                        base_applied_version: proj.applied_version.clone(),
                        sql_filter: proj.sql_filter.clone(),
                    }
                } else {
                    WorkProbe::ColdBuild
                }
            } else {
                WorkProbe::ColdBuild
            }
        };

        match probe {
            WorkProbe::ExactMatch {
                key,
                missing_layers,
                work_ids_for_backfill,
                facts,
            } => {
                if !missing_layers.any() {
                    self.projections.record_reuse();
                    return works::index_works_from_facts(&facts, query);
                }
                let backfill = works::fetch_work_layers_for_ids(
                    self.library,
                    &work_ids_for_backfill,
                    scope,
                    missing_layers,
                    read_version,
                )
                .await?;
                let snapped =
                    self.apply_work_layer_backfill(&key, read_version, applied_key, backfill);
                if let Some(facts) = snapped {
                    self.projections.record_reuse();
                    return works::index_works_from_facts(&facts, query);
                }
            }
            WorkProbe::NeedsDelta {
                key,
                base_version,
                base_applied_version,
                sql_filter: proj_sql_filter,
            } => {
                if let Some(summary) = self
                    .library
                    .change_summary_since(
                        &base_version,
                        read_version,
                        MAX_INCREMENTAL_SUMMARY_PAGES,
                        MAX_INCREMENTAL_TOUCHED_ITEMS,
                    )
                    .await?
                    && !scope_touched_by_change(scope, &summary)
                {
                    let mut all_changed: BTreeSet<String> = summary.touched_item_ids.clone();
                    all_changed.extend(summary.edge_endpoint_ids.iter().cloned());

                    // Bounded retry loop: at most 4 boolean layer flags can monotonically transition
                    // from false -> true at a fixed `base_version`, so 5 attempts guarantee we never
                    // commit a stale-layer delta over a concurrently backfilled projection.
                    for _attempt in 0..5 {
                        let lookup = {
                            let inner =
                                self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
                            inner.work_projections.get(&key).and_then(|proj| {
                                if proj.read_version != base_version
                                    || proj.applied_version != base_applied_version
                                {
                                    return None;
                                }
                                let (affected, member_dirty) =
                                    proj.lookup_affected_works_from_reverse_maps(&all_changed);
                                let mut existing_facts = BTreeMap::new();
                                for wid in &affected {
                                    if let Some(f) = proj.works.get(wid) {
                                        existing_facts.insert(wid.clone(), Arc::clone(f));
                                    }
                                }
                                Some((proj.layers, affected, member_dirty, existing_facts))
                            })
                        };

                        let Some((computed_layers, affected, member_dirty, existing_facts)) =
                            lookup
                        else {
                            break;
                        };

                        let delta = works::compute_work_projection_delta(
                            self.library,
                            scope,
                            &summary,
                            proj_sql_filter.as_ref(),
                            computed_layers,
                            affected,
                            member_dirty,
                            existing_facts,
                            read_version,
                            applied_key.to_vec(),
                        )
                        .await?;

                        // Verify library snapshot did not move before committing delta into projection.
                        let check_state = self.library.state().await?;
                        if ItemReadVersion::from(&check_state) != *read_version
                            || canonical_applied_version_key(&check_state.applied_version)
                                != applied_key
                        {
                            return Err(ConnectError::aborted(
                                "library version changed during incremental view refresh",
                            ));
                        }

                        match self.commit_work_projection_delta(
                            &key,
                            &base_version,
                            &base_applied_version,
                            computed_layers,
                            delta,
                            read_version,
                            applied_key,
                            needed_layers,
                        ) {
                            PostWorkDelta::Ready(facts) => {
                                return works::index_works_from_facts(&facts, query);
                            }
                            PostWorkDelta::NeedLayers(missing, work_ids) => {
                                let backfill = works::fetch_work_layers_for_ids(
                                    self.library,
                                    &work_ids,
                                    scope,
                                    missing,
                                    read_version,
                                )
                                .await?;
                                if let Some(facts) = self.apply_work_layer_backfill(
                                    &key,
                                    read_version,
                                    applied_key,
                                    backfill,
                                ) {
                                    return works::index_works_from_facts(&facts, query);
                                }
                                break;
                            }
                            PostWorkDelta::RetryLayersChanged => continue,
                            PostWorkDelta::Fallthrough => break,
                        }
                    }
                }
            }
            WorkProbe::ColdBuild => {}
        }

        // Cold build (cold start, epoch change, compacted gap, overflow, or scope boundary change).
        let state = works::build_work_projection_cold(
            self.library,
            scope,
            sql_filter,
            needed_layers,
            read_version,
            applied_key.to_vec(),
        )
        .await?;

        let check_state = self.library.state().await?;
        if ItemReadVersion::from(&check_state) != *read_version
            || canonical_applied_version_key(&check_state.applied_version) != applied_key
        {
            return Err(ConnectError::aborted(
                "library version changed during view projection build",
            ));
        }

        let facts = state.snapshot_facts();
        let insert_key = filtered_key.unwrap_or(full_key);
        self.projections.insert_work_projection(insert_key, state);
        self.projections.record_full_build();
        works::index_works_from_facts(&facts, query)
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_work_projection_delta(
        &self,
        key: &WorkProjectionKey,
        base_version: &ItemReadVersion,
        base_applied_version: &[(u64, u32)],
        computed_layers: works::WorkProjectionLayers,
        delta: works::WorkProjectionDelta,
        read_version: &ItemReadVersion,
        applied_key: &[(u64, u32)],
        needed_layers: works::WorkProjectionLayers,
    ) -> PostWorkDelta {
        let mut inner = self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
        let Some(proj) = inner.work_projections.get_mut(key) else {
            return PostWorkDelta::Fallthrough;
        };
        if proj.read_version == *base_version
            && proj.applied_version.as_slice() == base_applied_version
        {
            // Guard against concurrent same-version layer backfills: never commit
            // upserts computed without a layer that `proj.layers` now claims is populated!
            if proj.layers != computed_layers {
                return PostWorkDelta::RetryLayersChanged;
            }
            for wid in &delta.removals {
                proj.remove_work(wid);
            }
            for fact in delta.upserts {
                proj.insert_work(fact);
            }
            proj.read_version = delta.read_version;
            proj.applied_version = delta.applied_version;
            let missing = proj.layers.missing_for(needed_layers);
            let outcome = if missing.any() {
                PostWorkDelta::NeedLayers(missing, proj.works.keys().cloned().collect())
            } else {
                PostWorkDelta::Ready(proj.snapshot_facts())
            };
            inner.stats.incremental_updates += 1;
            inner.stats.incremental_entities_updated += delta.entities_touched;
            inner.stats.last_incremental_entities_updated = delta.entities_touched;
            return outcome;
        }
        if proj.read_version == *read_version && proj.applied_version.as_slice() == applied_key {
            let missing = proj.layers.missing_for(needed_layers);
            return if missing.any() {
                PostWorkDelta::NeedLayers(missing, proj.works.keys().cloned().collect())
            } else {
                PostWorkDelta::Ready(proj.snapshot_facts())
            };
        }
        PostWorkDelta::Fallthrough
    }

    fn apply_work_layer_backfill(
        &self,
        key: &WorkProjectionKey,
        read_version: &ItemReadVersion,
        applied_key: &[(u64, u32)],
        mut backfill: works::WorkLayerBackfill,
    ) -> Option<Vec<Arc<works::ProjectedWorkFact>>> {
        let mut inner = self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
        let proj = inner.work_projections.get_mut(key)?;
        if proj.read_version != *read_version || proj.applied_version.as_slice() != applied_key {
            return None;
        }
        let to_apply = proj.layers.missing_for(backfill.added_layers);
        if !to_apply.any() {
            return Some(proj.snapshot_facts());
        }
        let work_ids: Vec<String> = proj.works.keys().cloned().collect();
        for wid in work_ids {
            let Some(existing) = proj.works.get(&wid) else {
                continue;
            };
            let mut updated = (**existing).clone();
            if to_apply.members
                && let Some(m) = backfill.members.remove(&wid)
            {
                updated.member_summary = m;
            }
            if to_apply.authors
                && let Some((titles, ids)) = backfill.authors.remove(&wid)
            {
                updated.authors = titles;
                updated.author_ids = ids;
            }
            if to_apply.tags
                && let Some((titles, ids)) = backfill.tags.remove(&wid)
            {
                updated.tags = titles;
                updated.tag_ids = ids;
            }
            if to_apply.collection
                && let Some((col, ids)) = backfill.collections.remove(&wid)
            {
                updated.collection = col;
                updated.collection_ids = ids;
            }
            proj.insert_work(updated);
        }
        proj.layers = proj.layers.union(to_apply);
        Some(proj.snapshot_facts())
    }

    async fn index_similar_incremental(
        &self,
        query: &super::AppViewQuery,
        space: &ItemSpaceKey,
        scope: &ItemQueryScope,
        scope_digest: &str,
        read_version: &ItemReadVersion,
        applied_key: &[(u64, u32)],
    ) -> Result<Vec<IndexedRow>, ConnectError> {
        if self.library.local_owner().is_none() {
            self.projections.record_full_build();
            return similar::index_similar_direct(self.library, query, scope, read_version).await;
        }

        let key = SimilarProjectionKey {
            space: space.clone(),
            scope_digest: scope_digest.to_owned(),
        };

        enum SimilarProbe {
            ExactMatch(Vec<Arc<similar::ProjectedSimilarCluster>>),
            NeedsDelta(ItemReadVersion),
            ColdBuild,
        }

        let probe = {
            let mut inner = self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
            inner.clock = inner.clock.wrapping_add(1);
            let tick = inner.clock;
            if let Some(proj) = inner.similar_projections.get_mut(&key) {
                proj.last_used = tick;
                if proj.read_version == *read_version
                    && proj.applied_version.as_slice() == applied_key
                {
                    SimilarProbe::ExactMatch(proj.snapshot_clusters())
                } else if proj.read_version.epoch == read_version.epoch
                    && proj.read_version.change_head < read_version.change_head
                {
                    SimilarProbe::NeedsDelta(proj.read_version.clone())
                } else {
                    SimilarProbe::ColdBuild
                }
            } else {
                SimilarProbe::ColdBuild
            }
        };

        match probe {
            SimilarProbe::ExactMatch(clusters) => {
                self.projections.record_reuse();
                return similar::index_similar_from_clusters(&clusters, query);
            }
            SimilarProbe::NeedsDelta(base_version) => {
                if let Some(summary) = self
                    .library
                    .change_summary_since(
                        &base_version,
                        read_version,
                        MAX_INCREMENTAL_SUMMARY_PAGES,
                        MAX_INCREMENTAL_TOUCHED_ITEMS,
                    )
                    .await?
                    && !scope_touched_by_change(scope, &summary)
                {
                    let mut all_changed: BTreeSet<String> = summary.touched_item_ids.clone();
                    all_changed.extend(summary.edge_endpoint_ids.iter().cloned());

                    let affected_from_maps = {
                        let inner = self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
                        inner.similar_projections.get(&key).and_then(|proj| {
                            if proj.read_version != base_version {
                                return None;
                            }
                            Some(proj.lookup_affected_clusters_from_reverse_maps(&all_changed))
                        })
                    };

                    if let Some(affected) = affected_from_maps {
                        let delta = similar::compute_similar_projection_delta(
                            self.library,
                            scope,
                            &summary,
                            affected,
                            read_version,
                            applied_key.to_vec(),
                        )
                        .await?;

                        let check_state = self.library.state().await?;
                        if ItemReadVersion::from(&check_state) != *read_version
                            || canonical_applied_version_key(&check_state.applied_version)
                                != applied_key
                        {
                            return Err(ConnectError::aborted(
                                "library version changed during incremental similar refresh",
                            ));
                        }

                        let maybe_clusters = {
                            let mut inner =
                                self.projections.0.lock().unwrap_or_else(|e| e.into_inner());
                            let mut out = None;
                            if let Some(proj) = inner.similar_projections.get_mut(&key) {
                                if proj.read_version == base_version {
                                    for cid in &delta.removals {
                                        proj.remove_cluster(cid);
                                    }
                                    for cluster in delta.upserts {
                                        proj.insert_cluster(cluster);
                                    }
                                    proj.read_version = delta.read_version;
                                    proj.applied_version = delta.applied_version;
                                    out = Some(proj.snapshot_clusters());
                                    inner.stats.incremental_updates += 1;
                                    inner.stats.incremental_entities_updated +=
                                        delta.entities_touched;
                                    inner.stats.last_incremental_entities_updated =
                                        delta.entities_touched;
                                } else if proj.read_version == *read_version
                                    && proj.applied_version.as_slice() == applied_key
                                {
                                    out = Some(proj.snapshot_clusters());
                                }
                            }
                            out
                        };

                        if let Some(clusters) = maybe_clusters {
                            return similar::index_similar_from_clusters(&clusters, query);
                        }
                    }
                }
            }
            SimilarProbe::ColdBuild => {}
        }

        // Cold build fallback.
        let state = similar::build_similar_projection_cold(
            self.library,
            scope,
            read_version,
            applied_key.to_vec(),
        )
        .await?;

        let check_state = self.library.state().await?;
        if ItemReadVersion::from(&check_state) != *read_version
            || canonical_applied_version_key(&check_state.applied_version) != applied_key
        {
            return Err(ConnectError::aborted(
                "library version changed during similar projection build",
            ));
        }

        let clusters = state.snapshot_clusters();
        self.projections.insert_similar_projection(key, state);
        self.projections.record_full_build();
        similar::index_similar_from_clusters(&clusters, query)
    }
}

struct SelectedPageWindow {
    start: usize,
    end: usize,
    sections: Vec<ViewSectionHeader>,
    next_cursor: Option<String>,
    prev_cursor: Option<String>,
    has_more: bool,
    has_previous: bool,
    anchor_index: Option<usize>,
    anchor_exact: Option<bool>,
}

#[allow(clippy::too_many_arguments)]
fn select_page_window(
    index: &CachedViewIndex,
    read_version: &ItemReadVersion,
    query_digest: &str,
    scope_digest: &str,
    seed_digest: &str,
    cursor: Option<&ViewCursor>,
    anchor: Option<&ViewAnchor>,
    limit: usize,
) -> Result<SelectedPageWindow, ConnectError> {
    let rows = &index.rows;
    let (start, end, anchor_index, anchor_exact) = if let Some(cur) = cursor {
        match cur.direction {
            PageDirection::Forward => {
                let start = rows.partition_point(|row| {
                    (row.sort_keys.as_ref(), row.row_id.as_ref())
                        <= (cur.last_level_keys.as_slice(), cur.anchor_id.as_str())
                });
                let end = (start + limit).min(rows.len());
                (start, end, None, None)
            }
            PageDirection::Backward => {
                let end = rows.partition_point(|row| {
                    (row.sort_keys.as_ref(), row.row_id.as_ref())
                        < (cur.last_level_keys.as_slice(), cur.anchor_id.as_str())
                });
                let start = end.saturating_sub(limit);
                (start, end, None, None)
            }
        }
    } else if let Some(anc) = anchor {
        if rows.is_empty() {
            (0, 0, None, Some(false))
        } else if let Some(pos) = rows
            .iter()
            .position(|row| row.row_id.as_ref() == anc.row_id.as_str())
        {
            let start = (pos / limit) * limit;
            let end = (start + limit).min(rows.len());
            (start, end, Some(pos - start), Some(true))
        } else {
            let pos = if let Some(last_keys) = &anc.last_known_keys {
                let idx = rows.partition_point(|row| row.sort_keys.as_ref() < last_keys.as_slice());
                idx.min(rows.len() - 1)
            } else {
                0
            };
            let start = (pos / limit) * limit;
            let end = (start + limit).min(rows.len());
            (start, end, Some(pos - start), Some(false))
        }
    } else {
        (0, limit.min(rows.len()), None, None)
    };

    let prev_row_path: Option<Vec<String>> = if start > 0 {
        Some(
            index
                .group_segments(&rows[start - 1])
                .iter()
                .map(|s| s.group_key.clone())
                .collect(),
        )
    } else {
        None
    };

    let slice = &rows[start..end];
    let mut sections = Vec::new();
    let mut active_path: Vec<String> = Vec::new();

    for (row_idx, row) in slice.iter().enumerate() {
        let segs = index.group_segments(row);
        for (lvl, seg) in segs.iter().enumerate() {
            let matches_active = active_path.len() > lvl && active_path[lvl] == seg.group_key;
            if !matches_active {
                let prefix: Vec<String> =
                    segs[..=lvl].iter().map(|s| s.group_key.clone()).collect();
                let continued_from_previous = row_idx == 0
                    && prev_row_path
                        .as_ref()
                        .is_some_and(|prev| prev.len() > lvl && prev[..=lvl] == prefix[..]);
                let total_items = index.section_counts.get(&prefix).copied().unwrap_or(0);
                sections.push(ViewSectionHeader {
                    level: lvl,
                    group_field: seg.group_field.clone(),
                    group_key: seg.group_key.clone(),
                    label: seg.label.clone(),
                    path: prefix,
                    continued_from_previous,
                    total_items,
                });
                active_path.truncate(lvl);
                active_path.push(seg.group_key.clone());
            }
        }
    }

    let has_more = end < rows.len();
    let has_previous = start > 0;

    let next_cursor = if has_more && !slice.is_empty() {
        let last = slice.last().expect("nonempty slice");
        Some(
            ViewCursor {
                version: VIEW_CURSOR_VERSION,
                query_digest: query_digest.to_owned(),
                scope_digest: scope_digest.to_owned(),
                read_version: read_version.clone(),
                group_path: index
                    .group_segments(last)
                    .iter()
                    .map(|s| s.group_key.clone())
                    .collect(),
                last_level_keys: last.sort_keys.to_vec(),
                direction: PageDirection::Forward,
                seed_digest: seed_digest.to_owned(),
                anchor_id: last.row_id.to_string(),
            }
            .encode()?,
        )
    } else {
        None
    };

    let prev_cursor = if has_previous && !slice.is_empty() {
        let first = slice.first().expect("nonempty slice");
        Some(
            ViewCursor {
                version: VIEW_CURSOR_VERSION,
                query_digest: query_digest.to_owned(),
                scope_digest: scope_digest.to_owned(),
                read_version: read_version.clone(),
                group_path: index
                    .group_segments(first)
                    .iter()
                    .map(|s| s.group_key.clone())
                    .collect(),
                last_level_keys: first.sort_keys.to_vec(),
                direction: PageDirection::Backward,
                seed_digest: seed_digest.to_owned(),
                anchor_id: first.row_id.to_string(),
            }
            .encode()?,
        )
    } else {
        None
    };

    Ok(SelectedPageWindow {
        start,
        end,
        sections,
        next_cursor,
        prev_cursor,
        has_more,
        has_previous,
        anchor_index,
        anchor_exact,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::views::OrderDirection;

    #[test]
    fn compact_index_cache_retains_over_200k_rows_and_paginates_without_rescan() {
        const ROW_COUNT: usize = 250_000;
        let cache = SharedViewIndexCache::new(
            MAX_VIEW_INDEX_CACHE_ENTRIES,
            DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS,
        );
        assert!(cache.stats().max_total_rows >= 2_000_000);

        let rows: Vec<IndexedRow> = (0..ROW_COUNT)
            .map(|i| {
                let day = format!("2025-{:02}-{:02}", (i % 12) + 1, (i % 28) + 1);
                let row_id = format!("work-{i:06}");
                IndexedRow {
                    row_id: row_id.clone(),
                    target: IndexedRowTarget::Work,
                    group_segments: vec![GroupSegment {
                        group_field: "work.importDay".into(),
                        group_key: day.clone(),
                        label: day.clone(),
                    }],
                    sort_keys: vec![
                        CursorSortKey::text(OrderDirection::Desc, Some(day)),
                        CursorSortKey::desc_int(Some(i as i64)),
                        CursorSortKey::text(OrderDirection::Asc, Some(row_id)),
                    ],
                }
            })
            .collect();

        let index = Arc::new(CachedViewIndex::from_rows(rows));
        // Group paths are interned across all 250,000 rows (<= 12*28 = 336 unique paths, not 250,000!).
        assert!(index.group_paths.len() <= 336);
        assert_eq!(index.rows.len(), ROW_COUNT);

        let key = ViewIndexCacheKey {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "scale-250k".into(),
            },
            epoch: "epoch-1".into(),
            change_head: 1,
            applied_version: vec![(1, 1)],
            query_digest: "qd-250k".into(),
            seed_digest: "sd-none".into(),
        };

        assert!(cache.get(&key).is_none());
        cache.insert(key.clone(), Arc::clone(&index));

        let stats_after_insert = cache.stats();
        assert_eq!(stats_after_insert.entries, 1);
        assert_eq!(stats_after_insert.total_rows, ROW_COUNT);
        assert_eq!(stats_after_insert.misses, 1);

        // Repeated lookups MUST hit the cache with zero misses and paginate accurately!
        let rv = ItemReadVersion {
            epoch: "epoch-1".into(),
            change_head: 1,
        };
        let mut cursor_token: Option<String> = None;
        let mut seen = BTreeSet::new();
        for page_idx in 0..20usize {
            let hit = cache
                .get(&key)
                .expect("250k-row index must remain cached without dropping");
            let parsed_cur = cursor_token
                .as_deref()
                .map(|t| ViewCursor::decode(t).unwrap());
            let win = select_page_window(
                &hit,
                &rv,
                "qd-250k",
                "scope-1",
                "sd-none",
                parsed_cur.as_ref(),
                None,
                64,
            )
            .unwrap();
            assert_eq!(win.end - win.start, 64);
            assert!(win.has_more);
            assert_eq!(win.has_previous, page_idx > 0);
            for r in &hit.rows[win.start..win.end] {
                assert!(seen.insert(r.row_id.to_string()));
            }
            cursor_token = win.next_cursor;
        }
        assert_eq!(seen.len(), 20 * 64);

        // Deep anchor lookup at row 240,000 stays O(N) scan in memory & hits cache cleanly.
        let hit = cache.get(&key).unwrap();
        let deep_target = hit.rows[240_000].row_id.to_string();
        let deep_win = select_page_window(
            &hit,
            &rv,
            "qd-250k",
            "scope-1",
            "sd-none",
            None,
            Some(&ViewAnchor {
                row_id: deep_target.clone(),
                last_known_keys: None,
            }),
            64,
        )
        .unwrap();
        assert_eq!(deep_win.anchor_exact, Some(true));
        let anchor_row = &hit.rows[deep_win.start + deep_win.anchor_index.unwrap()];
        assert_eq!(anchor_row.row_id.as_ref(), deep_target.as_str());

        let final_stats = cache.stats();
        assert_eq!(final_stats.misses, 1);
        assert_eq!(final_stats.hits, 21);
        assert_eq!(final_stats.entries, 1);
        assert_eq!(final_stats.total_rows, ROW_COUNT);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn concurrent_layer_backfill_does_not_corrupt_incremental_work_delta() {
        use super::super::{
            AppPredicate, AppViewQuery, FieldFormat, FieldOp, FieldPredicate, OrderDirection,
            ScopedOrder, VIEW_SPEC_VERSION, ViewFieldDisplay, ViewLayout, ViewPresentation,
            ViewSource, ViewSpec, presets,
        };
        use crate::library::{
            ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef,
            catalog::{
                self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION,
                CONFIRMED_PROPERTY, FILE_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
                facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, TimeField},
                projection::WorkMetadataPatch,
            },
        };
        use weft_core::service::Owner;

        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("concurrent-backfill-delta.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "backfill-race");
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let seed = |title: &str, author: &str, hash_seed: &[u8]| {
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: title.into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: format!("art-{title}"),
                    properties: [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/jpeg".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            1_750_000_000_000i64.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: format!("{title}.jpg"),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: blake3::hash(hash_seed).to_hex().to_string(),
                        size: 2048,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "au".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: author.into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("a".into()),
                    child: ItemRef::Temp("f".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (IS_PREFERRED.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "auw".into(),
                    parent: ItemRef::Temp("au".into()),
                    child: ItemRef::Temp("w".into()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ]
        };

        let r1 = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                seed("Work One", "Author One", b"race-1"),
            )
            .await
            .unwrap();
        let w1 = r1.created_items["w"].clone();
        let _r2 = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                seed("Work Two", "Author Two", b"race-2"),
            )
            .await
            .unwrap();

        // A custom timezone exercises the full member projection without authors.
        let mut recent_spec = presets::app_builtin_views()
            .into_iter()
            .find(|v| v.id == "recent_imports")
            .unwrap()
            .spec;
        recent_spec.query.group_tz = Some("UTC".into());
        let p1 = library
            .view_engine()
            .query_spec(&recent_spec, ViewQueryRequest::default())
            .await
            .unwrap();
        assert_eq!(p1.rows.len(), 2);

        let v1_state = library.state().await.unwrap();
        let v1_rv = ItemReadVersion::from(&v1_state);
        let v1_applied = canonical_applied_version_key(&v1_state.applied_version);
        let scope_digest = scope_binding_digest(&library.space(), &ItemQueryScope::All).unwrap();
        let key = WorkProjectionKey {
            space: library.space(),
            scope_digest,
            sql_filter_digest: None,
        };

        // Capture `v1` layers (`authors == false`) and fetch the `authors` backfill payload at `v1`
        // (simulating Task B reading `v1` before the write).
        let stale_layers = {
            let engine = library.view_engine();
            let inner = engine.projections.0.lock().unwrap();
            let proj = inner.work_projections.get(&key).unwrap();
            assert!(!proj.layers.authors);
            proj.layers
        };
        let work_ids_v1: Vec<String> = {
            let engine = library.view_engine();
            let inner = engine.projections.0.lock().unwrap();
            inner
                .work_projections
                .get(&key)
                .unwrap()
                .works
                .keys()
                .cloned()
                .collect()
        };
        let v1_authors_backfill = works::fetch_work_layers_for_ids(
            &library,
            &work_ids_v1,
            &ItemQueryScope::All,
            works::WorkProjectionLayers {
                members: false,
                authors: true,
                tags: false,
                collection: false,
            },
            &v1_rv,
        )
        .await
        .unwrap();

        // 2. Mutate `w1` -> advances library to `v2`.
        library
            .catalog()
            .patch_work_metadata(&w1, &WorkMetadataPatch::for_stars(5).unwrap(), None, None)
            .await
            .unwrap();
        let v2_state = library.state().await.unwrap();
        let v2_rv = ItemReadVersion::from(&v2_state);
        let v2_applied = canonical_applied_version_key(&v2_state.applied_version);

        // 3. Task A computes an incremental delta from `v1 -> v2` using `stale_layers` (`authors == false`).
        let summary = library
            .change_summary_since(&v1_rv, &v2_rv, 16, 4096)
            .await
            .unwrap()
            .expect("summary");
        let existing_facts: BTreeMap<String, Arc<works::ProjectedWorkFact>> = {
            let engine = library.view_engine();
            let inner = engine.projections.0.lock().unwrap();
            let proj = inner.work_projections.get(&key).unwrap();
            [(w1.clone(), Arc::clone(proj.works.get(&w1).unwrap()))].into()
        };
        let stale_delta = works::compute_work_projection_delta(
            &library,
            &ItemQueryScope::All,
            &summary,
            None,
            stale_layers,
            BTreeSet::from([w1.clone()]),
            BTreeSet::new(),
            existing_facts,
            &v2_rv,
            v2_applied.clone(),
        )
        .await
        .unwrap();
        assert!(
            stale_delta.upserts[0].authors.is_empty(),
            "delta computed with authors=false has empty authors"
        );

        // 4. Task B lands its `v1` authors backfill BEFORE Task A commits!
        let engine = library.view_engine();
        let after_backfill = engine
            .apply_work_layer_backfill(&key, &v1_rv, &v1_applied, v1_authors_backfill)
            .expect("v1 backfill must apply cleanly");
        assert!(after_backfill.iter().all(|f| !f.authors.is_empty()));

        // 5. Task A attempts to commit `stale_delta` -> MUST be rejected with `RetryLayersChanged`
        //    and MUST NOT overwrite `w1.authors` with an empty list!
        let outcome = engine.commit_work_projection_delta(
            &key,
            &v1_rv,
            &v1_applied,
            stale_layers,
            stale_delta,
            &v2_rv,
            &v2_applied,
            stale_layers,
        );
        assert!(
            matches!(outcome, PostWorkDelta::RetryLayersChanged),
            "stale-layer delta must be rejected when concurrent backfill widened proj.layers"
        );
        {
            let inner = engine.projections.0.lock().unwrap();
            let proj = inner.work_projections.get(&key).unwrap();
            assert_eq!(proj.read_version, v1_rv);
            assert!(proj.layers.authors);
            assert_eq!(proj.works.get(&w1).unwrap().authors, vec!["Author One"]);
        }

        // 6. Now execute a real `AppViewEngine` query at `v2` filtering on `work.authors == "Author One"`:
        //    recomputes delta WITH `authors = true` and preserves `Author One` on the mutated Work!
        let author_spec = ViewSpec {
            version: VIEW_SPEC_VERSION,
            name: "By Author".into(),
            source: ViewSource::Works,
            query: AppViewQuery {
                predicate: Some(AppPredicate::Field(FieldPredicate {
                    field: "work.authors".into(),
                    op: FieldOp::Contains,
                    value: Some(serde_json::json!("Author One")),
                })),
                groups: Vec::new(),
                orders: vec![ScopedOrder::field(
                    std::iter::empty::<&str>(),
                    "work.title",
                    OrderDirection::Asc,
                )],
                group_tz: None,
            },
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: vec![ViewFieldDisplay::new("work.authors", FieldFormat::Text)],
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        };
        let page = engine
            .query_spec(&author_spec, ViewQueryRequest::default())
            .await
            .unwrap();
        assert_eq!(page.rows.len(), 1);
        let ViewRowPayload::Work(w) = &page.rows[0].payload else {
            panic!("expected Work row");
        };
        assert_eq!(w.work_id, w1);
        assert_eq!(w.rating100, Some(100));
        assert_eq!(w.authors, vec!["Author One"]);
        let stats = engine.projection_stats();
        assert_eq!(stats.full_builds, 1);
        assert_eq!(stats.incremental_updates, 1);

        drop(library);
        owner.close().await.unwrap();
    }
}
