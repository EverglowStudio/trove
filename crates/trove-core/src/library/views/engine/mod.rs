//! App-level scoped query, Work aggregation, Similar 4-level hierarchy, persistent
//! random ordering, bounded version-bound index caching, and keyset pagination engine.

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
pub use similar::{SimilarClusterInfo, SimilarMemberRow, SimilarWorkBinding};
pub use works::{AggregatedWork, AggregatedWorkMember, WorkRepresentation};

use super::{DEFAULT_PAGE_SIZE, FieldRegistry, ViewSource, ViewSpec};
use crate::library::{ItemQueryScope, ItemReadVersion, ItemSpaceKey, ItemVersion, Library};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use weft_core::ConnectError;

const MAX_APP_PAGE_LIMIT: u32 = 128;
const MAX_VIEW_INDEX_CACHE_ENTRIES: usize = 32;
const MAX_VIEW_INDEX_CACHE_TOTAL_ROWS: usize = 200_000;

/// Read-only diagnostics for `AppViewEngine`'s bounded version-bound index cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewIndexCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
    pub evictions: u64,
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

#[derive(Clone, Debug)]
pub(crate) struct GroupSegment {
    pub group_field: String,
    pub group_key: String,
    pub label: String,
}

#[derive(Clone, Debug)]
pub(crate) enum IndexedRowTarget {
    Work {
        work_id: String,
    },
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
struct CachedViewIndex {
    rows: Vec<IndexedRow>,
    section_counts: BTreeMap<Vec<String>, u64>,
}

impl CachedViewIndex {
    fn from_rows(mut rows: Vec<IndexedRow>) -> Self {
        rows.sort_by(|a, b| {
            a.sort_keys
                .cmp(&b.sort_keys)
                .then_with(|| a.row_id.cmp(&b.row_id))
        });

        let mut section_counts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
        for row in &rows {
            let mut prefix = Vec::with_capacity(row.group_segments.len());
            for seg in &row.group_segments {
                prefix.push(seg.group_key.clone());
                *section_counts.entry(prefix.clone()).or_insert(0) += 1;
            }
        }
        Self {
            rows,
            section_counts,
        }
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
        }
    }
}

/// Short-lived execution handle borrowing a `Library`.
/// Shares a bounded, version-bound LRU index cache through the underlying `Client`
/// so repeated `library.view_engine().query_spec(...)` pagination continuations at the
/// same library version reuse the sorted index without re-enumerating or re-sorting the
/// entire library.
pub struct AppViewEngine<'a> {
    library: &'a Library,
    cache: SharedViewIndexCache,
}

impl<'a> AppViewEngine<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        let cache = library.client.session_state(|| {
            SharedViewIndexCache::new(
                MAX_VIEW_INDEX_CACHE_ENTRIES,
                MAX_VIEW_INDEX_CACHE_TOTAL_ROWS,
            )
        });
        Self { library, cache }
    }

    /// Read-only diagnostics for the bounded version-bound index cache.
    pub fn cache_stats(&self) -> ViewIndexCacheStats {
        self.cache.stats()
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
        let query_digest =
            cursor::cursor_binding_digest(&structural_query_digest, &scope_digest);
        let seed_digest = spec.query.seed_digest()?;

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
            space,
            epoch: read_version.epoch.clone(),
            change_head: read_version.change_head,
            applied_version: canonical_applied_version_key(&state.applied_version),
            query_digest: query_digest.clone(),
            seed_digest: seed_digest.clone(),
        };

        // Phase 1: Retrieve cached version-bound sorted index, or build it using ONLY
        // predicate/group/order fields before full page hydration.
        let index = if let Some(cached) = self.cache.get(&cache_key) {
            cached
        } else {
            let indexed_rows = match &spec.source {
                ViewSource::Works => {
                    works::index_works(self.library, &spec.query, &canonical_scope, &read_version)
                        .await?
                }
                ViewSource::Similar => {
                    similar::index_similar(
                        self.library,
                        &spec.query,
                        &canonical_scope,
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

            let mid_state = self.library.state().await?;
            let mid_version = ItemReadVersion::from(&mid_state);
            if mid_version != read_version || mid_state.applied_version != state.applied_version {
                return Err(ConnectError::aborted(
                    "library version changed during view query",
                ));
            }

            let built = Arc::new(CachedViewIndex::from_rows(indexed_rows));
            self.cache.insert(cache_key, Arc::clone(&built));
            built
        };

        // Select the bounded page window BEFORE hydrating display properties/relations/members.
        let window = select_page_window(
            &index,
            &read_version,
            &query_digest,
            &scope_digest,
            &seed_digest,
            decoded_cursor.as_ref(),
            request.anchor.as_ref(),
            request.limit as usize,
        )?;
        let slice = &index.rows[window.start..window.end];

        // Phase 2: Hydrate ONLY the selected `<= limit` page rows!
        let hydrated_rows = match &spec.source {
            ViewSource::Works => {
                works::hydrate_works_page(
                    self.library,
                    &spec.query,
                    &spec.presentation,
                    extra_display_fields,
                    &canonical_scope,
                    slice,
                    &read_version,
                )
                .await?
            }
            ViewSource::Similar => {
                similar::hydrate_similar_page(
                    self.library,
                    &spec.query,
                    &canonical_scope,
                    slice,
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
            total_rows: index.rows.len() as u64,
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
        self.query_spec(
            spec,
            ViewQueryRequest {
                scope,
                cursor: None,
                anchor: Some(anchor),
                expected_read_version: None,
                limit,
            },
        )
        .await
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
                    (&row.sort_keys, &row.row_id) <= (&cur.last_level_keys, &cur.anchor_id)
                });
                let end = (start + limit).min(rows.len());
                (start, end, None, None)
            }
            PageDirection::Backward => {
                let end = rows.partition_point(|row| {
                    (&row.sort_keys, &row.row_id) < (&cur.last_level_keys, &cur.anchor_id)
                });
                let start = end.saturating_sub(limit);
                (start, end, None, None)
            }
        }
    } else if let Some(anc) = anchor {
        if rows.is_empty() {
            (0, 0, None, Some(false))
        } else if let Some(pos) = rows.iter().position(|row| row.row_id == anc.row_id) {
            let start = (pos / limit) * limit;
            let end = (start + limit).min(rows.len());
            (start, end, Some(pos - start), Some(true))
        } else {
            let pos = if let Some(last_keys) = &anc.last_known_keys {
                let idx = rows.partition_point(|row| &row.sort_keys < last_keys);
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
            rows[start - 1]
                .group_segments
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
        for (lvl, seg) in row.group_segments.iter().enumerate() {
            let matches_active = active_path.len() > lvl && active_path[lvl] == seg.group_key;
            if !matches_active {
                let prefix: Vec<String> = row.group_segments[..=lvl]
                    .iter()
                    .map(|s| s.group_key.clone())
                    .collect();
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
                group_path: last
                    .group_segments
                    .iter()
                    .map(|s| s.group_key.clone())
                    .collect(),
                last_level_keys: last.sort_keys.clone(),
                direction: PageDirection::Forward,
                seed_digest: seed_digest.to_owned(),
                anchor_id: last.row_id.clone(),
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
                group_path: first
                    .group_segments
                    .iter()
                    .map(|s| s.group_key.clone())
                    .collect(),
                last_level_keys: first.sort_keys.clone(),
                direction: PageDirection::Backward,
                seed_digest: seed_digest.to_owned(),
                anchor_id: first.row_id.clone(),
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
