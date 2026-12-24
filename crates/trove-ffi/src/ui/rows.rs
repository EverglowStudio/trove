//! One immutable reset plus at most one validated edit plan per publication.
//! Only the writer builds indices. Readers copy runs, never compare keys or encode JSON.
use super::{UiFfiError, UiSnapshotEnvelope};
use futures::stream;
use rust_runtime::BoxStream;
use rust_state::{IndexedProjection, IndexedRows, KeyExtractor, ListSegment, SliceSegment};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    borrow::Cow,
    ops::Range,
    sync::{Arc, OnceLock},
};
use tokio::sync::watch;
use trove_core::library::{
    ItemReadVersion, ItemVersion,
    views::{DirectoryKey, ViewAnchor, ViewLayout, ViewSourceKind},
};
use trove_ui::{
    ActivitySnapshot, ActivityWork, BatchViewOpenContext, ColumnAnchorRestoreSnapshot, ColumnState,
    JobRowState, JobsBadge, ListColumnsLayoutSnapshot, MediaOpenTarget, RandomOrderRuleDescriptor,
    RefreshNotice, RenderedRowGroup, RouteOpsSnapshot, SearchUiState, SectionSnapshot,
    SortDirection, SubscriptionOpsSnapshot, UiError, ViewCapabilities, ViewPhase, ViewRow,
    ViewSnapshot, ViewThisBatchState,
};

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiRowFrame {
    pub session_id: String,
    /// Absent for the initial frame, a gap or a replaced scope.
    pub base: Option<u64>,
    pub snapshot: UiSnapshotEnvelope,
    pub lists: Vec<UiRowBatch>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiRowBatch {
    /// None denotes the root list. Columns use their displayed array position.
    pub column: Option<u32>,
    pub before_count: u32,
    pub after_count: u32,
    pub runs: Vec<UiRowRun>,
}

#[derive(Clone, Debug, PartialEq, Eq, uniffi::Record)]
pub struct UiRowRun {
    /// Copy from the previous immutable array, or insert the encoded rows.
    pub start: Option<u32>,
    pub count: u32,
    pub json: Option<String>,
}

#[allow(dead_code)]
#[derive(Clone, Copy)]
pub(super) enum Layout {
    Plain,
    View,
    Activity,
    #[cfg(unix)]
    Management,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FrameMeta {
    pub sequence: u64,
    pub revision: u64,
    pub view_revision: u64,
    pub pending_revision: u64,
    pub event_cursor: u64,
    pub generation: u64,
}

impl FrameMeta {
    fn into_envelope(self, json: String) -> UiSnapshotEnvelope {
        UiSnapshotEnvelope {
            decision_json: None,
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: self.pending_revision,
            event_cursor: self.event_cursor,
            generation: self.generation,
            json,
        }
    }
}

#[derive(Deserialize)]
struct View<'a> {
    #[serde(borrow)]
    rows: Vec<&'a RawValue>,
    #[serde(borrow)]
    column_navigator: Option<Columns<'a>>,
}
#[derive(Deserialize)]
struct Columns<'a> {
    #[serde(borrow)]
    columns: Vec<Column<'a>>,
}
#[derive(Deserialize)]
struct Column<'a> {
    column_index: u32,
    path: Vec<String>,
    generation: u64,
    #[serde(borrow)]
    directory_key: Option<&'a RawValue>,
    #[serde(borrow)]
    rows: Vec<&'a RawValue>,
}
#[derive(Deserialize)]
struct Activity<'a> {
    node_id: String,
    workspace_id: String,
    #[serde(borrow)]
    jobs: Vec<&'a RawValue>,
}
#[cfg(unix)]
#[derive(Deserialize)]
struct Management<'a> {
    #[serde(borrow)]
    activity: Activity<'a>,
}

#[derive(Deserialize)]
struct ViewKey {
    row_id: String,
}
#[derive(Deserialize)]
struct JobKey<'a> {
    #[serde(borrow)]
    node_id: Cow<'a, str>,
    #[serde(borrow)]
    workspace_id: Cow<'a, str>,
    #[serde(borrow)]
    namespace: Cow<'a, str>,
    #[serde(borrow)]
    run_command_id: Cow<'a, str>,
}

#[derive(PartialEq, Eq, Hash)]
enum Key {
    View(String),
    // The byte lengths preserve all four field boundaries, including empty
    // and escaped components, without retaining four separate allocations.
    Job { lengths: [usize; 3], fields: String },
}
#[derive(Clone, PartialEq, Eq)]
enum Scope {
    View,
    Column(u32, Vec<String>, u64, Option<String>),
    Activity(String, String),
}
struct Index {
    scope: Scope,
    // Offsets belong to this JSON buffer. The order of unique keys can be
    // shared across revisions even when an edited row shifts later offsets.
    spans: Vec<Range<usize>>,
    indexed: Arc<IndexedRows<Arc<Key>, usize>>,
}

fn invalid() -> UiFfiError {
    UiFfiError::Internal {
        message: "invalid indexed row projection".into(),
    }
}
fn size(count: usize) -> Result<u32, UiFfiError> {
    u32::try_from(count).map_err(|_| invalid())
}

/// RawValue borrows the already encoded JSON. Preserve exact integer widths,
/// tags and escaping when emitting a patch, even for opaque nested payloads.
fn span(json: &str, value: &RawValue) -> Result<Range<usize>, UiFfiError> {
    let text = value.get();
    let first = (text.as_ptr() as usize)
        .checked_sub(json.as_ptr() as usize)
        .ok_or_else(invalid)?;
    let last = first.checked_add(text.len()).ok_or_else(invalid)?;
    json.get(first..last).ok_or_else(invalid)?;
    Ok(first..last)
}

fn row_key(scope: &Scope, value: &RawValue) -> Result<Key, UiFfiError> {
    if matches!(scope, Scope::Activity(..)) {
        let job: JobKey<'_> =
            serde_json::from_str(value.get()).map_err(UiFfiError::serialization)?;
        let parts = [
            job.node_id.as_ref(),
            job.workspace_id.as_ref(),
            job.namespace.as_ref(),
            job.run_command_id.as_ref(),
        ];
        Ok(Key::Job {
            lengths: [parts[0].len(), parts[1].len(), parts[2].len()],
            fields: parts.concat(),
        })
    } else {
        let row: ViewKey = serde_json::from_str(value.get()).map_err(UiFfiError::serialization)?;
        Ok(Key::View(row.row_id))
    }
}

impl Index {
    fn new(
        json: &str,
        scope: Scope,
        entries: Vec<&RawValue>,
        previous: Option<(&str, &Index)>,
    ) -> Result<Self, UiFfiError> {
        let previous = previous.filter(|(_, index)| index.scope == scope);
        let count = entries.len();
        let mut spans = Vec::with_capacity(count);
        let mut unchanged = previous
            .map(|(_, index)| &index.indexed)
            .filter(|old| old.rows().len() == count);
        let mut rows = Vec::with_capacity(if unchanged.is_some() { 0 } else { count });
        for (i, value) in entries.into_iter().enumerate() {
            spans.push(span(json, value)?);
            if let Some((text, index)) = previous
                && let Some((key, slot)) = index.indexed.rows().get(i)
                && &text[index.spans[*slot].clone()] == value.get()
            {
                if unchanged.is_none() {
                    rows.push((Arc::clone(key), i));
                }
                continue;
            }

            let key = row_key(&scope, value)?;
            if let Some(old) = unchanged {
                if *old.rows()[i].0 == key {
                    continue;
                }
                // The first different identity ends reuse. Recheck all keys,
                // including the matching prefix, for duplicates.
                rows.reserve(count);
                rows.extend_from_slice(&old.rows()[..i]);
                unchanged = None;
            }
            rows.push((Arc::new(key), i));
        }
        let indexed = match unchanged {
            Some(prior) => Arc::clone(prior),
            None => Arc::new(IndexedRows::new(rows).map_err(|_| invalid())?),
        };
        Ok(Self {
            scope,
            spans,
            indexed,
        })
    }

    // Keep brackets and any whitespace outside the element range in the header.
    fn contents(&self) -> Option<Range<usize>> {
        Some(self.spans.first()?.start..self.spans.last()?.end)
    }

    fn activity(
        json: &str,
        body: Activity<'_>,
        previous: Option<(&str, &Index)>,
    ) -> Result<Vec<Self>, UiFfiError> {
        Ok(vec![Self::new(
            json,
            Scope::Activity(body.node_id, body.workspace_id),
            body.jobs,
            previous,
        )?])
    }

    fn read(json: &str, layout: Layout, old: Option<&Frame>) -> Result<Vec<Self>, UiFfiError> {
        let previous = |i: usize| {
            let frame = old?;
            let raw = frame.raw.as_ref()?;
            Some((raw.full.json.as_str(), raw.indices.get(i)?))
        };
        match layout {
            Layout::Plain => Ok(vec![]),
            Layout::View => {
                let view: View<'_> =
                    serde_json::from_str(json).map_err(UiFfiError::serialization)?;
                let mut indices = vec![Self::new(json, Scope::View, view.rows, previous(0))?];
                if let Some(navigator) = view.column_navigator {
                    for col in navigator.columns {
                        let scope = Scope::Column(
                            col.column_index,
                            col.path,
                            col.generation,
                            col.directory_key.map(|v| v.get().to_owned()),
                        );
                        indices.push(Self::new(json, scope, col.rows, previous(indices.len()))?);
                    }
                }
                Ok(indices)
            }
            Layout::Activity => Self::activity(
                json,
                serde_json::from_str(json).map_err(UiFfiError::serialization)?,
                previous(0),
            ),
            #[cfg(unix)]
            Layout::Management => {
                let root: Management<'_> =
                    serde_json::from_str(json).map_err(UiFfiError::serialization)?;
                Self::activity(json, root.activity, previous(0))
            }
        }
    }
}

// ============================================================================
// R1 Typed Zero-Double-Parse Projection (`rust_state::IndexedProjection`)
// ============================================================================

/// Inline-first key (fits 36-byte UUIDv7 row IDs inline with zero per-row heap
/// allocation; falls back to exact-sized `Box<str>` for longer keys) stored
/// inside R1 [`IndexedProjection`] so we never reallocate `Arc<[ViewRow]>`.
#[derive(Clone, PartialEq, Eq, Hash)]
enum CompactKey {
    Inline { len: u8, buf: [u8; 38] },
    Heap(Box<str>),
}

impl CompactKey {
    fn from_str(s: &str) -> Self {
        let bytes = s.as_bytes();
        if bytes.len() <= 38 {
            let mut buf = [0u8; 38];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                len: bytes.len() as u8,
                buf,
            }
        } else {
            Self::Heap(s.into())
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, buf } => {
                // SAFETY: `buf[..*len]` was copied from a valid UTF-8 `&str`.
                std::str::from_utf8(&buf[..usize::from(*len)]).expect("valid utf8")
            }
            Self::Heap(s) => s,
        }
    }
}

/// Length-delimited 4-part job key preserving all field boundaries without
/// 4 separate heap allocations per row.
#[derive(Clone, PartialEq, Eq, Hash)]
struct CompactJobKey {
    lengths: [u32; 3],
    fields: CompactKey,
}

impl CompactJobKey {
    fn from_row(row: &JobRowState) -> Self {
        let total = row.node_id.len()
            + row.workspace_id.len()
            + row.namespace.len()
            + row.run_command_id.len();
        let lengths = [
            row.node_id.len() as u32,
            row.workspace_id.len() as u32,
            row.namespace.len() as u32,
        ];
        if total <= 38 {
            let mut buf = [0u8; 38];
            let mut off = 0;
            for part in [
                row.node_id.as_bytes(),
                row.workspace_id.as_bytes(),
                row.namespace.as_bytes(),
                row.run_command_id.as_bytes(),
            ] {
                buf[off..off + part.len()].copy_from_slice(part);
                off += part.len();
            }
            Self {
                lengths,
                fields: CompactKey::Inline {
                    len: total as u8,
                    buf,
                },
            }
        } else {
            let mut s = String::with_capacity(total);
            s.push_str(&row.node_id);
            s.push_str(&row.workspace_id);
            s.push_str(&row.namespace);
            s.push_str(&row.run_command_id);
            Self {
                lengths,
                fields: CompactKey::Heap(s.into_boxed_str()),
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct CompactKeyExtractor;

impl KeyExtractor<CompactKey> for CompactKeyExtractor {
    type Key<'a> = &'a str;

    fn key<'a>(&self, row: &'a CompactKey) -> &'a str {
        row.as_str()
    }

    fn keys_eq<'a, 'b>(&self, left: &&'a str, right: &&'b str) -> bool {
        *left == *right
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct CompactJobKeyExtractor;

impl KeyExtractor<CompactJobKey> for CompactJobKeyExtractor {
    type Key<'a> = ([u32; 3], &'a str);

    fn key<'a>(&self, row: &'a CompactJobKey) -> Self::Key<'a> {
        (row.lengths, row.fields.as_str())
    }

    fn keys_eq<'a, 'b>(&self, left: &Self::Key<'a>, right: &Self::Key<'b>) -> bool {
        *left == *right
    }
}

trait RowIdentity: PartialEq + Sized {
    type StoredKey: Clone + Eq + std::hash::Hash;
    type Extractor: KeyExtractor<Self::StoredKey> + Copy;

    fn extractor() -> Self::Extractor;
    fn to_stored_key(&self) -> Self::StoredKey;
    fn same_key(&self, other: &Self) -> bool;
    fn lookup_position(
        &self,
        projection: &IndexedProjection<Self::Extractor, Self::StoredKey>,
    ) -> Option<usize>;
}

impl RowIdentity for ViewRow {
    type StoredKey = CompactKey;
    type Extractor = CompactKeyExtractor;

    fn extractor() -> Self::Extractor {
        CompactKeyExtractor
    }

    fn to_stored_key(&self) -> Self::StoredKey {
        CompactKey::from_str(&self.row_id)
    }

    fn same_key(&self, other: &Self) -> bool {
        self.row_id == other.row_id
    }

    fn lookup_position(
        &self,
        projection: &IndexedProjection<Self::Extractor, Self::StoredKey>,
    ) -> Option<usize> {
        projection.position(self.row_id.as_str())
    }
}

impl RowIdentity for JobRowState {
    type StoredKey = CompactJobKey;
    type Extractor = CompactJobKeyExtractor;

    fn extractor() -> Self::Extractor {
        CompactJobKeyExtractor
    }

    fn to_stored_key(&self) -> Self::StoredKey {
        CompactJobKey::from_row(self)
    }

    fn same_key(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.workspace_id == other.workspace_id
            && self.namespace == other.namespace
            && self.run_command_id == other.run_command_id
    }

    fn lookup_position(
        &self,
        projection: &IndexedProjection<Self::Extractor, Self::StoredKey>,
    ) -> Option<usize> {
        let key = CompactJobKey::from_row(self);
        projection.position((key.lengths, key.fields.as_str()))
    }
}

fn push_copy(segments: &mut Vec<SliceSegment>, old_idx: usize) {
    match segments.last_mut() {
        Some(SliceSegment::Copy(range)) if range.end == old_idx => range.end += 1,
        _ => segments.push(SliceSegment::Copy(old_idx..old_idx + 1)),
    }
}

fn push_insert(segments: &mut Vec<SliceSegment>, new_idx: usize) {
    match segments.last_mut() {
        Some(SliceSegment::Insert(range)) if range.end == new_idx => range.end += 1,
        _ => segments.push(SliceSegment::Insert(new_idx..new_idx + 1)),
    }
}

/// Typed row list pairing zero-copy owned `Arc<Vec<V>>` with an R1
/// [`IndexedProjection`] over compact inline keys.
///
/// Invariant: `rows` has the exact same length and key at every position `i` as
/// `projection.rows()`, so `projection.position(k)` addresses the exact slot in
/// `rows` without ever copying `Vec<V>` into `Arc<[V]>`.
struct TypedRowList<V: RowIdentity> {
    scope: Scope,
    projection: Arc<IndexedProjection<V::Extractor, V::StoredKey>>,
    rows: Arc<Vec<V>>,
}

impl<V: RowIdentity> Clone for TypedRowList<V> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            projection: Arc::clone(&self.projection),
            rows: Arc::clone(&self.rows),
        }
    }
}

impl<V: RowIdentity> TypedRowList<V> {
    fn initial(scope: Scope, rows: Vec<V>) -> Result<Self, UiFfiError> {
        let keys: Vec<V::StoredKey> = rows.iter().map(RowIdentity::to_stored_key).collect();
        let projection =
            Arc::new(IndexedProjection::new(keys, V::extractor()).map_err(|_| invalid())?);
        Ok(Self {
            scope,
            projection,
            rows: Arc::new(rows),
        })
    }

    fn rows(&self) -> &[V] {
        self.rows.as_slice()
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    #[cfg(test)]
    fn shares_index(&self, other: &Self) -> bool {
        self.projection.shares_index(&other.projection)
    }

    /// Advance from `self` to `next_rows` within a matching scope, returning
    /// the updated typed list and its R1 [`SliceSegment`] edit plan.
    fn advance(&self, next_rows: Vec<V>) -> Result<(Self, Vec<SliceSegment>), UiFfiError> {
        let prior_rows = self.rows();
        if prior_rows.len() == next_rows.len() {
            let mut same_order = true;
            let mut has_change = false;
            let mut segments = Vec::new();
            for (i, (old_row, new_row)) in prior_rows.iter().zip(next_rows.iter()).enumerate() {
                if !old_row.same_key(new_row) {
                    same_order = false;
                    break;
                }
                if old_row == new_row {
                    push_copy(&mut segments, i);
                } else {
                    has_change = true;
                    push_insert(&mut segments, i);
                }
            }
            if same_order {
                if !has_change {
                    return Ok((self.clone(), segments));
                }
                return Ok((
                    Self {
                        scope: self.scope.clone(),
                        projection: Arc::clone(&self.projection),
                        rows: Arc::new(next_rows),
                    },
                    segments,
                ));
            }
        }

        // Key order or length changed: validate uniqueness via R1 IndexedProjection,
        // then diff against `prior_rows` via O(1) position lookup.
        let keys: Vec<V::StoredKey> = next_rows.iter().map(RowIdentity::to_stored_key).collect();
        let next_proj =
            Arc::new(IndexedProjection::new(keys, V::extractor()).map_err(|_| invalid())?);
        let mut segments = Vec::new();
        for (at, new_row) in next_rows.iter().enumerate() {
            match new_row.lookup_position(&self.projection) {
                Some(old_idx) if prior_rows[old_idx] == *new_row => {
                    push_copy(&mut segments, old_idx)
                }
                _ => push_insert(&mut segments, at),
            }
        }
        Ok((
            Self {
                scope: self.scope.clone(),
                projection: next_proj,
                rows: Arc::new(next_rows),
            },
            segments,
        ))
    }
}

fn segments_to_batch<V: Serialize>(
    column: Option<u32>,
    before_count: usize,
    next_rows: &[V],
    segments: &[SliceSegment],
) -> Result<UiRowBatch, UiFfiError> {
    let mut runs = Vec::with_capacity(segments.len());
    for segment in segments {
        match segment {
            SliceSegment::Copy(range) => {
                runs.push(UiRowRun {
                    start: Some(size(range.start)?),
                    count: size(range.len())?,
                    json: None,
                });
            }
            SliceSegment::Insert(range) => {
                let slice = &next_rows[range.clone()];
                let mut buf = Vec::with_capacity(slice.len().saturating_mul(256).max(64));
                serde_json::to_writer(&mut buf, slice).map_err(UiFfiError::serialization)?;
                let json = String::from_utf8(buf).map_err(|_| invalid())?;
                runs.push(UiRowRun {
                    start: None,
                    count: size(range.len())?,
                    json: Some(json),
                });
            }
        }
    }
    Ok(UiRowBatch {
        column,
        before_count: size(before_count)?,
        after_count: size(next_rows.len())?,
        runs,
    })
}

fn serialize_presized<T: Serialize>(
    value: &T,
    estimated_bytes: usize,
) -> Result<String, UiFfiError> {
    let mut buf = Vec::with_capacity(estimated_bytes);
    serde_json::to_writer(&mut buf, value).map_err(UiFfiError::serialization)?;
    String::from_utf8(buf).map_err(|_| invalid())
}

// ============================================================================
// Zero-Copy Typed Wire Serializers (View, Activity, Management)
// ============================================================================

#[derive(Serialize)]
struct ColumnStateWire<'a> {
    column_index: usize,
    title: &'a str,
    path: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    directory_key: Option<&'a DirectoryKey>,
    generation: u64,
    rows: &'a [ViewRow],
    #[serde(skip_serializing_if = "Option::is_none")]
    selection: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<&'a str>,
    has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    prev_cursor: Option<&'a str>,
    has_prev: bool,
    window_start_index: usize,
    resident_page_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    anchor: Option<&'a ViewAnchor>,
    loading: bool,
}

impl<'a> ColumnStateWire<'a> {
    fn new(col: &'a ColumnState, rows: &'a [ViewRow]) -> Self {
        Self {
            column_index: col.column_index,
            title: &col.title,
            path: &col.path,
            directory_key: col.directory_key.as_ref(),
            generation: col.generation,
            rows,
            selection: col.selection.as_deref(),
            cursor: col.cursor.as_deref(),
            has_more: col.has_more,
            prev_cursor: col.prev_cursor.as_deref(),
            has_prev: col.has_prev,
            window_start_index: col.window_start_index,
            resident_page_count: col.resident_page_count,
            anchor: col.anchor.as_ref(),
            loading: col.loading,
        }
    }
}

#[derive(Serialize)]
struct ColumnNavigatorWire<'a> {
    breadcrumb_collapsed_ancestors: &'a [String],
    visible_column_indices: &'a [usize],
    columns: Vec<ColumnStateWire<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    inspector_file: Option<&'a ViewRow>,
}

#[derive(Serialize)]
struct ViewSnapshotWire<'a> {
    session_id: &'a str,
    view_id: &'a str,
    title: &'a str,
    source_kind: ViewSourceKind,
    generation: u64,
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_version: Option<&'a ItemReadVersion>,
    #[serde(
        with = "trove_ui::item_version_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    definition_version: Option<ItemVersion>,
    phase: &'a ViewPhase,
    capabilities: &'a ViewCapabilities,
    read_only_ceiling: bool,
    layout: ViewLayout,
    #[serde(skip_serializing_if = "slice_is_empty")]
    path: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    active_sort_field: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_sort_direction: Option<SortDirection>,
    sections: &'a [SectionSnapshot],
    #[serde(skip_serializing_if = "slice_is_empty")]
    rendered_groups: &'a [RenderedRowGroup],
    rows: &'a [ViewRow],
    #[serde(skip_serializing_if = "Option::is_none")]
    selection: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    anchor: Option<&'a ViewAnchor>,
    has_previous: bool,
    has_next: bool,
    resident_page_count: usize,
    total_rows: u64,
    pending_actions: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    refresh_notice: Option<&'a RefreshNotice>,
    search: &'a SearchUiState,
    #[serde(skip_serializing_if = "Option::is_none")]
    column_navigator: Option<ColumnNavigatorWire<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    column_anchor_restore: Option<&'a ColumnAnchorRestoreSnapshot>,
    list_columns: &'a ListColumnsLayoutSnapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    resolved_media: Option<&'a MediaOpenTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    media_error: Option<&'a UiError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_refresh_error: Option<&'a UiError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_context: Option<&'a BatchViewOpenContext>,
    #[serde(skip_serializing_if = "slice_is_empty")]
    random_order_rules: &'a [RandomOrderRuleDescriptor],
}

fn slice_is_empty<T>(slice: &&[T]) -> bool {
    slice.is_empty()
}

fn serialize_view_wire(
    header: &ViewSnapshot,
    root_rows: &[ViewRow],
    col_rows: &[&[ViewRow]],
) -> Result<String, UiFfiError> {
    let column_navigator = header.column_navigator.as_ref().map(|nav| {
        let columns = nav
            .columns
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let rows = col_rows.get(idx).copied().unwrap_or(&[]);
                ColumnStateWire::new(col, rows)
            })
            .collect();
        ColumnNavigatorWire {
            breadcrumb_collapsed_ancestors: &nav.breadcrumb_collapsed_ancestors,
            visible_column_indices: &nav.visible_column_indices,
            columns,
            inspector_file: nav.inspector_file.as_deref(),
        }
    });
    let total_rows = root_rows.len() + col_rows.iter().map(|c| c.len()).sum::<usize>();
    let wire = ViewSnapshotWire {
        session_id: &header.session_id,
        view_id: &header.view_id,
        title: &header.title,
        source_kind: header.source_kind,
        generation: header.generation,
        revision: header.revision,
        read_version: header.read_version.as_ref(),
        definition_version: header.definition_version.clone(),
        phase: &header.phase,
        capabilities: &header.capabilities,
        read_only_ceiling: header.read_only_ceiling,
        layout: header.layout,
        path: &header.path,
        active_sort_field: header.active_sort_field.as_deref(),
        active_sort_direction: header.active_sort_direction,
        sections: &header.sections,
        rendered_groups: &header.rendered_groups,
        rows: root_rows,
        selection: header.selection.as_deref(),
        anchor: header.anchor.as_ref(),
        has_previous: header.has_previous,
        has_next: header.has_next,
        resident_page_count: header.resident_page_count,
        total_rows: header.total_rows,
        pending_actions: &header.pending_actions,
        refresh_notice: header.refresh_notice.as_ref(),
        search: &header.search,
        column_navigator,
        column_anchor_restore: header.column_anchor_restore.as_ref(),
        list_columns: &header.list_columns,
        resolved_media: header.resolved_media.as_ref(),
        media_error: header.media_error.as_ref(),
        last_refresh_error: header.last_refresh_error.as_ref(),
        batch_context: header.batch_context.as_ref(),
        random_order_rules: &header.random_order_rules,
    };
    let per_row = root_rows
        .first()
        .or_else(|| col_rows.iter().copied().find_map(|c| c.first()))
        .and_then(|sample| serde_json::to_string(sample).ok())
        .map_or(192, |s| s.len().saturating_add(16));
    let estimated = 2048 + total_rows.saturating_mul(per_row);
    serialize_presized(&wire, estimated)
}

#[derive(Serialize)]
struct ActivityWire<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_control_jobs: bool,
    jobs: &'a [JobRowState],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<&'a str>,
    has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_filter: Option<&'a str>,
    badge: &'a JobsBadge,
    active_observation_counts: &'a std::collections::BTreeMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    focused_run_command_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    view_this_batch: Option<&'a ViewThisBatchState>,
    loading: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<&'a UiError>,
    closed: bool,
    pending_work: &'a RawValue,
}

fn serialize_activity_wire(
    header: &ActivitySnapshot,
    jobs: &[JobRowState],
    pending_work: &RawValue,
) -> Result<String, UiFfiError> {
    let wire = ActivityWire {
        node_id: &header.node_id,
        workspace_id: &header.workspace_id,
        can_control_jobs: header.can_control_jobs,
        jobs,
        next_cursor: header.next_cursor.as_deref(),
        has_more: header.has_more,
        status_filter: header.status_filter.as_deref(),
        provider_filter: header.provider_filter.as_deref(),
        origin_filter: header.origin_filter.as_deref(),
        badge: &header.badge,
        active_observation_counts: &header.active_observation_counts,
        focused_run_command_id: header.focused_run_command_id.as_deref(),
        view_this_batch: header.view_this_batch.as_ref(),
        loading: header.loading,
        last_error: header.last_error.as_ref(),
        closed: header.closed,
        pending_work,
    };
    let per_job = jobs
        .first()
        .and_then(|sample| serde_json::to_string(sample).ok())
        .map_or(256, |s| s.len().saturating_add(16));
    let estimated = 1024 + pending_work.get().len() + jobs.len().saturating_mul(per_job);
    serialize_presized(&wire, estimated)
}

#[derive(Serialize)]
struct ManagementActivityWire<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    can_control_jobs: bool,
    jobs: &'a [JobRowState],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<&'a str>,
    has_more: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider_filter: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_filter: Option<&'a str>,
    badge: &'a JobsBadge,
    active_observation_counts: &'a std::collections::BTreeMap<String, usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    focused_run_command_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    view_this_batch: Option<&'a ViewThisBatchState>,
    loading: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<&'a UiError>,
    closed: bool,
}

#[derive(Serialize)]
struct ManagementWire<'a> {
    node_id: &'a str,
    workspace_id: &'a str,
    subscriptions: &'a SubscriptionOpsSnapshot,
    routes: &'a RouteOpsSnapshot,
    activity: ManagementActivityWire<'a>,
    closed: bool,
}

fn serialize_management_wire(
    node_id: &str,
    workspace_id: &str,
    subscriptions: &SubscriptionOpsSnapshot,
    routes: &RouteOpsSnapshot,
    activity_header: &ActivitySnapshot,
    jobs: &[JobRowState],
    closed: bool,
) -> Result<String, UiFfiError> {
    let wire = ManagementWire {
        node_id,
        workspace_id,
        subscriptions,
        routes,
        activity: ManagementActivityWire {
            node_id: &activity_header.node_id,
            workspace_id: &activity_header.workspace_id,
            can_control_jobs: activity_header.can_control_jobs,
            jobs,
            next_cursor: activity_header.next_cursor.as_deref(),
            has_more: activity_header.has_more,
            status_filter: activity_header.status_filter.as_deref(),
            provider_filter: activity_header.provider_filter.as_deref(),
            origin_filter: activity_header.origin_filter.as_deref(),
            badge: &activity_header.badge,
            active_observation_counts: &activity_header.active_observation_counts,
            focused_run_command_id: activity_header.focused_run_command_id.as_deref(),
            view_this_batch: activity_header.view_this_batch.as_ref(),
            loading: activity_header.loading,
            last_error: activity_header.last_error.as_ref(),
            closed: activity_header.closed,
        },
        closed,
    };
    let per_job = jobs
        .first()
        .and_then(|sample| serde_json::to_string(sample).ok())
        .map_or(256, |s| s.len().saturating_add(16));
    let estimated = 2048 + jobs.len().saturating_mul(per_job);
    serialize_presized(&wire, estimated)
}

enum TypedData {
    View {
        header: ViewSnapshot,
        lists: Vec<TypedRowList<ViewRow>>,
    },
    Activity {
        header: ActivitySnapshot,
        pending_work: Box<RawValue>,
        jobs: TypedRowList<JobRowState>,
    },
    Management {
        node_id: String,
        workspace_id: String,
        subscriptions: SubscriptionOpsSnapshot,
        routes: RouteOpsSnapshot,
        activity_header: ActivitySnapshot,
        jobs: TypedRowList<JobRowState>,
        closed: bool,
    },
}

impl TypedData {
    fn serialize_full(&self) -> Result<String, UiFfiError> {
        match self {
            Self::View { header, lists } => {
                let root_rows = lists.first().map_or(&[][..], TypedRowList::rows);
                let col_rows: Vec<&[ViewRow]> =
                    lists.iter().skip(1).map(TypedRowList::rows).collect();
                serialize_view_wire(header, root_rows, &col_rows)
            }
            Self::Activity {
                header,
                pending_work,
                jobs,
            } => serialize_activity_wire(header, jobs.rows(), pending_work),
            Self::Management {
                node_id,
                workspace_id,
                subscriptions,
                routes,
                activity_header,
                jobs,
                closed,
            } => serialize_management_wire(
                node_id,
                workspace_id,
                subscriptions,
                routes,
                activity_header,
                jobs.rows(),
                *closed,
            ),
        }
    }
}

struct RawFrameState {
    full: UiSnapshotEnvelope,
    indices: Vec<Index>,
}

struct TypedFrameState {
    data: TypedData,
    full_cache: OnceLock<String>,
}

pub(super) type Views = watch::Receiver<Option<Arc<Frame>>>;
pub(super) type Sender = watch::Sender<Option<Arc<Frame>>>;

pub(super) struct Frame {
    meta: FrameMeta,
    raw: Option<RawFrameState>,
    typed: Option<TypedFrameState>,
    patch: Option<UiRowFrame>,
}

impl Frame {
    pub fn full_envelope(&self) -> UiSnapshotEnvelope {
        if let Some(raw) = &self.raw {
            return raw.full.clone();
        }
        let typed = self
            .typed
            .as_ref()
            .expect("frame has either raw or typed state");
        let json = typed
            .full_cache
            .get_or_init(|| {
                typed
                    .data
                    .serialize_full()
                    .expect("validated typed snapshot")
            })
            .clone();
        self.meta.into_envelope(json)
    }

    fn materialize_full_for_read(&self) -> UiSnapshotEnvelope {
        if let Some(raw) = &self.raw {
            return raw.full.clone();
        }
        let typed = self
            .typed
            .as_ref()
            .expect("frame has either raw or typed state");
        let json = match typed.full_cache.get() {
            Some(cached) => cached.clone(),
            None => typed
                .data
                .serialize_full()
                .expect("validated typed snapshot"),
        };
        self.meta.into_envelope(json)
    }

    #[cfg(test)]
    pub(super) fn is_full_json_materialized(&self) -> bool {
        match (&self.raw, &self.typed) {
            (Some(_), _) => true,
            (None, Some(typed)) => typed.full_cache.get().is_some(),
            (None, None) => false,
        }
    }

    /// Raw-JSON constructor retained for plain snapshots and legacy/oracle tests.
    pub fn new(
        snapshot: UiSnapshotEnvelope,
        layout: Layout,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let meta = FrameMeta {
            sequence: snapshot.sequence,
            revision: snapshot.revision,
            view_revision: snapshot.view_revision,
            pending_revision: snapshot.pending_revision,
            event_cursor: snapshot.event_cursor,
            generation: snapshot.generation,
        };
        let old = old.filter(|prior| prior.meta.generation == snapshot.generation);
        let indices = Index::read(&snapshot.json, layout, old)?;
        let mut frame = Self {
            meta,
            raw: Some(RawFrameState {
                full: snapshot,
                indices,
            }),
            typed: None,
            patch: None,
        };
        if let Some(prior) = old
            && let (Some(prior_raw), Some(curr_raw)) = (&prior.raw, &frame.raw)
            && !curr_raw.indices.is_empty()
            && prior.meta.revision.checked_add(1) == Some(frame.meta.revision)
            && prior_raw
                .indices
                .iter()
                .map(|i| &i.scope)
                .eq(curr_raw.indices.iter().map(|i| &i.scope))
        {
            frame.patch = Some(frame.edits(session, prior)?);
        }
        Ok(Arc::new(frame))
    }

    fn edits(&self, session: &str, prior: &Self) -> Result<UiRowFrame, UiFfiError> {
        let prior_raw = prior.raw.as_ref().ok_or_else(invalid)?;
        let curr_raw = self.raw.as_ref().ok_or_else(invalid)?;
        let mut header = String::new();
        let mut from = 0;
        let mut lists = Vec::with_capacity(curr_raw.indices.len());
        for (i, (before, after)) in prior_raw.indices.iter().zip(&curr_raw.indices).enumerate() {
            let plan = before.indexed.segments(&after.indexed, |old, new| {
                prior_raw.full.json[before.spans[*old].clone()]
                    == curr_raw.full.json[after.spans[*new].clone()]
            });
            let mut runs = Vec::with_capacity(plan.len());
            for segment in plan {
                runs.push(match segment {
                    ListSegment::Copy { start, len } => UiRowRun {
                        start: Some(size(start)?),
                        count: size(len)?,
                        json: None,
                    },
                    ListSegment::Values(values) => {
                        let mut json = String::from("[");
                        for (n, row) in values.iter().enumerate() {
                            if n > 0 {
                                json.push(',');
                            }
                            json.push_str(&curr_raw.full.json[after.spans[**row].clone()]);
                        }
                        json.push(']');
                        UiRowRun {
                            start: None,
                            count: size(values.len())?,
                            json: Some(json),
                        }
                    }
                });
            }
            lists.push(UiRowBatch {
                column: i.checked_sub(1).map(size).transpose()?,
                before_count: size(before.indexed.rows().len())?,
                after_count: size(after.indexed.rows().len())?,
                runs,
            });
        }
        // JSON object order is immaterial. Walk the byte ranges in wire order.
        let mut spans: Vec<_> = curr_raw
            .indices
            .iter()
            .filter_map(Index::contents)
            .collect();
        spans.sort_unstable_by_key(|range| range.start);
        for range in spans {
            header.push_str(
                curr_raw
                    .full
                    .json
                    .get(from..range.start)
                    .ok_or_else(invalid)?,
            );
            from = range.end;
        }
        header.push_str(&curr_raw.full.json[from..]);
        let snapshot = UiSnapshotEnvelope {
            json: header,
            decision_json: None,
            ..curr_raw.full
        };
        Ok(UiRowFrame {
            session_id: session.into(),
            base: Some(prior_raw.full.revision),
            snapshot,
            lists,
        })
    }

    /// Zero-double-parse R1 typed frame builder for `ViewSnapshot`.
    pub(super) fn from_typed_view(
        meta: FrameMeta,
        mut view: ViewSnapshot,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let root_rows = std::mem::take(&mut view.rows);
        let mut extracted_cols: Vec<(Scope, Vec<ViewRow>)> = Vec::new();
        if let Some(nav) = view.column_navigator.as_mut() {
            extracted_cols.reserve(nav.columns.len());
            for col in &mut nav.columns {
                let dir_key = col
                    .directory_key
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(UiFfiError::serialization)?;
                let scope = Scope::Column(
                    size(col.column_index)?,
                    col.path.clone(),
                    col.generation,
                    dir_key,
                );
                let rows = std::mem::take(&mut col.rows);
                extracted_cols.push((scope, rows));
            }
        }

        let prior_typed = old
            .filter(|p| p.meta.generation == meta.generation)
            .and_then(|p| match p.typed.as_ref().map(|t| &t.data) {
                Some(TypedData::View { lists, .. }) => Some((p.meta.revision, lists)),
                _ => None,
            });

        let expected_len = 1 + extracted_cols.len();
        let can_patch = prior_typed.is_some_and(|(prior_rev, prior_lists)| {
            prior_rev.checked_add(1) == Some(meta.revision)
                && prior_lists.len() == expected_len
                && prior_lists[0].scope == Scope::View
                && prior_lists[1..]
                    .iter()
                    .zip(&extracted_cols)
                    .all(|(old_list, (scope, _))| old_list.scope == *scope)
        });

        let (lists, patch) = if can_patch {
            let (prior_rev, prior_lists) = prior_typed.expect("checked can_patch");
            let mut next_lists = Vec::with_capacity(expected_len);
            let mut batches = Vec::with_capacity(expected_len);

            let (next_root, root_segs) = prior_lists[0].advance(root_rows)?;
            batches.push(segments_to_batch(
                None,
                prior_lists[0].len(),
                next_root.rows(),
                &root_segs,
            )?);
            next_lists.push(next_root);

            for (col_pos, ((_, col_rows), prior_col)) in extracted_cols
                .into_iter()
                .zip(&prior_lists[1..])
                .enumerate()
            {
                let (next_col, col_segs) = prior_col.advance(col_rows)?;
                batches.push(segments_to_batch(
                    Some(size(col_pos)?),
                    prior_col.len(),
                    next_col.rows(),
                    &col_segs,
                )?);
                next_lists.push(next_col);
            }

            // Header has empty `rows: []` and empty `columns[i].rows: []` -> tiny JSON!
            let header_json = serialize_presized(&view, 2048)?;
            let patch = UiRowFrame {
                session_id: session.into(),
                base: Some(prior_rev),
                snapshot: meta.into_envelope(header_json),
                lists: batches,
            };
            (next_lists, Some(patch))
        } else {
            let mut next_lists = Vec::with_capacity(expected_len);
            next_lists.push(TypedRowList::initial(Scope::View, root_rows)?);
            for (scope, col_rows) in extracted_cols {
                next_lists.push(TypedRowList::initial(scope, col_rows)?);
            }
            (next_lists, None)
        };

        Ok(Arc::new(Self {
            meta,
            raw: None,
            typed: Some(TypedFrameState {
                data: TypedData::View {
                    header: view,
                    lists,
                },
                full_cache: OnceLock::new(),
            }),
            patch,
        }))
    }

    /// Zero-double-parse R1 typed frame builder for `ActivitySnapshot`.
    pub(super) fn from_typed_activity(
        meta: FrameMeta,
        mut view: ActivitySnapshot,
        pending_work_directives: &[super::receipts::PendingWorkDirective<&ActivityWork>],
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let jobs_vec = std::mem::take(&mut view.jobs);
        let scope = Scope::Activity(view.node_id.clone(), view.workspace_id.clone());
        let pending_json =
            serde_json::to_string(pending_work_directives).map_err(UiFfiError::serialization)?;
        let pending_raw = RawValue::from_string(pending_json).map_err(UiFfiError::serialization)?;

        let prior_typed = old
            .filter(|p| p.meta.generation == meta.generation)
            .and_then(|p| match p.typed.as_ref().map(|t| &t.data) {
                Some(TypedData::Activity { jobs, .. }) => Some((p.meta.revision, jobs)),
                _ => None,
            });

        let can_patch = prior_typed.is_some_and(|(prior_rev, prior_jobs)| {
            prior_rev.checked_add(1) == Some(meta.revision) && prior_jobs.scope == scope
        });

        let (jobs_list, patch) = if can_patch {
            let (prior_rev, prior_jobs) = prior_typed.expect("checked can_patch");
            let (next_jobs, segs) = prior_jobs.advance(jobs_vec)?;
            let batch = segments_to_batch(None, prior_jobs.len(), next_jobs.rows(), &segs)?;
            let header_json = serialize_activity_wire(&view, &[], &pending_raw)?;
            let patch = UiRowFrame {
                session_id: session.into(),
                base: Some(prior_rev),
                snapshot: meta.into_envelope(header_json),
                lists: vec![batch],
            };
            (next_jobs, Some(patch))
        } else {
            let jobs = TypedRowList::initial(scope, jobs_vec)?;
            (jobs, None)
        };

        Ok(Arc::new(Self {
            meta,
            raw: None,
            typed: Some(TypedFrameState {
                data: TypedData::Activity {
                    header: view,
                    pending_work: pending_raw,
                    jobs: jobs_list,
                },
                full_cache: OnceLock::new(),
            }),
            patch,
        }))
    }

    /// Zero-double-parse R1 typed frame builder for combined `ManagementSnapshot`
    /// (portable across both Unix native driver and WASM/Electron portable core).
    pub(super) fn from_typed_management(
        meta: FrameMeta,
        node_id: String,
        workspace_id: String,
        subscriptions: SubscriptionOpsSnapshot,
        routes: RouteOpsSnapshot,
        mut activity: ActivitySnapshot,
        closed: bool,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let jobs_vec = std::mem::take(&mut activity.jobs);
        let scope = Scope::Activity(activity.node_id.clone(), activity.workspace_id.clone());

        let prior_typed = old
            .filter(|p| p.meta.generation == meta.generation)
            .and_then(|p| match p.typed.as_ref().map(|t| &t.data) {
                Some(TypedData::Management { jobs, .. }) => Some((p.meta.revision, jobs)),
                _ => None,
            });

        let can_patch = prior_typed.is_some_and(|(prior_rev, prior_jobs)| {
            prior_rev.checked_add(1) == Some(meta.revision) && prior_jobs.scope == scope
        });

        let (jobs_list, patch) = if can_patch {
            let (prior_rev, prior_jobs) = prior_typed.expect("checked can_patch");
            let (next_jobs, segs) = prior_jobs.advance(jobs_vec)?;
            let batch = segments_to_batch(None, prior_jobs.len(), next_jobs.rows(), &segs)?;
            let header_json = serialize_management_wire(
                &node_id,
                &workspace_id,
                &subscriptions,
                &routes,
                &activity,
                &[],
                closed,
            )?;
            let patch = UiRowFrame {
                session_id: session.into(),
                base: Some(prior_rev),
                snapshot: meta.into_envelope(header_json),
                lists: vec![batch],
            };
            (next_jobs, Some(patch))
        } else {
            let jobs = TypedRowList::initial(scope, jobs_vec)?;
            (jobs, None)
        };

        Ok(Arc::new(Self {
            meta,
            raw: None,
            typed: Some(TypedFrameState {
                data: TypedData::Management {
                    node_id,
                    workspace_id,
                    subscriptions,
                    routes,
                    activity_header: activity,
                    jobs: jobs_list,
                    closed,
                },
                full_cache: OnceLock::new(),
            }),
            patch,
        }))
    }

    fn read(&self, session: &str, cursor: Option<u64>) -> UiRowFrame {
        if let Some(patch) = &self.patch
            && patch.base == cursor
        {
            return patch.clone();
        }
        UiRowFrame {
            session_id: session.into(),
            base: None,
            snapshot: self.materialize_full_for_read(),
            lists: vec![],
        }
    }
}

pub(super) fn updates(
    mut views: Views,
    session: Arc<str>,
) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
    views.mark_changed();
    Box::pin(stream::unfold(
        (views, session, None),
        |(mut views, session, base)| async move {
            views.changed().await.ok()?;
            let frame = views.borrow_and_update().clone()?;
            let value = frame.read(&session, base);
            Some((Ok(value), (views, session, Some(frame.meta.revision))))
        },
    ))
}

#[cfg(test)]
mod tests;
