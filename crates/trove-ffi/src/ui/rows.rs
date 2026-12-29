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
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;
use trove_core::library::{
    ItemReadVersion, ItemVersion,
    views::{DirectoryKey, ViewAnchor, ViewLayout, ViewSourceKind},
};
#[cfg(test)]
use trove_ui::{ActivitySnapshot, ActivityWork, JobsBadge, ViewThisBatchState};
use trove_ui::{
    BatchViewOpenContext, ColumnAnchorRestoreSnapshot, ColumnState, JobRowState,
    ListColumnsLayoutSnapshot, MediaOpenTarget, RandomOrderRuleDescriptor, RefreshNotice,
    RenderedRowGroup, SearchUiState, SectionSnapshot, SortDirection, UiError, ViewCapabilities,
    ViewPhase, ViewRow, ViewSnapshot,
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
    pub(super) fn into_envelope(self, instance_id: &str, json: String) -> UiSnapshotEnvelope {
        UiSnapshotEnvelope {
            instance_id: instance_id.to_owned(),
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
    #[serde(with = "trove_ui::u64_decimal_serde")]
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

    fn keys_eq(&self, left: &&str, right: &&str) -> bool {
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

trait RowIdentity: Sized {
    type StoredKey: Clone + Eq + std::hash::Hash;
    type Extractor: KeyExtractor<Self::StoredKey> + Copy;

    fn extractor() -> Self::Extractor;
    fn to_stored_key(&self) -> Self::StoredKey;
    fn key_matches_stored(&self, stored: &Self::StoredKey) -> bool;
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

    fn key_matches_stored(&self, stored: &Self::StoredKey) -> bool {
        self.row_id == stored.as_str()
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

    fn key_matches_stored(&self, stored: &Self::StoredKey) -> bool {
        let l0 = stored.lengths[0] as usize;
        let l1 = stored.lengths[1] as usize;
        let l2 = stored.lengths[2] as usize;
        let fields = stored.fields.as_str();
        self.node_id.len() == l0
            && self.workspace_id.len() == l1
            && self.namespace.len() == l2
            && fields.len() == l0 + l1 + l2 + self.run_command_id.len()
            && fields[..l0] == *self.node_id
            && fields[l0..l0 + l1] == *self.workspace_id
            && fields[l0 + l1..l0 + l1 + l2] == *self.namespace
            && fields[l0 + l1 + l2..] == *self.run_command_id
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

const JSON_CHUNK_ROWS: usize = 16;

/// Immutable chunk of up to `JSON_CHUNK_ROWS` pre-serialized row JSON objects stored
/// contiguously (`row0,row1,...`) with exact per-row end offsets.
///
/// Enables zero-clone borrowed `&ViewSnapshot` / `&ActivitySnapshot` projection (P1-17):
/// - Initial frames stream the full JSON **once** into one pre-sized `Arc<String>` and store
///   zero-copy `Borrowed` chunk slices (eliminating both double-serialization AND `Vec` growth!).
/// - Incremental `advance` frames share untouched chunks in O(1) via `Arc::clone` and rebuild
///   only mutated 32-row chunks as `Owned`.
enum JsonRowChunk {
    Borrowed {
        backing: Arc<String>,
        base: u32,
        ends: Vec<u32>,
    },
    Owned {
        ends: Vec<u32>,
        json: String,
    },
}

impl JsonRowChunk {
    fn from_slice<V: Serialize>(rows: &[V], per_row_est: usize) -> Result<Arc<Self>, UiFfiError> {
        let mut buf = Vec::with_capacity(rows.len().saturating_mul(per_row_est).max(64));
        let mut ends = Vec::with_capacity(rows.len());
        for (idx, row) in rows.iter().enumerate() {
            if idx > 0 {
                buf.push(b',');
            }
            serde_json::to_writer(&mut buf, row).map_err(UiFfiError::serialization)?;
            ends.push(size(buf.len())?);
        }
        let json = String::from_utf8(buf).map_err(|_| invalid())?;
        Ok(Arc::new(Self::Owned { ends, json }))
    }

    fn from_borrowed(backing: Arc<String>, base: u32, ends: Vec<u32>) -> Arc<Self> {
        Arc::new(Self::Borrowed {
            backing,
            base,
            ends,
        })
    }

    fn len(&self) -> usize {
        match self {
            Self::Borrowed { ends, .. } | Self::Owned { ends, .. } => ends.len(),
        }
    }

    fn byte_len(&self) -> usize {
        self.as_bytes().len()
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned { json, .. } => json.as_bytes(),
            Self::Borrowed {
                backing,
                base,
                ends,
            } => match ends.last() {
                Some(&last) => &backing.as_bytes()[*base as usize..last as usize],
                None => b"",
            },
        }
    }

    fn row_bytes(&self, local_idx: usize) -> &[u8] {
        match self {
            Self::Owned { ends, json } => {
                let start = if local_idx == 0 {
                    0
                } else {
                    ends[local_idx - 1] as usize + 1
                };
                let end = ends[local_idx] as usize;
                &json.as_bytes()[start..end]
            }
            Self::Borrowed {
                backing,
                base,
                ends,
            } => {
                let start = if local_idx == 0 {
                    *base as usize
                } else {
                    ends[local_idx - 1] as usize + 1
                };
                let end = ends[local_idx] as usize;
                &backing.as_bytes()[start..end]
            }
        }
    }
}

/// Typed row list pairing structurally shared [`JsonRowChunk`]s with an R1
/// [`IndexedProjection`] over compact inline keys. Operates strictly on borrowed
/// `&[V]` slices so publication NEVER clones `ViewSnapshot` or `ViewRow` trees.
struct TypedRowList<V: RowIdentity> {
    scope: Scope,
    projection: Arc<IndexedProjection<V::Extractor, V::StoredKey>>,
    chunks: Vec<Arc<JsonRowChunk>>,
    len: usize,
    total_json_bytes: usize,
    _marker: std::marker::PhantomData<V>,
}

impl<V: RowIdentity> Clone for TypedRowList<V> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            projection: Arc::clone(&self.projection),
            chunks: self.chunks.clone(),
            len: self.len,
            total_json_bytes: self.total_json_bytes,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<V: RowIdentity + Serialize> TypedRowList<V> {
    fn estimate_row_bytes(rows: &[V], scratch: &mut Vec<u8>) -> usize {
        let Some(first) = rows.first() else {
            return 192;
        };
        scratch.clear();
        if serde_json::to_writer(&mut *scratch, first).is_ok() {
            scratch.len().saturating_add(12)
        } else {
            192
        }
    }

    fn from_borrowed_spans(
        scope: Scope,
        rows: &[V],
        backing: Arc<String>,
        spans: Vec<(u32, Vec<u32>)>,
    ) -> Result<Self, UiFfiError> {
        let keys: Vec<V::StoredKey> = rows.iter().map(RowIdentity::to_stored_key).collect();
        let projection =
            Arc::new(IndexedProjection::new(keys, V::extractor()).map_err(|_| invalid())?);
        let mut chunks = Vec::with_capacity(spans.len());
        let mut total_json_bytes = 0usize;
        for (base, ends) in spans {
            let chunk = JsonRowChunk::from_borrowed(Arc::clone(&backing), base, ends);
            if !chunks.is_empty() {
                total_json_bytes = total_json_bytes.saturating_add(1);
            }
            total_json_bytes = total_json_bytes.saturating_add(chunk.byte_len());
            chunks.push(chunk);
        }
        Ok(Self {
            scope,
            projection,
            chunks,
            len: rows.len(),
            total_json_bytes,
            _marker: std::marker::PhantomData,
        })
    }

    fn len(&self) -> usize {
        self.len
    }

    fn row_bytes(&self, index: usize) -> &[u8] {
        let chunk_idx = index / JSON_CHUNK_ROWS;
        let local_idx = index % JSON_CHUNK_ROWS;
        self.chunks[chunk_idx].row_bytes(local_idx)
    }

    fn write_json_array(&self, out: &mut Vec<u8>) {
        out.push(b'[');
        for (idx, chunk) in self.chunks.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            out.extend_from_slice(chunk.as_bytes());
        }
        out.push(b']');
    }

    #[cfg(test)]
    fn shares_index(&self, other: &Self) -> bool {
        self.projection.shares_index(&other.projection)
    }

    /// Advance from `self` to borrowed `next_rows` within a matching scope, returning
    /// the updated typed list (structurally sharing all untouched chunks) and its R1
    /// [`SliceSegment`] edit plan.
    fn advance(
        &self,
        next_rows: &[V],
        scratch: &mut Vec<u8>,
    ) -> Result<(Self, Vec<SliceSegment>), UiFfiError> {
        if self.len == next_rows.len() {
            let stored_keys = self.projection.rows();
            let mut same_order = true;
            let mut segments = Vec::new();
            let mut next_chunks: Option<Vec<Arc<JsonRowChunk>>> = None;
            let mut total_json_bytes = self.total_json_bytes;

            'chunks: for (chunk_idx, prior_chunk) in self.chunks.iter().enumerate() {
                let base = chunk_idx * JSON_CHUNK_ROWS;
                let count = prior_chunk.len();
                let mut chunk_dirty = false;
                for local_idx in 0..count {
                    let global_idx = base + local_idx;
                    let row = &next_rows[global_idx];
                    if !row.key_matches_stored(&stored_keys[global_idx]) {
                        same_order = false;
                        break 'chunks;
                    }
                    scratch.clear();
                    serde_json::to_writer(&mut *scratch, row).map_err(UiFfiError::serialization)?;
                    if scratch.as_slice() == prior_chunk.row_bytes(local_idx) {
                        push_copy(&mut segments, global_idx);
                    } else {
                        chunk_dirty = true;
                        push_insert(&mut segments, global_idx);
                    }
                }
                if chunk_dirty {
                    let vec = next_chunks.get_or_insert_with(|| {
                        let mut v = Vec::with_capacity(self.chunks.len());
                        v.extend(self.chunks[..chunk_idx].iter().cloned());
                        v
                    });
                    let per_row = (prior_chunk.byte_len() / count.max(1)).saturating_add(16);
                    let rebuilt =
                        JsonRowChunk::from_slice(&next_rows[base..base + count], per_row)?;
                    total_json_bytes = total_json_bytes
                        .saturating_sub(prior_chunk.byte_len())
                        .saturating_add(rebuilt.byte_len());
                    vec.push(rebuilt);
                } else if let Some(vec) = next_chunks.as_mut() {
                    vec.push(Arc::clone(prior_chunk));
                }
            }

            if same_order {
                return match next_chunks {
                    None => Ok((self.clone(), segments)),
                    Some(chunks) => Ok((
                        Self {
                            scope: self.scope.clone(),
                            projection: Arc::clone(&self.projection),
                            chunks,
                            len: next_rows.len(),
                            total_json_bytes,
                            _marker: std::marker::PhantomData,
                        },
                        segments,
                    )),
                };
            }
        }

        // Key order or length changed: validate uniqueness via R1 IndexedProjection,
        // serialize new chunks once, and diff against `self` via O(1) position lookup.
        let keys: Vec<V::StoredKey> = next_rows.iter().map(RowIdentity::to_stored_key).collect();
        let next_proj =
            Arc::new(IndexedProjection::new(keys, V::extractor()).map_err(|_| invalid())?);
        let per_row = Self::estimate_row_bytes(next_rows, scratch);
        let mut next_chunks = Vec::with_capacity(next_rows.len().div_ceil(JSON_CHUNK_ROWS));
        let mut total_json_bytes = 0usize;
        let mut segments = Vec::new();
        let mut global_idx = 0usize;

        for slice in next_rows.chunks(JSON_CHUNK_ROWS) {
            let mut buf = Vec::with_capacity(slice.len().saturating_mul(per_row).max(64));
            let mut ends = Vec::with_capacity(slice.len());
            for (local_idx, row) in slice.iter().enumerate() {
                if local_idx > 0 {
                    buf.push(b',');
                }
                let start = buf.len();
                serde_json::to_writer(&mut buf, row).map_err(UiFfiError::serialization)?;
                let end = buf.len();
                ends.push(size(end)?);
                match row.lookup_position(&self.projection) {
                    Some(old_idx) if self.row_bytes(old_idx) == &buf[start..end] => {
                        push_copy(&mut segments, old_idx);
                    }
                    _ => push_insert(&mut segments, global_idx),
                }
                global_idx += 1;
            }
            let json = String::from_utf8(buf).map_err(|_| invalid())?;
            if !next_chunks.is_empty() {
                total_json_bytes = total_json_bytes.saturating_add(1);
            }
            total_json_bytes = total_json_bytes.saturating_add(json.len());
            next_chunks.push(Arc::new(JsonRowChunk::Owned { ends, json }));
        }

        Ok((
            Self {
                scope: self.scope.clone(),
                projection: next_proj,
                chunks: next_chunks,
                len: next_rows.len(),
                total_json_bytes,
                _marker: std::marker::PhantomData,
            },
            segments,
        ))
    }
}

fn segments_to_batch<V: RowIdentity + Serialize>(
    column: Option<u32>,
    before_count: usize,
    next_list: &TypedRowList<V>,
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
                let est: usize = range
                    .clone()
                    .map(|idx| next_list.row_bytes(idx).len() + 1)
                    .sum();
                let mut buf = Vec::with_capacity(est.saturating_add(2));
                buf.push(b'[');
                for (offset, idx) in range.clone().enumerate() {
                    if offset > 0 {
                        buf.push(b',');
                    }
                    buf.extend_from_slice(next_list.row_bytes(idx));
                }
                buf.push(b']');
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
        after_count: size(next_list.len())?,
        runs,
    })
}

// ============================================================================
// Zero-Row-Clone Borrowed Headers & Single-Pass JSON Writers (View & Activity)
// ============================================================================

struct ColumnHeader {
    column_index: usize,
    title: String,
    path: Vec<String>,
    directory_key: Option<DirectoryKey>,
    directory_identity_key: String,
    generation: u64,
    selection: Option<String>,
    cursor: Option<String>,
    has_more: bool,
    prev_cursor: Option<String>,
    has_prev: bool,
    window_start_index: usize,
    resident_page_count: usize,
    anchor: Option<ViewAnchor>,
    loading: bool,
}

impl ColumnHeader {
    fn from_borrowed(col: &ColumnState) -> Self {
        let directory_identity_key = if col.directory_identity_key.is_empty() {
            trove_ui::column_directory_identity_key(col)
        } else {
            col.directory_identity_key.clone()
        };
        Self {
            column_index: col.column_index,
            title: col.title.clone(),
            path: col.path.clone(),
            directory_key: col.directory_key.clone(),
            directory_identity_key,
            generation: col.generation,
            selection: col.selection.clone(),
            cursor: col.cursor.clone(),
            has_more: col.has_more,
            prev_cursor: col.prev_cursor.clone(),
            has_prev: col.has_prev,
            window_start_index: col.window_start_index,
            resident_page_count: col.resident_page_count,
            anchor: col.anchor.clone(),
            loading: col.loading,
        }
    }
}

struct ColumnNavigatorHeader {
    breadcrumb_collapsed_ancestors: Vec<String>,
    visible_column_indices: Vec<usize>,
    columns: Vec<ColumnHeader>,
    inspector_file: Option<Box<ViewRow>>,
}

struct ViewHeader {
    session_id: String,
    view_id: String,
    title: String,
    source_kind: ViewSourceKind,
    generation: u64,
    revision: u64,
    read_version: Option<ItemReadVersion>,
    definition_version: Option<ItemVersion>,
    phase: ViewPhase,
    capabilities: ViewCapabilities,
    read_only_ceiling: bool,
    layout: ViewLayout,
    path: Vec<String>,
    active_sort_field: Option<String>,
    active_sort_direction: Option<SortDirection>,
    sections: Vec<SectionSnapshot>,
    rendered_groups: Vec<RenderedRowGroup>,
    selection: Option<String>,
    anchor: Option<ViewAnchor>,
    has_previous: bool,
    has_next: bool,
    resident_page_count: usize,
    total_rows: u64,
    pending_actions: Vec<String>,
    refresh_notice: Option<RefreshNotice>,
    search: SearchUiState,
    column_navigator: Option<ColumnNavigatorHeader>,
    column_anchor_restore: Option<ColumnAnchorRestoreSnapshot>,
    list_columns: ListColumnsLayoutSnapshot,
    resolved_media: Option<MediaOpenTarget>,
    media_error: Option<UiError>,
    last_refresh_error: Option<UiError>,
    batch_context: Option<BatchViewOpenContext>,
    random_order_rules: Vec<RandomOrderRuleDescriptor>,
}

impl ViewHeader {
    fn from_borrowed(view: &ViewSnapshot) -> Self {
        let column_navigator = view
            .column_navigator
            .as_ref()
            .map(|nav| ColumnNavigatorHeader {
                breadcrumb_collapsed_ancestors: nav.breadcrumb_collapsed_ancestors.clone(),
                visible_column_indices: nav.visible_column_indices.clone(),
                columns: nav
                    .columns
                    .iter()
                    .map(ColumnHeader::from_borrowed)
                    .collect(),
                inspector_file: nav.inspector_file.clone(),
            });
        Self {
            session_id: view.session_id.clone(),
            view_id: view.view_id.clone(),
            title: view.title.clone(),
            source_kind: view.source_kind,
            generation: view.generation,
            revision: view.revision,
            read_version: view.read_version.clone(),
            definition_version: view.definition_version.clone(),
            phase: view.phase.clone(),
            capabilities: view.capabilities.clone(),
            read_only_ceiling: view.read_only_ceiling,
            layout: view.layout,
            path: view.path.clone(),
            active_sort_field: view.active_sort_field.clone(),
            active_sort_direction: view.active_sort_direction,
            sections: view.sections.clone(),
            rendered_groups: view.rendered_groups.clone(),
            selection: view.selection.clone(),
            anchor: view.anchor.clone(),
            has_previous: view.has_previous,
            has_next: view.has_next,
            resident_page_count: view.resident_page_count,
            total_rows: view.total_rows,
            pending_actions: view.pending_actions.clone(),
            refresh_notice: view.refresh_notice.clone(),
            search: view.search.clone(),
            column_navigator,
            column_anchor_restore: view.column_anchor_restore.clone(),
            list_columns: view.list_columns.clone(),
            resolved_media: view.resolved_media.clone(),
            media_error: view.media_error.clone(),
            last_refresh_error: view.last_refresh_error.clone(),
            batch_context: view.batch_context.clone(),
            random_order_rules: view.random_order_rules.clone(),
        }
    }
}

#[cfg(test)]
struct ActivityHeader {
    node_id: String,
    workspace_id: String,
    can_control_jobs: bool,
    next_cursor: Option<String>,
    has_more: bool,
    status_filter: Option<String>,
    provider_filter: Option<String>,
    origin_filter: Option<String>,
    badge: JobsBadge,
    active_observation_counts: std::collections::BTreeMap<String, usize>,
    focused_run_command_id: Option<String>,
    view_this_batch: Option<ViewThisBatchState>,
    loading: bool,
    last_error: Option<UiError>,
    closed: bool,
}

#[cfg(test)]
impl ActivityHeader {
    fn from_borrowed(view: &ActivitySnapshot) -> Self {
        Self {
            node_id: view.node_id.clone(),
            workspace_id: view.workspace_id.clone(),
            can_control_jobs: view.can_control_jobs,
            next_cursor: view.next_cursor.clone(),
            has_more: view.has_more,
            status_filter: view.status_filter.clone(),
            provider_filter: view.provider_filter.clone(),
            origin_filter: view.origin_filter.clone(),
            badge: view.badge,
            active_observation_counts: view.active_observation_counts.clone(),
            focused_run_command_id: view.focused_run_command_id.clone(),
            view_this_batch: view.view_this_batch.clone(),
            loading: view.loading,
            last_error: view.last_error.clone(),
            closed: view.closed,
        }
    }
}

fn push_json_field<T: Serialize>(
    out: &mut Vec<u8>,
    first: &mut bool,
    key: &str,
    val: &T,
) -> Result<(), UiFfiError> {
    if !*first {
        out.push(b',');
    }
    *first = false;
    out.push(b'"');
    out.extend_from_slice(key.as_bytes());
    out.extend_from_slice(b"\":");
    serde_json::to_writer(&mut *out, val).map_err(UiFfiError::serialization)
}

fn push_raw_field(
    out: &mut Vec<u8>,
    first: &mut bool,
    key: &str,
    write_val: impl FnOnce(&mut Vec<u8>),
) {
    if !*first {
        out.push(b',');
    }
    *first = false;
    out.push(b'"');
    out.extend_from_slice(key.as_bytes());
    out.extend_from_slice(b"\":");
    write_val(out);
}

#[derive(Serialize)]
struct DefinitionVersionWrap<'a>(#[serde(with = "trove_ui::item_version_serde")] &'a ItemVersion);

#[derive(Serialize)]
struct ReadVersionWrap<'a>(
    #[serde(with = "trove_ui::item_read_version_serde")] &'a ItemReadVersion,
);

fn push_u64_string_field(out: &mut Vec<u8>, first: &mut bool, key: &str, val: u64) {
    push_raw_field(out, first, key, |buf| {
        buf.push(b'"');
        buf.extend_from_slice(val.to_string().as_bytes());
        buf.push(b'"');
    });
}

fn write_column_header_json(
    out: &mut Vec<u8>,
    col: &ColumnHeader,
    rows: Option<&TypedRowList<ViewRow>>,
) -> Result<(), UiFfiError> {
    out.push(b'{');
    let mut first = true;
    push_json_field(out, &mut first, "column_index", &col.column_index)?;
    push_json_field(out, &mut first, "title", &col.title)?;
    push_json_field(out, &mut first, "path", &col.path)?;
    if let Some(dk) = &col.directory_key {
        push_json_field(out, &mut first, "directory_key", dk)?;
    }
    push_json_field(
        out,
        &mut first,
        "directory_identity_key",
        &col.directory_identity_key,
    )?;
    push_u64_string_field(out, &mut first, "generation", col.generation);
    push_raw_field(out, &mut first, "rows", |buf| match rows {
        Some(list) => list.write_json_array(buf),
        None => buf.extend_from_slice(b"[]"),
    });
    if let Some(sel) = &col.selection {
        push_json_field(out, &mut first, "selection", sel)?;
    }
    if let Some(cur) = &col.cursor {
        push_json_field(out, &mut first, "cursor", cur)?;
    }
    push_json_field(out, &mut first, "has_more", &col.has_more)?;
    if let Some(prev) = &col.prev_cursor {
        push_json_field(out, &mut first, "prev_cursor", prev)?;
    }
    push_json_field(out, &mut first, "has_prev", &col.has_prev)?;
    push_json_field(
        out,
        &mut first,
        "window_start_index",
        &col.window_start_index,
    )?;
    push_json_field(
        out,
        &mut first,
        "resident_page_count",
        &col.resident_page_count,
    )?;
    if let Some(anc) = &col.anchor {
        push_json_field(out, &mut first, "anchor", anc)?;
    }
    push_json_field(out, &mut first, "loading", &col.loading)?;
    out.push(b'}');
    Ok(())
}

fn serialize_view_header_json(
    header: &ViewHeader,
    root_rows: Option<&TypedRowList<ViewRow>>,
    col_rows: Option<&[TypedRowList<ViewRow>]>,
) -> Result<String, UiFfiError> {
    let extra_bytes = root_rows.map_or(0, |l| l.total_json_bytes)
        + col_rows.map_or(0, |cols| cols.iter().map(|c| c.total_json_bytes).sum());
    let mut out = Vec::with_capacity(2048usize.saturating_add(extra_bytes));
    out.push(b'{');
    let mut first = true;
    push_json_field(&mut out, &mut first, "session_id", &header.session_id)?;
    push_json_field(&mut out, &mut first, "view_id", &header.view_id)?;
    push_json_field(&mut out, &mut first, "title", &header.title)?;
    push_json_field(&mut out, &mut first, "source_kind", &header.source_kind)?;
    push_u64_string_field(&mut out, &mut first, "generation", header.generation);
    push_u64_string_field(&mut out, &mut first, "revision", header.revision);
    if let Some(rv) = &header.read_version {
        push_json_field(&mut out, &mut first, "read_version", &ReadVersionWrap(rv))?;
    }
    if let Some(dv) = &header.definition_version {
        push_json_field(
            &mut out,
            &mut first,
            "definition_version",
            &DefinitionVersionWrap(dv),
        )?;
    }
    push_json_field(&mut out, &mut first, "phase", &header.phase)?;
    push_json_field(&mut out, &mut first, "capabilities", &header.capabilities)?;
    push_json_field(
        &mut out,
        &mut first,
        "read_only_ceiling",
        &header.read_only_ceiling,
    )?;
    push_json_field(&mut out, &mut first, "layout", &header.layout)?;
    if !header.path.is_empty() {
        push_json_field(&mut out, &mut first, "path", &header.path)?;
    }
    if let Some(sf) = &header.active_sort_field {
        push_json_field(&mut out, &mut first, "active_sort_field", sf)?;
    }
    if let Some(sd) = &header.active_sort_direction {
        push_json_field(&mut out, &mut first, "active_sort_direction", sd)?;
    }
    push_json_field(&mut out, &mut first, "sections", &header.sections)?;
    if !header.rendered_groups.is_empty() {
        push_json_field(
            &mut out,
            &mut first,
            "rendered_groups",
            &header.rendered_groups,
        )?;
    }
    push_raw_field(&mut out, &mut first, "rows", |buf| match root_rows {
        Some(list) => list.write_json_array(buf),
        None => buf.extend_from_slice(b"[]"),
    });
    if let Some(sel) = &header.selection {
        push_json_field(&mut out, &mut first, "selection", sel)?;
    }
    if let Some(anc) = &header.anchor {
        push_json_field(&mut out, &mut first, "anchor", anc)?;
    }
    push_json_field(&mut out, &mut first, "has_previous", &header.has_previous)?;
    push_json_field(&mut out, &mut first, "has_next", &header.has_next)?;
    push_json_field(
        &mut out,
        &mut first,
        "resident_page_count",
        &header.resident_page_count,
    )?;
    push_json_field(&mut out, &mut first, "total_rows", &header.total_rows)?;
    push_json_field(
        &mut out,
        &mut first,
        "pending_actions",
        &header.pending_actions,
    )?;
    if let Some(rn) = &header.refresh_notice {
        push_json_field(&mut out, &mut first, "refresh_notice", rn)?;
    }
    push_json_field(&mut out, &mut first, "search", &header.search)?;
    if let Some(nav) = &header.column_navigator {
        if !first {
            out.push(b',');
        }
        first = false;
        out.extend_from_slice(b"\"column_navigator\":{");
        let mut nf = true;
        push_json_field(
            &mut out,
            &mut nf,
            "breadcrumb_collapsed_ancestors",
            &nav.breadcrumb_collapsed_ancestors,
        )?;
        push_json_field(
            &mut out,
            &mut nf,
            "visible_column_indices",
            &nav.visible_column_indices,
        )?;
        if !nf {
            out.push(b',');
        }
        out.extend_from_slice(b"\"columns\":[");
        for (idx, col) in nav.columns.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            let list = col_rows.and_then(|cols| cols.get(idx));
            write_column_header_json(&mut out, col, list)?;
        }
        out.push(b']');
        if let Some(insp) = &nav.inspector_file {
            push_json_field(&mut out, &mut nf, "inspector_file", insp)?;
        }
        out.push(b'}');
    }
    if let Some(car) = &header.column_anchor_restore {
        push_json_field(&mut out, &mut first, "column_anchor_restore", car)?;
    }
    push_json_field(&mut out, &mut first, "list_columns", &header.list_columns)?;
    if let Some(rm) = &header.resolved_media {
        push_json_field(&mut out, &mut first, "resolved_media", rm)?;
    }
    if let Some(me) = &header.media_error {
        push_json_field(&mut out, &mut first, "media_error", me)?;
    }
    if let Some(lre) = &header.last_refresh_error {
        push_json_field(&mut out, &mut first, "last_refresh_error", lre)?;
    }
    if let Some(bc) = &header.batch_context {
        push_json_field(&mut out, &mut first, "batch_context", bc)?;
    }
    if !header.random_order_rules.is_empty() {
        push_json_field(
            &mut out,
            &mut first,
            "random_order_rules",
            &header.random_order_rules,
        )?;
    }
    out.push(b'}');
    String::from_utf8(out).map_err(|_| invalid())
}

#[cfg(test)]
fn serialize_activity_header_json(
    header: &ActivityHeader,
    jobs: Option<&TypedRowList<JobRowState>>,
    pending_work: &RawValue,
) -> Result<String, UiFfiError> {
    let extra = jobs.map_or(0, |j| j.total_json_bytes) + pending_work.get().len();
    let mut out = Vec::with_capacity(1024usize.saturating_add(extra));
    out.push(b'{');
    let mut first = true;
    push_json_field(&mut out, &mut first, "node_id", &header.node_id)?;
    push_json_field(&mut out, &mut first, "workspace_id", &header.workspace_id)?;
    push_json_field(
        &mut out,
        &mut first,
        "can_control_jobs",
        &header.can_control_jobs,
    )?;
    push_raw_field(&mut out, &mut first, "jobs", |buf| match jobs {
        Some(list) => list.write_json_array(buf),
        None => buf.extend_from_slice(b"[]"),
    });
    if let Some(nc) = &header.next_cursor {
        push_json_field(&mut out, &mut first, "next_cursor", nc)?;
    }
    push_json_field(&mut out, &mut first, "has_more", &header.has_more)?;
    if let Some(sf) = &header.status_filter {
        push_json_field(&mut out, &mut first, "status_filter", sf)?;
    }
    if let Some(pf) = &header.provider_filter {
        push_json_field(&mut out, &mut first, "provider_filter", pf)?;
    }
    if let Some(of) = &header.origin_filter {
        push_json_field(&mut out, &mut first, "origin_filter", of)?;
    }
    push_json_field(&mut out, &mut first, "badge", &header.badge)?;
    push_json_field(
        &mut out,
        &mut first,
        "active_observation_counts",
        &header.active_observation_counts,
    )?;
    if let Some(focused) = &header.focused_run_command_id {
        push_json_field(&mut out, &mut first, "focused_run_command_id", focused)?;
    }
    if let Some(vtb) = &header.view_this_batch {
        push_json_field(&mut out, &mut first, "view_this_batch", vtb)?;
    }
    push_json_field(&mut out, &mut first, "loading", &header.loading)?;
    if let Some(err) = &header.last_error {
        push_json_field(&mut out, &mut first, "last_error", err)?;
    }
    push_json_field(&mut out, &mut first, "closed", &header.closed)?;
    push_raw_field(&mut out, &mut first, "pending_work", |buf| {
        buf.extend_from_slice(pending_work.get().as_bytes());
    });
    out.push(b'}');
    String::from_utf8(out).map_err(|_| invalid())
}

fn write_rows_array_with_spans<V: Serialize>(
    out: &mut Vec<u8>,
    rows: &[V],
) -> Result<Vec<(u32, Vec<u32>)>, UiFfiError> {
    out.push(b'[');
    let mut chunks = Vec::with_capacity(rows.len().div_ceil(JSON_CHUNK_ROWS));
    for (chunk_idx, slice) in rows.chunks(JSON_CHUNK_ROWS).enumerate() {
        if chunk_idx > 0 {
            out.push(b',');
        }
        let base = size(out.len())?;
        let mut ends = Vec::with_capacity(slice.len());
        for (local_idx, row) in slice.iter().enumerate() {
            if local_idx > 0 {
                out.push(b',');
            }
            serde_json::to_writer(&mut *out, row).map_err(UiFfiError::serialization)?;
            ends.push(size(out.len())?);
        }
        chunks.push((base, ends));
    }
    out.push(b']');
    Ok(chunks)
}

fn write_column_header_json_streaming(
    out: &mut Vec<u8>,
    col: &ColumnHeader,
    rows: &[ViewRow],
) -> Result<Vec<(u32, Vec<u32>)>, UiFfiError> {
    out.push(b'{');
    let mut first = true;
    push_json_field(out, &mut first, "column_index", &col.column_index)?;
    push_json_field(out, &mut first, "title", &col.title)?;
    push_json_field(out, &mut first, "path", &col.path)?;
    if let Some(dk) = &col.directory_key {
        push_json_field(out, &mut first, "directory_key", dk)?;
    }
    push_json_field(
        out,
        &mut first,
        "directory_identity_key",
        &col.directory_identity_key,
    )?;
    push_u64_string_field(out, &mut first, "generation", col.generation);
    if !first {
        out.push(b',');
    }
    first = false;
    out.extend_from_slice(b"\"rows\":");
    let spans = write_rows_array_with_spans(out, rows)?;
    if let Some(sel) = &col.selection {
        push_json_field(out, &mut first, "selection", sel)?;
    }
    if let Some(cur) = &col.cursor {
        push_json_field(out, &mut first, "cursor", cur)?;
    }
    push_json_field(out, &mut first, "has_more", &col.has_more)?;
    if let Some(prev) = &col.prev_cursor {
        push_json_field(out, &mut first, "prev_cursor", prev)?;
    }
    push_json_field(out, &mut first, "has_prev", &col.has_prev)?;
    push_json_field(
        out,
        &mut first,
        "window_start_index",
        &col.window_start_index,
    )?;
    push_json_field(
        out,
        &mut first,
        "resident_page_count",
        &col.resident_page_count,
    )?;
    if let Some(anc) = &col.anchor {
        push_json_field(out, &mut first, "anchor", anc)?;
    }
    push_json_field(out, &mut first, "loading", &col.loading)?;
    out.push(b'}');
    Ok(spans)
}

#[allow(clippy::type_complexity)]
fn serialize_view_full_and_spans(
    header: &ViewHeader,
    root_rows: &[ViewRow],
    col_rows: &[&[ViewRow]],
    est_bytes: usize,
) -> Result<(Arc<String>, Vec<(u32, Vec<u32>)>, Vec<Vec<(u32, Vec<u32>)>>), UiFfiError> {
    let mut out = Vec::with_capacity(2048usize.saturating_add(est_bytes));
    out.push(b'{');
    let mut first = true;
    push_json_field(&mut out, &mut first, "session_id", &header.session_id)?;
    push_json_field(&mut out, &mut first, "view_id", &header.view_id)?;
    push_json_field(&mut out, &mut first, "title", &header.title)?;
    push_json_field(&mut out, &mut first, "source_kind", &header.source_kind)?;
    push_u64_string_field(&mut out, &mut first, "generation", header.generation);
    push_u64_string_field(&mut out, &mut first, "revision", header.revision);
    if let Some(rv) = &header.read_version {
        push_json_field(&mut out, &mut first, "read_version", &ReadVersionWrap(rv))?;
    }
    if let Some(dv) = &header.definition_version {
        push_json_field(
            &mut out,
            &mut first,
            "definition_version",
            &DefinitionVersionWrap(dv),
        )?;
    }
    push_json_field(&mut out, &mut first, "phase", &header.phase)?;
    push_json_field(&mut out, &mut first, "capabilities", &header.capabilities)?;
    push_json_field(
        &mut out,
        &mut first,
        "read_only_ceiling",
        &header.read_only_ceiling,
    )?;
    push_json_field(&mut out, &mut first, "layout", &header.layout)?;
    if !header.path.is_empty() {
        push_json_field(&mut out, &mut first, "path", &header.path)?;
    }
    if let Some(sf) = &header.active_sort_field {
        push_json_field(&mut out, &mut first, "active_sort_field", sf)?;
    }
    if let Some(sd) = &header.active_sort_direction {
        push_json_field(&mut out, &mut first, "active_sort_direction", sd)?;
    }
    push_json_field(&mut out, &mut first, "sections", &header.sections)?;
    if !header.rendered_groups.is_empty() {
        push_json_field(
            &mut out,
            &mut first,
            "rendered_groups",
            &header.rendered_groups,
        )?;
    }
    if !first {
        out.push(b',');
    }
    first = false;
    out.extend_from_slice(b"\"rows\":");
    let root_spans = write_rows_array_with_spans(&mut out, root_rows)?;
    if let Some(sel) = &header.selection {
        push_json_field(&mut out, &mut first, "selection", sel)?;
    }
    if let Some(anc) = &header.anchor {
        push_json_field(&mut out, &mut first, "anchor", anc)?;
    }
    push_json_field(&mut out, &mut first, "has_previous", &header.has_previous)?;
    push_json_field(&mut out, &mut first, "has_next", &header.has_next)?;
    push_json_field(
        &mut out,
        &mut first,
        "resident_page_count",
        &header.resident_page_count,
    )?;
    push_json_field(&mut out, &mut first, "total_rows", &header.total_rows)?;
    push_json_field(
        &mut out,
        &mut first,
        "pending_actions",
        &header.pending_actions,
    )?;
    if let Some(rn) = &header.refresh_notice {
        push_json_field(&mut out, &mut first, "refresh_notice", rn)?;
    }
    push_json_field(&mut out, &mut first, "search", &header.search)?;
    let mut col_spans_all = Vec::with_capacity(col_rows.len());
    if let Some(nav) = &header.column_navigator {
        if !first {
            out.push(b',');
        }
        first = false;
        out.extend_from_slice(b"\"column_navigator\":{");
        let mut nf = true;
        push_json_field(
            &mut out,
            &mut nf,
            "breadcrumb_collapsed_ancestors",
            &nav.breadcrumb_collapsed_ancestors,
        )?;
        push_json_field(
            &mut out,
            &mut nf,
            "visible_column_indices",
            &nav.visible_column_indices,
        )?;
        if !nf {
            out.push(b',');
        }
        out.extend_from_slice(b"\"columns\":[");
        for (idx, col) in nav.columns.iter().enumerate() {
            if idx > 0 {
                out.push(b',');
            }
            let slice = col_rows.get(idx).copied().unwrap_or(&[]);
            col_spans_all.push(write_column_header_json_streaming(&mut out, col, slice)?);
        }
        out.push(b']');
        if let Some(insp) = &nav.inspector_file {
            push_json_field(&mut out, &mut nf, "inspector_file", insp)?;
        }
        out.push(b'}');
    }
    if let Some(car) = &header.column_anchor_restore {
        push_json_field(&mut out, &mut first, "column_anchor_restore", car)?;
    }
    push_json_field(&mut out, &mut first, "list_columns", &header.list_columns)?;
    if let Some(rm) = &header.resolved_media {
        push_json_field(&mut out, &mut first, "resolved_media", rm)?;
    }
    if let Some(me) = &header.media_error {
        push_json_field(&mut out, &mut first, "media_error", me)?;
    }
    if let Some(lre) = &header.last_refresh_error {
        push_json_field(&mut out, &mut first, "last_refresh_error", lre)?;
    }
    if let Some(bc) = &header.batch_context {
        push_json_field(&mut out, &mut first, "batch_context", bc)?;
    }
    if !header.random_order_rules.is_empty() {
        push_json_field(
            &mut out,
            &mut first,
            "random_order_rules",
            &header.random_order_rules,
        )?;
    }
    out.push(b'}');
    let full = Arc::new(String::from_utf8(out).map_err(|_| invalid())?);
    Ok((full, root_spans, col_spans_all))
}

#[cfg(test)]
#[allow(clippy::type_complexity)]
fn serialize_activity_full_and_spans(
    header: &ActivityHeader,
    jobs: &[JobRowState],
    pending_work: &RawValue,
    est_bytes: usize,
) -> Result<(Arc<String>, Vec<(u32, Vec<u32>)>), UiFfiError> {
    let mut out = Vec::with_capacity(
        1024usize
            .saturating_add(est_bytes)
            .saturating_add(pending_work.get().len()),
    );
    out.push(b'{');
    let mut first = true;
    push_json_field(&mut out, &mut first, "node_id", &header.node_id)?;
    push_json_field(&mut out, &mut first, "workspace_id", &header.workspace_id)?;
    push_json_field(
        &mut out,
        &mut first,
        "can_control_jobs",
        &header.can_control_jobs,
    )?;
    if !first {
        out.push(b',');
    }
    first = false;
    out.extend_from_slice(b"\"jobs\":");
    let spans = write_rows_array_with_spans(&mut out, jobs)?;
    if let Some(nc) = &header.next_cursor {
        push_json_field(&mut out, &mut first, "next_cursor", nc)?;
    }
    push_json_field(&mut out, &mut first, "has_more", &header.has_more)?;
    if let Some(sf) = &header.status_filter {
        push_json_field(&mut out, &mut first, "status_filter", sf)?;
    }
    if let Some(pf) = &header.provider_filter {
        push_json_field(&mut out, &mut first, "provider_filter", pf)?;
    }
    if let Some(of) = &header.origin_filter {
        push_json_field(&mut out, &mut first, "origin_filter", of)?;
    }
    push_json_field(&mut out, &mut first, "badge", &header.badge)?;
    push_json_field(
        &mut out,
        &mut first,
        "active_observation_counts",
        &header.active_observation_counts,
    )?;
    if let Some(focused) = &header.focused_run_command_id {
        push_json_field(&mut out, &mut first, "focused_run_command_id", focused)?;
    }
    if let Some(vtb) = &header.view_this_batch {
        push_json_field(&mut out, &mut first, "view_this_batch", vtb)?;
    }
    push_json_field(&mut out, &mut first, "loading", &header.loading)?;
    if let Some(err) = &header.last_error {
        push_json_field(&mut out, &mut first, "last_error", err)?;
    }
    push_json_field(&mut out, &mut first, "closed", &header.closed)?;
    push_raw_field(&mut out, &mut first, "pending_work", |buf| {
        buf.extend_from_slice(pending_work.get().as_bytes());
    });
    out.push(b'}');
    let full = Arc::new(String::from_utf8(out).map_err(|_| invalid())?);
    Ok((full, spans))
}

#[allow(clippy::large_enum_variant)]
enum TypedData {
    View {
        header: ViewHeader,
        lists: Vec<TypedRowList<ViewRow>>,
    },
    #[cfg(test)]
    Activity {
        header: ActivityHeader,
        pending_work: Box<RawValue>,
        jobs: TypedRowList<JobRowState>,
    },
}

impl TypedData {
    fn serialize_full(&self) -> Result<String, UiFfiError> {
        match self {
            Self::View { header, lists } => {
                let root = lists.first();
                let cols = if lists.len() > 1 {
                    Some(&lists[1..])
                } else {
                    None
                };
                serialize_view_header_json(header, root, cols)
            }
            #[cfg(test)]
            Self::Activity {
                header,
                pending_work,
                jobs,
            } => serialize_activity_header_json(header, Some(jobs), pending_work),
        }
    }
}

struct RawFrameState {
    full: UiSnapshotEnvelope,
    indices: Vec<Index>,
}

struct TypedFrameState {
    instance_id: Arc<str>,
    data: TypedData,
    initial_full: Option<Arc<String>>,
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
    pub(super) fn meta(&self) -> FrameMeta {
        self.meta
    }

    pub(super) fn instance_id(&self) -> &str {
        if let Some(raw) = &self.raw {
            &raw.full.instance_id
        } else {
            self.typed
                .as_ref()
                .expect("frame has either raw or typed state")
                .instance_id
                .as_ref()
        }
    }

    pub fn full_envelope(&self) -> UiSnapshotEnvelope {
        if let Some(raw) = &self.raw {
            return raw.full.clone();
        }
        let typed = self
            .typed
            .as_ref()
            .expect("frame has either raw or typed state");
        if let Some(initial) = &typed.initial_full {
            return self
                .meta
                .into_envelope(&typed.instance_id, (**initial).clone());
        }
        let json = typed
            .full_cache
            .get_or_init(|| {
                typed
                    .data
                    .serialize_full()
                    .expect("validated typed snapshot")
            })
            .clone();
        self.meta.into_envelope(&typed.instance_id, json)
    }

    pub(super) fn full_envelope_at_cursor(&self, event_cursor: u64) -> UiSnapshotEnvelope {
        let mut envelope = self.full_envelope();
        envelope.event_cursor = envelope.event_cursor.max(event_cursor);
        envelope
    }

    fn materialize_full_for_read(&self) -> UiSnapshotEnvelope {
        if let Some(raw) = &self.raw {
            return raw.full.clone();
        }
        let typed = self
            .typed
            .as_ref()
            .expect("frame has either raw or typed state");
        if let Some(initial) = &typed.initial_full {
            return self
                .meta
                .into_envelope(&typed.instance_id, (**initial).clone());
        }
        let json = match typed.full_cache.get() {
            Some(cached) => cached.clone(),
            None => typed
                .data
                .serialize_full()
                .expect("validated typed snapshot"),
        };
        self.meta.into_envelope(&typed.instance_id, json)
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
        let old = old.filter(|prior| {
            prior.meta.generation == snapshot.generation
                && prior.instance_id() == snapshot.instance_id
        });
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
            instance_id: curr_raw.full.instance_id.clone(),
            sequence: curr_raw.full.sequence,
            revision: curr_raw.full.revision,
            view_revision: curr_raw.full.view_revision,
            pending_revision: curr_raw.full.pending_revision,
            event_cursor: curr_raw.full.event_cursor,
            generation: curr_raw.full.generation,
            json: header,
            decision_json: None,
        };
        Ok(UiRowFrame {
            session_id: session.into(),
            base: Some(prior_raw.full.revision),
            snapshot,
            lists,
        })
    }

    /// Zero-clone, zero-double-parse R1 typed frame builder for borrowed `&ViewSnapshot` (P1-17).
    #[cfg(test)]
    pub(super) fn from_typed_view(
        meta: FrameMeta,
        view: &ViewSnapshot,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        Self::from_typed_view_with_instance(meta, view, session, session, old)
    }

    /// Zero-clone, zero-double-parse R1 typed frame builder separating UUIDv7 `instance_id`
    /// from logical `session` / `pane_id` while fencing delta patches on both `generation`
    /// and `instance_id`.
    pub(super) fn from_typed_view_with_instance(
        meta: FrameMeta,
        view: &ViewSnapshot,
        instance_id: &str,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let header = ViewHeader::from_borrowed(view);
        let mut extracted_cols: Vec<(Scope, &[ViewRow])> = Vec::new();
        if let Some(nav) = view.column_navigator.as_ref() {
            extracted_cols.reserve(nav.columns.len());
            for col in &nav.columns {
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
                extracted_cols.push((scope, col.rows.as_slice()));
            }
        }

        let prior_typed = old
            .filter(|p| p.meta.generation == meta.generation && p.instance_id() == instance_id)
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

        let mut scratch = Vec::with_capacity(512);
        let (lists, patch, initial_full) = if can_patch {
            let (prior_rev, prior_lists) = prior_typed.expect("checked can_patch");
            let mut next_lists = Vec::with_capacity(expected_len);
            let mut batches = Vec::with_capacity(expected_len);

            let (next_root, root_segs) = prior_lists[0].advance(&view.rows, &mut scratch)?;
            batches.push(segments_to_batch(
                None,
                prior_lists[0].len(),
                &next_root,
                &root_segs,
            )?);
            next_lists.push(next_root);

            for (col_pos, ((_, col_rows), prior_col)) in extracted_cols
                .into_iter()
                .zip(&prior_lists[1..])
                .enumerate()
            {
                let (next_col, col_segs) = prior_col.advance(col_rows, &mut scratch)?;
                batches.push(segments_to_batch(
                    Some(size(col_pos)?),
                    prior_col.len(),
                    &next_col,
                    &col_segs,
                )?);
                next_lists.push(next_col);
            }

            // Header has empty `rows: []` and empty `columns[i].rows: []` -> tiny JSON!
            let header_json = serialize_view_header_json(&header, None, None)?;
            let patch = UiRowFrame {
                session_id: session.into(),
                base: Some(prior_rev),
                snapshot: meta.into_envelope(instance_id, header_json),
                lists: batches,
            };
            (next_lists, Some(patch), None)
        } else {
            let mut est_bytes =
                view.rows
                    .len()
                    .saturating_mul(TypedRowList::<ViewRow>::estimate_row_bytes(
                        &view.rows,
                        &mut scratch,
                    ));
            let col_slices: Vec<&[ViewRow]> = extracted_cols
                .iter()
                .map(|(_, rows)| {
                    est_bytes = est_bytes.saturating_add(rows.len().saturating_mul(
                        TypedRowList::<ViewRow>::estimate_row_bytes(rows, &mut scratch),
                    ));
                    *rows
                })
                .collect();
            let (full_json, root_spans, col_spans_all) =
                serialize_view_full_and_spans(&header, &view.rows, &col_slices, est_bytes)?;
            let mut next_lists = Vec::with_capacity(expected_len);
            next_lists.push(TypedRowList::from_borrowed_spans(
                Scope::View,
                &view.rows,
                Arc::clone(&full_json),
                root_spans,
            )?);
            for ((scope, col_rows), col_spans) in extracted_cols.into_iter().zip(col_spans_all) {
                next_lists.push(TypedRowList::from_borrowed_spans(
                    scope,
                    col_rows,
                    Arc::clone(&full_json),
                    col_spans,
                )?);
            }
            (next_lists, None, Some(full_json))
        };

        Ok(Arc::new(Self {
            meta,
            raw: None,
            typed: Some(TypedFrameState {
                instance_id: Arc::from(instance_id),
                data: TypedData::View { header, lists },
                initial_full,
                full_cache: OnceLock::new(),
            }),
            patch,
        }))
    }

    /// Zero-clone, zero-double-parse R1 typed frame builder for borrowed `&ActivitySnapshot` (P1-17).
    #[cfg(test)]
    pub(super) fn from_typed_activity(
        meta: FrameMeta,
        view: &ActivitySnapshot,
        pending_work_directives: &[super::receipts::PendingWorkDirective<&ActivityWork>],
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        Self::from_typed_activity_with_instance(
            meta,
            view,
            pending_work_directives,
            session,
            session,
            old,
        )
    }

    /// Zero-clone, zero-double-parse R1 typed frame builder separating UUIDv7 `instance_id`
    /// from logical `session` / `pane_id` while fencing delta patches on both `generation`
    /// and `instance_id`.
    #[cfg(test)]
    pub(super) fn from_typed_activity_with_instance(
        meta: FrameMeta,
        view: &ActivitySnapshot,
        pending_work_directives: &[super::receipts::PendingWorkDirective<&ActivityWork>],
        instance_id: &str,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let header = ActivityHeader::from_borrowed(view);
        let scope = Scope::Activity(view.node_id.clone(), view.workspace_id.clone());
        let pending_json =
            serde_json::to_string(pending_work_directives).map_err(UiFfiError::serialization)?;
        let pending_raw = RawValue::from_string(pending_json).map_err(UiFfiError::serialization)?;

        let prior_typed = old
            .filter(|p| p.meta.generation == meta.generation && p.instance_id() == instance_id)
            .and_then(|p| match p.typed.as_ref().map(|t| &t.data) {
                Some(TypedData::Activity { jobs, .. }) => Some((p.meta.revision, jobs)),
                _ => None,
            });

        let can_patch = prior_typed.is_some_and(|(prior_rev, prior_jobs)| {
            prior_rev.checked_add(1) == Some(meta.revision) && prior_jobs.scope == scope
        });

        let mut scratch = Vec::with_capacity(512);
        let (jobs_list, patch, initial_full) = if can_patch {
            let (prior_rev, prior_jobs) = prior_typed.expect("checked can_patch");
            let (next_jobs, segs) = prior_jobs.advance(&view.jobs, &mut scratch)?;
            let batch = segments_to_batch(None, prior_jobs.len(), &next_jobs, &segs)?;
            let header_json = serialize_activity_header_json(&header, None, &pending_raw)?;
            let patch = UiRowFrame {
                session_id: session.into(),
                base: Some(prior_rev),
                snapshot: meta.into_envelope(instance_id, header_json),
                lists: vec![batch],
            };
            (next_jobs, Some(patch), None)
        } else {
            let est_bytes =
                view.jobs
                    .len()
                    .saturating_mul(TypedRowList::<JobRowState>::estimate_row_bytes(
                        &view.jobs,
                        &mut scratch,
                    ));
            let (full_json, spans) =
                serialize_activity_full_and_spans(&header, &view.jobs, &pending_raw, est_bytes)?;
            let jobs = TypedRowList::from_borrowed_spans(
                scope,
                &view.jobs,
                Arc::clone(&full_json),
                spans,
            )?;
            (jobs, None, Some(full_json))
        };

        Ok(Arc::new(Self {
            meta,
            raw: None,
            typed: Some(TypedFrameState {
                instance_id: Arc::from(instance_id),
                data: TypedData::Activity {
                    header,
                    pending_work: pending_raw,
                    jobs: jobs_list,
                },
                initial_full,
                full_cache: OnceLock::new(),
            }),
            patch,
        }))
    }

    pub(super) fn read(&self, session: &str, cursor: Option<u64>) -> UiRowFrame {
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

    pub(super) fn read_at_cursor(
        &self,
        session: &str,
        cursor: Option<u64>,
        event_cursor: u64,
    ) -> UiRowFrame {
        let mut frame = self.read(session, cursor);
        frame.snapshot.event_cursor = frame.snapshot.event_cursor.max(event_cursor);
        frame
    }
}

pub(super) fn updates_from_rx(
    views: Views,
    session: Arc<str>,
    initial_base: Option<u64>,
    revoked: Arc<AtomicBool>,
) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
    Box::pin(stream::unfold(
        (views, session, initial_base, revoked),
        |(mut views, session, base, revoked)| async move {
            if revoked.load(Ordering::Acquire) {
                return None;
            }
            views.changed().await.ok()?;
            if revoked.load(Ordering::Acquire) {
                return None;
            }
            let frame = views.borrow_and_update().clone()?;
            if revoked.load(Ordering::Acquire) {
                return None;
            }
            let value = frame.read(&session, base);
            Some((
                Ok(value),
                (views, session, Some(frame.meta.revision), revoked),
            ))
        },
    ))
}

#[cfg(test)]
mod tests;
