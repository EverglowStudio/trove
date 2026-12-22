//! One immutable reset plus at most one validated edit plan per publication.
//! Only the writer builds indices. Readers copy runs, never compare keys or encode JSON.
use super::{UiFfiError, UiSnapshotEnvelope};
use futures::stream;
use rust_runtime::BoxStream;
use rust_state::{IndexedRows, ListSegment};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::{borrow::Cow, ops::Range, sync::Arc};
use tokio::sync::watch;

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

#[derive(Clone, Copy)]
pub(super) enum Layout {
    Plain,
    View,
    Activity,
    #[cfg(unix)]
    Management,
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
#[derive(PartialEq, Eq)]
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
            Some((frame.full.json.as_str(), frame.indices.get(i)?))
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

pub(super) type Views = watch::Receiver<Option<Arc<Frame>>>;
pub(super) type Sender = watch::Sender<Option<Arc<Frame>>>;

pub(super) struct Frame {
    pub full: UiSnapshotEnvelope,
    indices: Vec<Index>,
    patch: Option<UiRowFrame>,
}

impl Frame {
    pub fn new(
        snapshot: UiSnapshotEnvelope,
        layout: Layout,
        session: &str,
        old: Option<&Self>,
    ) -> Result<Arc<Self>, UiFfiError> {
        let old = old.filter(|prior| prior.full.generation == snapshot.generation);
        let indices = Index::read(&snapshot.json, layout, old)?;
        let mut frame = Self {
            full: snapshot,
            indices,
            patch: None,
        };
        if let Some(prior) = old
            && !frame.indices.is_empty()
            && prior.full.revision.checked_add(1) == Some(frame.full.revision)
            && prior
                .indices
                .iter()
                .map(|i| &i.scope)
                .eq(frame.indices.iter().map(|i| &i.scope))
        {
            frame.patch = Some(frame.edits(session, prior)?);
        }
        Ok(Arc::new(frame))
    }

    fn edits(&self, session: &str, prior: &Self) -> Result<UiRowFrame, UiFfiError> {
        let mut header = String::new();
        let mut from = 0;
        let mut lists = Vec::with_capacity(self.indices.len());
        for (i, (before, after)) in prior.indices.iter().zip(&self.indices).enumerate() {
            let plan = before.indexed.segments(&after.indexed, |old, new| {
                prior.full.json[before.spans[*old].clone()]
                    == self.full.json[after.spans[*new].clone()]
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
                            json.push_str(&self.full.json[after.spans[**row].clone()]);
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
        let mut spans: Vec<_> = self.indices.iter().filter_map(Index::contents).collect();
        spans.sort_unstable_by_key(|range| range.start);
        for range in spans {
            header.push_str(self.full.json.get(from..range.start).ok_or_else(invalid)?);
            from = range.end;
        }
        header.push_str(&self.full.json[from..]);
        let snapshot = UiSnapshotEnvelope {
            json: header,
            decision_json: None,
            ..self.full
        };
        Ok(UiRowFrame {
            session_id: session.into(),
            base: Some(prior.full.revision),
            snapshot,
            lists,
        })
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
            snapshot: self.full.clone(),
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
            Some((Ok(value), (views, session, Some(frame.full.revision))))
        },
    ))
}

#[cfg(test)]
mod tests;
