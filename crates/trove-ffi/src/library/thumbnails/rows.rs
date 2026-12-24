//! Pure visible-row identity, ordering, preemption and retry policy.
use super::{LibraryThumbnailPhase as Phase, LibraryThumbnailRow};
use crate::library::{LibraryEntry, LibraryError, LibraryItemKind, LibraryMetric, directory};
use rust_state::{Context, Feature, Input, Step, TaskId};

pub(in crate::library) type Result<T> = std::result::Result<T, LibraryError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Row {
    pub id: u64,
    pub source: LibraryEntry,
    pub phase: Phase,
    pub error: Option<LibraryError>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Window {
    pub epoch: u64,
    pub rows: Vec<Row>,
    pub closing: bool,
    finished: bool,
    next_row: u64,
    slot: Slot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Intent {
    Visible(Vec<LibraryEntry>),
    Validated(Result<directory::Rows>),
    Prepare,
    Foreground,
    YieldLast,
    OutputClosed(u64),
    Withdraw,
    Settled(TaskId),
    Drained,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Prepare {
    pub row: u64,
    pub source: LibraryEntry,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Slot {
    #[default]
    Idle,
    Preparing(TaskId, u64),
    Draining,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Prepared {
    pub row: u64,
    pub source: LibraryEntry,
    pub result: Result<()>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fact {
    Retire(u64, LibraryError),
    Rejected(LibraryError),
    Ready(u64),
}

type Decisions<'a> = Context<'a, Prepare, Fact>;

impl Window {
    pub(super) fn admit(&self, entries: &[LibraryEntry]) -> Result<()> {
        validate_entries(entries)?;
        if self.closing {
            return Err(LibraryError::Busy);
        }
        Ok(())
    }

    fn install(&mut self, entries: &[LibraryEntry], cx: &mut Decisions<'_>) -> Result<()> {
        self.admit(entries)?;
        let same = self.rows.len() == entries.len()
            && self
                .rows
                .iter()
                .zip(entries)
                .all(|(a, b)| same_source(&a.source, b));
        let epoch = if same {
            self.epoch
        } else {
            self.epoch.checked_add(1).ok_or(LibraryError::Worker)?
        };
        let new_count = entries
            .iter()
            .filter(|entry| !self.rows.iter().any(|row| same_source(&row.source, entry)))
            .count() as u64;
        self.next_row
            .checked_add(new_count)
            .ok_or(LibraryError::Worker)?;

        let mut old = std::mem::take(&mut self.rows);
        for source in entries {
            let row =
                if let Some(index) = old.iter().position(|row| same_source(&row.source, source)) {
                    let mut row = old.remove(index);
                    row.source.clone_from(source);
                    // Only an explicit visible-window submission retries a failed row.
                    if row.phase == Phase::Failed {
                        row.phase = Phase::Pending;
                        row.error = None;
                    }
                    row
                } else {
                    self.next_row += 1;
                    Row {
                        id: self.next_row,
                        source: source.clone(),
                        phase: Phase::Pending,
                        error: None,
                    }
                };
            self.rows.push(row);
        }
        for row in old {
            self.retire(row, cx);
        }
        // A newly visible row above an in-flight prefetch has priority.
        if let Slot::Preparing(_, active) = self.slot
            && self
                .rows
                .iter()
                .take_while(|row| row.id != active)
                .any(|row| matches!(row.phase, Phase::Pending | Phase::Yielded))
        {
            self.cancel(active, cx);
            if let Some(row) = self.rows.iter_mut().find(|row| row.id == active) {
                row.phase = Phase::Yielded;
            }
        }
        self.epoch = epoch;
        self.finished = false;
        Ok(())
    }

    fn retire(&mut self, row: Row, cx: &mut Decisions<'_>) {
        self.cancel(row.id, cx);
        if row.phase == Phase::Ready {
            cx.fact(Fact::Retire(row.id, LibraryError::Cancelled));
        }
    }

    fn cancel(&mut self, id: u64, cx: &mut Decisions<'_>) {
        if let Slot::Preparing(task, row) = self.slot
            && row == id
        {
            self.slot = Slot::Draining;
            cx.drain(task);
        }
    }

    fn fail(&mut self, id: u64, error: LibraryError, cx: &mut Decisions<'_>) {
        self.cancel(id, cx);
        if let Some(row) = self.rows.iter_mut().find(|row| row.id == id) {
            if row.phase == Phase::Ready {
                cx.fact(Fact::Retire(id, error));
            }
            row.phase = Phase::Failed;
            row.error = Some(error);
        }
    }
}

impl Feature for Window {
    type Intent = Intent;
    type Work = Prepare;
    type Reply = Prepared;
    // Row identifiers never recur, including after a withdrawal of the same
    // file. The live row retains the full file identity, not its display name.
    type ExpectedReply = u64;

    fn expected(work: &Prepare) -> u64 {
        work.row
    }

    fn accepts(&self, id: TaskId, expected: &u64, reply: &Prepared) -> bool {
        self.slot == Slot::Preparing(id, *expected)
            && reply.row == *expected
            && self.rows.iter().any(|row| {
                row.id == *expected
                    && row.phase == Phase::Preparing
                    && same_source(&row.source, &reply.source)
            })
    }
    type Fact = Fact;
    type View = Vec<LibraryThumbnailRow>;
    type Metric = LibraryMetric;
    const SCHEMA: &'static str = "trove.library.thumbnails.v2";

    fn view(&self) -> Self::View {
        self.rows
            .iter()
            .map(|row| LibraryThumbnailRow {
                source: row.source.clone(),
                phase: row.phase,
                error: row.error,
            })
            .collect()
    }

    fn metrics(
        &self,
        _: &Input<Intent, Self::Reply>,
        step: &Step<Prepare, Fact>,
    ) -> Vec<LibraryMetric> {
        step.facts
            .iter()
            .filter_map(|fact| {
                matches!(fact, Fact::Ready(_)).then_some(LibraryMetric::ThumbnailReady)
            })
            .collect()
    }

    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Decisions<'_>) {
        use Input::{Receive, Send};
        match input {
            Send(Intent::Visible(entries)) => {
                if let Err(error) = self.install(entries, cx) {
                    cx.fact(Fact::Rejected(error));
                }
            }
            Send(Intent::Validated(Ok(rows))) => {
                for (id, result) in rows {
                    match result {
                        Ok(source) => {
                            if let Some(row) = self.rows.iter_mut().find(|row| row.id == *id) {
                                if same_source(&row.source, source) {
                                    row.source.clone_from(source);
                                } else {
                                    self.fail(*id, LibraryError::VersionChanged, cx);
                                }
                            }
                        }
                        Err(error) => self.fail(*id, *error, cx),
                    }
                }
            }
            Send(Intent::Validated(Err(error))) => {
                for index in 0..self.rows.len() {
                    self.fail(self.rows[index].id, *error, cx);
                }
            }
            Send(Intent::OutputClosed(id)) => self.fail(*id, LibraryError::Closed, cx),
            Send(Intent::Prepare) => {
                if self.slot == Slot::Idle
                    && let Some(row) = self
                        .rows
                        .iter_mut()
                        .find(|row| matches!(row.phase, Phase::Pending | Phase::Yielded))
                {
                    let id = cx.run(Prepare {
                        row: row.id,
                        source: row.source.clone(),
                    });
                    self.slot = Slot::Preparing(id, row.id);
                    row.phase = Phase::Preparing;
                }
            }
            Send(Intent::Foreground) => {
                if let Slot::Preparing(_, row) = self.slot {
                    self.cancel(row, cx);
                }
                for row in &mut self.rows {
                    if matches!(row.phase, Phase::Pending | Phase::Preparing) {
                        row.phase = Phase::Yielded;
                    }
                }
            }
            Send(Intent::YieldLast) => {
                if let Some(row) = self
                    .rows
                    .iter_mut()
                    .rev()
                    .find(|row| row.phase == Phase::Ready)
                {
                    row.phase = Phase::Yielded;
                    cx.fact(Fact::Retire(row.id, LibraryError::Cancelled));
                }
            }
            Send(Intent::Withdraw) => {
                if !self.closing && !self.finished {
                    self.closing = true;
                    self.epoch = self.epoch.saturating_add(1);
                    for row in std::mem::take(&mut self.rows) {
                        self.retire(row, cx);
                    }
                }
            }
            Send(Intent::Settled(id)) => {
                if cx.drained(*id) {
                    self.slot = Slot::Idle;
                }
            }
            Send(Intent::Drained) => {
                if self.closing && self.slot == Slot::Idle {
                    self.closing = false;
                    self.finished = true;
                }
            }
            Receive { reply, .. } => {
                if let Slot::Preparing(_, id) = self.slot {
                    self.slot = Slot::Idle;
                    match &reply.result {
                        Ok(()) => {
                            if let Some(row) = self.rows.iter_mut().find(|row| row.id == id) {
                                row.phase = Phase::Ready;
                                cx.fact(Fact::Ready(id));
                            }
                        }
                        Err(error) => self.fail(id, *error, cx),
                    }
                }
            }
        }
    }
}

pub(in crate::library) fn same_source(a: &LibraryEntry, b: &LibraryEntry) -> bool {
    a.item_id == b.item_id && a.entry_id == b.entry_id && a.kind == b.kind && a.file == b.file
}

pub(in crate::library) fn validate_entries(entries: &[LibraryEntry]) -> Result<()> {
    if entries.is_empty() || entries.len() > super::MAX_ROWS {
        return Err(LibraryError::InvalidInput);
    }
    for (index, entry) in entries.iter().enumerate() {
        if entry.kind != LibraryItemKind::File
            || entry.file.is_none()
            || entries[..index]
                .iter()
                .any(|other| other.item_id == entry.item_id && other.entry_id == entry.entry_id)
        {
            return Err(LibraryError::InvalidInput);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::thumbnails::tests::row;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;

    #[test]
    fn retired_thumbnail_cannot_replace_the_new_row_or_report_success() {
        let tape = TestStore::record(
            Window::default(),
            vec![],
            NonZeroUsize::new(24).unwrap(),
            |s| {
                let visible =
                    |s: &mut TestStore<Window>, name: &str, id: u64, cancel: Option<TaskId>| {
                        let source = row(name, None);
                        s.send(Intent::Visible(vec![source.clone()]), |e| {
                            if let Some(task) = cancel {
                                e.drain(task);
                                e.state.slot = Slot::Draining;
                            }
                            e.state.next_row = id;
                            e.state.epoch = id;
                            e.state.rows = vec![Row {
                                id,
                                source: source.clone(),
                                phase: Phase::Pending,
                                error: None,
                            }];
                            *e.view = vec![LibraryThumbnailRow {
                                source: source.clone(),
                                phase: Phase::Pending,
                                error: None,
                            }];
                        });
                        if let Some(task) = cancel {
                            s.send(Intent::Prepare, |_| {});
                            s.send(Intent::Settled(task), |e| {
                                e.drained(task);
                                e.state.slot = Slot::Idle;
                            });
                        }
                        s.send(Intent::Prepare, |e| {
                            let task = e.run(Prepare { row: id, source });
                            e.state.slot = Slot::Preparing(task, id);
                            e.state.rows[0].phase = Phase::Preparing;
                            e.view[0].phase = Phase::Preparing;
                            task
                        })
                    };
                let old = visible(s, "old", 1, None);
                let current = visible(s, "current", 2, Some(old));
                let result = |id, item, result| Prepared {
                    row: id,
                    source: row(item, None),
                    result,
                };
                s.late(old, result(1, "old", Ok(())));
                s.invalid_reply(current, result(1, "current", Ok(())));
                s.invalid_reply(current, result(2, "old", Err(LibraryError::Storage)));
                s.send(Intent::Foreground, |e| {
                    e.drain(current);
                    e.state.slot = Slot::Draining;
                    e.state.rows[0].phase = Phase::Yielded;
                    e.view[0].phase = Phase::Yielded;
                });
                s.late(current, result(2, "current", Err(LibraryError::Cancelled)));
                s.send(Intent::Settled(old), |_| {});
                s.send(Intent::Prepare, |_| {});
                s.send(Intent::Settled(current), |e| {
                    e.drained(current);
                    e.state.slot = Slot::Idle;
                });
                let retry = s.send(Intent::Prepare, |e| {
                    let task = e.run(Prepare {
                        row: 2,
                        source: row("current", None),
                    });
                    e.state.slot = Slot::Preparing(task, 2);
                    e.state.rows[0].phase = Phase::Preparing;
                    e.view[0].phase = Phase::Preparing;
                    task
                });
                s.receive(retry, result(2, "current", Ok(())), |e| {
                    e.state.slot = Slot::Idle;
                    e.state.rows[0].phase = Phase::Ready;
                    e.view[0].phase = Phase::Ready;
                    e.fact(Fact::Ready(2));
                    e.metric(LibraryMetric::ThumbnailReady);
                });
                s.send(Intent::Withdraw, |e| {
                    e.state.closing = true;
                    e.state.epoch = 3;
                    e.state.rows.clear();
                    e.view.clear();
                    e.fact(Fact::Retire(2, LibraryError::Cancelled));
                });
                s.send(Intent::Visible(vec![row("later", None)]), |e| {
                    e.fact(Fact::Rejected(LibraryError::Busy))
                });
                s.send(Intent::Drained, |e| {
                    e.state.closing = false;
                    e.state.finished = true;
                });
            },
        );
        assert!(tape.replay().unwrap().finished);
        assert_eq!(
            tape.metrics().collect::<Vec<_>>(),
            [(16, &LibraryMetric::ThumbnailReady)]
        );
    }
}
