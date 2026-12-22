//! Owns media and close receipts. The Hub contains only comparable row decisions.
use super::{
    LibraryThumbnailsCloseReport, LibraryThumbnailsView, TroveLibraryThumbnail,
    output::Output,
    rows::{Fact, Intent, Prepare, Prepared, Result, Window},
};
use crate::library::{
    LibraryEntry, LibraryError,
    directory::{Directory, Rows},
    metrics::Sink,
};
use rust_state::{Admission, Effect, Hub, Input, TaskId};
use std::{collections::BTreeMap, sync::Arc};
use weft_core::CancellationToken;
use weft_core::task::{Completion, Owned};

pub(super) struct Active {
    pub task: TaskId,
    pub cancel: CancellationToken,
}

pub(in crate::library) struct Thumbnails {
    hub: Hub<Window>,
    metrics: Sink,
    pub(super) outputs: BTreeMap<u64, Arc<TroveLibraryThumbnail>>,
    pub(super) active: Option<Active>,
    pub(super) draining: Vec<Arc<Output>>,
    pub report: LibraryThumbnailsCloseReport,
    pub(super) media_failed: bool,
    pub done: Owned<LibraryThumbnailsCloseReport>,
    complete: Option<Completion<LibraryThumbnailsCloseReport>>,
}

impl Thumbnails {
    pub fn new(metrics: Sink) -> Self {
        let (complete, done) = Owned::channel(CancellationToken::new(), lost_report);
        Self {
            hub: Hub::new(Window::default()),
            metrics,
            outputs: BTreeMap::new(),
            active: None,
            draining: Vec::new(),
            report: empty_report(),
            media_failed: false,
            done,
            complete: Some(complete),
        }
    }

    pub(super) fn state(&self) -> &Window {
        self.hub.state()
    }

    pub fn view(&self, directory: &Directory) -> LibraryThumbnailsView {
        LibraryThumbnailsView {
            max_rows: super::MAX_ROWS as u32,
            visible_epoch: self.state().epoch,
            page_revision: directory.page.revision,
            validation_pending: directory.pending,
            closing: self.state().closing,
            rows: self.hub.view().clone(),
        }
    }

    fn apply(&mut self, intent: Intent) -> Result<Option<(TaskId, Prepare)>> {
        let transition =
            crate::library::metrics::apply(&mut self.hub, Input::Send(intent), &self.metrics);
        let mut run = None;
        for effect in transition.step.effects {
            match effect {
                Effect::Run { id, work } => run = Some((id, work)),
                Effect::Notify { .. } => unreachable!("row preparation requires a receipt"),
                Effect::Cancel { id } => {
                    if let Some(active) = &self.active
                        && active.task == id
                    {
                        active.cancel.cancel();
                    }
                }
            }
        }
        for fact in transition.step.facts {
            match fact {
                Fact::Retire(id, reason) => {
                    if let Some(output) = self.outputs.remove(&id) {
                        output.inner.seal(reason);
                        self.draining.push(output.inner.clone());
                    }
                }
                Fact::Rejected(error) => return Err(error),
                Fact::Ready(_) => unreachable!("only task replies can publish media"),
            }
        }
        Ok(run)
    }

    pub(super) fn install(&mut self, entries: Vec<LibraryEntry>) -> Result<u64> {
        if self.done.completed().is_some() && !self.report.operation_settled {
            return Err(LibraryError::Unavailable);
        }
        self.reap_outputs();
        self.apply(Intent::Visible(entries))?;
        // Existing observers retain the last completion when a new window starts.
        if self.done.completed().is_some() {
            let (complete, done) = Owned::channel(CancellationToken::new(), lost_report);
            self.complete = Some(complete);
            self.done = done;
            self.report = empty_report();
            self.media_failed = false;
        }
        Ok(self.state().epoch)
    }

    pub fn validated(&mut self, proof: Result<Rows>) {
        let _ = self.apply(Intent::Validated(proof));
    }

    pub fn withdraw(&mut self) {
        let _ = self.apply(Intent::Withdraw);
    }

    pub(super) fn foreground(&mut self) {
        let _ = self.apply(Intent::Foreground);
    }

    pub(super) fn prepare(&mut self) -> Option<(TaskId, Prepare)> {
        self.apply(Intent::Prepare).ok().flatten()
    }

    pub(super) fn failed(
        &mut self,
        id: TaskId,
        row: u64,
        source: LibraryEntry,
        error: LibraryError,
    ) {
        let _ = crate::library::metrics::apply(
            &mut self.hub,
            Input::Receive {
                id,
                reply: Prepared {
                    row,
                    source,
                    result: Err(error),
                },
            },
            &self.metrics,
        );
    }

    pub(super) fn adopt(&mut self, id: TaskId, output: Arc<TroveLibraryThumbnail>) -> bool {
        let reply = Prepared {
            row: output.inner.row,
            source: output.inner.source.clone(),
            result: Ok(()),
        };
        let transition = crate::library::metrics::apply(
            &mut self.hub,
            Input::Receive { id, reply },
            &self.metrics,
        );
        if transition.step.admission != Admission::Applied {
            return false;
        }
        let [Fact::Ready(row)] = transition.step.facts.as_slice() else {
            return false;
        };
        self.outputs.insert(*row, output);
        true
    }

    /// The worker has joined the operation and any discarded candidate.
    pub(super) fn settled(&mut self, task: TaskId) {
        if self
            .active
            .as_ref()
            .is_some_and(|active| active.task == task)
        {
            self.active = None;
        }
        if self.hub.draining().contains(&task) {
            let _ = self.apply(Intent::Settled(task));
        }
    }

    pub(super) fn yield_last(&mut self) -> Option<Arc<Output>> {
        let count = self.draining.len();
        let _ = self.apply(Intent::YieldLast);
        self.draining.get(count).cloned()
    }

    pub(super) fn reap_outputs(&mut self) -> bool {
        let closed: Vec<_> = self
            .outputs
            .iter()
            .filter_map(|(id, output)| {
                matches!(
                    output.inner.media.session.inner.snapshot().phase,
                    weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
                )
                .then_some(*id)
            })
            .collect();
        for id in &closed {
            let _ = self.apply(Intent::OutputClosed(*id));
        }
        !closed.is_empty()
    }

    pub fn publish_close(&mut self) {
        if let Some(complete) = self.complete.take() {
            complete.finish(self.report.clone());
        }
    }

    pub(super) fn finish_close(&mut self) {
        if self.state().closing
            && self.hub.pending().is_empty()
            && self.hub.draining().is_empty()
            && self.active.is_none()
            && self.draining.is_empty()
        {
            let _ = self.apply(Intent::Drained);
            self.report.media_drained = !self.media_failed;
            self.publish_close();
        }
    }
}

fn lost_report() -> LibraryThumbnailsCloseReport {
    LibraryThumbnailsCloseReport {
        first_error: Some(LibraryError::Worker),
        cleanup_errors: Vec::new(),
        operation_settled: false,
        media_drained: false,
    }
}

pub(in crate::library) fn empty_report() -> LibraryThumbnailsCloseReport {
    LibraryThumbnailsCloseReport {
        first_error: None,
        cleanup_errors: Vec::new(),
        operation_settled: true,
        media_drained: false,
    }
}

impl LibraryThumbnailsCloseReport {
    pub(in crate::library) fn record(&mut self, error: LibraryError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        } else if self.cleanup_errors.len() < 32 {
            self.cleanup_errors.push(error);
        }
    }
}
