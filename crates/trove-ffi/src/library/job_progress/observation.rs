//! A subscription projects only Management's accepted facts for its own command.
//! Reopening creates a fresh sequence scope. Only the source decides completion.
use super::{LibraryError, LibraryJobProgress, Update};
use crate::library::LibraryMetric;
use rust_state::{Context, Feature, Input, Step, Subscription, Subscriptions, TaskId};
use std::convert::Infallible;
use trove_ui::management_ops::{ObservationGuard, ObservationWatermark};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Frame {
    Progress(ObservationWatermark, LibraryJobProgress),
    Failed(LibraryError),
    End,
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Intent {
    Watch(String),
    Receive(Subscription<String>, Frame),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Observation {
    watches: Subscriptions<String>,
    guard: ObservationGuard,
    last: Option<Update>,
}

impl Observation {
    pub fn watching(&self, source: &Subscription<String>) -> bool {
        self.watches.is_current(source)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fact {
    Observe(Subscription<String>),
    Publish,
    RefreshLifecycle,
    Failed,
}

impl Feature for Observation {
    type Intent = Intent;
    type Work = Infallible;
    type Reply = Infallible;
    type ExpectedReply = Infallible;
    fn expected(work: &Infallible) -> Infallible {
        match *work {}
    }
    fn accepts(&self, _: TaskId, _: &Infallible, reply: &Infallible) -> bool {
        match *reply {}
    }

    type Fact = Fact;
    type View = Option<Update>;
    type Metric = LibraryMetric;
    const SCHEMA: &'static str = "trove.library.job-observation.v3";

    fn view(&self) -> Self::View {
        self.last.clone()
    }

    fn metrics(
        &self,
        _: &Input<Intent, Infallible>,
        step: &Step<Infallible, Fact>,
    ) -> Vec<LibraryMetric> {
        if step.facts.contains(&Fact::Failed) {
            vec![LibraryMetric::JobObservationFailed]
        } else {
            vec![]
        }
    }

    fn reduce(&mut self, input: &Input<Intent, Infallible>, cx: &mut Context<Infallible, Fact>) {
        let Input::Send(intent) = input else { return };
        let (source, frame) = match intent {
            Intent::Watch(command) => {
                if let Some(source) = self.watches.reconcile([command.clone()]).start.pop() {
                    self.guard = ObservationGuard::default();
                    self.last = None;
                    cx.fact(Fact::Observe(source));
                }
                return;
            }
            Intent::Receive(source, frame) if self.watching(source) => (source, frame),
            Intent::Receive(..) => return,
        };
        match frame {
            Frame::Progress(mark, job)
                if job.command_id == source.key && job.sequence == mark.sequence =>
            {
                if self.guard.accept_distinct(mark) {
                    self.last = Some(Ok(job.clone()));
                    cx.fact(Fact::Publish);
                } else if self.guard.accept(mark) {
                    // The source may complete without incrementing the sample
                    // sequence. Only Activity needs this lifecycle metadata.
                    cx.fact(Fact::RefreshLifecycle);
                }
                return;
            }
            Frame::Progress(..) => self.last = Some(Err(LibraryError::Integrity)),
            Frame::Failed(error) => self.last = Some(Err(*error)),
            Frame::Stop => self.last = None,
            Frame::End => {}
        }
        let _ = self.watches.reconcile([]);
        if matches!(self.last, Some(Err(_))) {
            cx.fact(Fact::Failed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::{LibraryJobPhase, LibraryJobTotalKind};
    use rust_state::Recorder;
    use std::num::NonZeroUsize;

    fn progress(sequence: u64) -> LibraryJobProgress {
        LibraryJobProgress {
            command_id: "test-job".into(),
            sequence,
            bytes_done_total: 64,
            bytes_retried: 0,
            bytes_total: Some(128),
            total_kind: LibraryJobTotalKind::Exact,
            targets_done: 0,
            targets_known: 1,
            targets_final: false,
            restored: false,
            percent: Some(50),
            phase: LibraryJobPhase::Transfer,
        }
    }

    fn sample(generation: u64, sequence: u64) -> Frame {
        Frame::Progress(
            ObservationWatermark {
                generation,
                sequence,
                observation_id: format!("observer-{generation}"),
                ..ObservationWatermark::default()
            },
            progress(sequence),
        )
    }

    fn source(generation: u64) -> Subscription<String> {
        Subscription {
            key: "test-job".into(),
            generation,
        }
    }

    #[test]
    fn lifecycle_and_revocation_never_infer_a_job_outcome() {
        for (frame, expected, failed) in [
            (Frame::Stop, None, false),
            (Frame::End, Some(Ok(progress(7))), false),
            (
                Frame::Failed(LibraryError::PermissionDenied),
                Some(Err(LibraryError::PermissionDenied)),
                true,
            ),
            (
                Frame::Progress(
                    ObservationWatermark {
                        sequence: 9,
                        ..Default::default()
                    },
                    LibraryJobProgress {
                        command_id: "other-job".into(),
                        ..progress(9)
                    },
                ),
                Some(Err(LibraryError::Integrity)),
                true,
            ),
        ] {
            let mut tape = Recorder::new(Observation::default(), NonZeroUsize::new(8).unwrap());
            let open = tape.send(Intent::Watch("test-job".into()));
            assert_eq!(open.step.facts, [Fact::Observe(source(1))]);
            let first = tape.send(Intent::Receive(source(1), sample(1, 7)));
            assert_eq!(first.step.facts, [Fact::Publish]);
            assert_eq!(first.view, Some(Ok(progress(7))));
            for seq in [7, 6] {
                let stale = tape.send(Intent::Receive(source(1), sample(1, seq)));
                if seq == 7 {
                    assert_eq!(stale.step.facts, [Fact::RefreshLifecycle]);
                } else {
                    assert!(stale.step.facts.is_empty());
                }
                assert_eq!(stale.view, Some(Ok(progress(7))));
            }
            let closed = tape.send(Intent::Receive(source(1), frame));
            assert_eq!(closed.view, expected);
            assert_eq!(closed.step.facts.contains(&Fact::Failed), failed);
            let late = tape.send(Intent::Receive(source(1), sample(2, 8)));
            assert!(late.step.facts.is_empty());
            let tape = tape.finish();
            let state = tape.replay().unwrap();
            assert_eq!(state.last, expected);
            assert!(!state.watching(&source(1)));
            assert_eq!(tape.metrics().count(), usize::from(failed));
        }
    }

    #[test]
    fn stream_and_execution_generations_have_independent_watermarks() {
        let mut tape = Recorder::new(Observation::default(), NonZeroUsize::new(12).unwrap());
        let _ = tape.send(Intent::Watch("test-job".into()));
        let _ = tape.send(Intent::Receive(source(1), sample(9, 99)));
        let next = tape.send(Intent::Receive(source(1), sample(10, 1)));
        assert_eq!(next.view, Some(Ok(progress(1))));
        let retired = tape.send(Intent::Receive(source(1), sample(9, 100)));
        assert_eq!(retired.view, Some(Ok(progress(1))));
        let _ = tape.send(Intent::Receive(source(1), Frame::Stop));
        let reopen = tape.send(Intent::Watch("test-job".into()));
        assert_eq!(reopen.step.facts, [Fact::Observe(source(2))]);
        let late = tape.send(Intent::Receive(
            source(1),
            Frame::Failed(LibraryError::Closed),
        ));
        assert_eq!(late.view, None);
        let current = tape.send(Intent::Receive(source(2), sample(1, 0)));
        assert_eq!(current.step.facts, [Fact::Publish]);
        let _ = tape.send(Intent::Receive(source(2), Frame::End));
        assert_eq!(tape.finish().replay().unwrap().last, Some(Ok(progress(0))));
    }
}
