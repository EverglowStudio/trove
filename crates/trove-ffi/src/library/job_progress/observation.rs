//! A subscription projects only Management's accepted facts for its own command.
//! Reopening creates a fresh sequence scope. Only the source decides completion.
use super::{LibraryError, LibraryJobProgress, Update};
use crate::library::LibraryMetric;
use rust_state::{Context, Feature, Input, Step};
use std::convert::Infallible;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Intent {
    Progress(LibraryJobProgress),
    Failed(LibraryError),
    End,
    Stop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Observation {
    command: String,
    last: Option<Update>,
    pub ended: bool,
}

impl Observation {
    pub fn new(command: String) -> Self {
        Self {
            command,
            last: None,
            ended: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fact {
    Publish,
    Failed,
}

impl Feature for Observation {
    type Intent = Intent;
    type Work = Infallible;
    type Reply = Infallible;
    type Fact = Fact;
    type View = Option<Update>;
    type Metric = LibraryMetric;
    const SCHEMA: &'static str = "trove.library.job-observation.v1";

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
        if self.ended {
            return;
        }
        let Input::Send(intent) = input else { return };
        let failure = match intent {
            Intent::Progress(job) if job.command_id != self.command => LibraryError::Integrity,
            Intent::Progress(job) => {
                if !matches!(&self.last, Some(Ok(previous)) if job.sequence <= previous.sequence) {
                    self.last = Some(Ok(job.clone()));
                    cx.fact(Fact::Publish);
                }
                return;
            }
            Intent::End | Intent::Stop => {
                self.ended = true;
                if *intent == Intent::Stop {
                    self.last = None;
                }
                return;
            }
            Intent::Failed(error) => *error,
        };
        self.last = Some(Err(failure));
        self.ended = true;
        cx.fact(Fact::Failed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::{LibraryJobPhase, LibraryJobTotalKind};
    use rust_state::TestStore;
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

    #[test]
    fn revocation_and_stop_are_terminal_but_do_not_infer_a_job_outcome() {
        for (intent, error) in [
            (Intent::Stop, None),
            (
                Intent::Failed(LibraryError::PermissionDenied),
                Some(LibraryError::PermissionDenied),
            ),
            (
                Intent::Progress(LibraryJobProgress {
                    command_id: "other-job".into(),
                    ..progress(9)
                }),
                Some(LibraryError::Integrity),
            ),
        ] {
            let tape = TestStore::record(
                Observation::new("test-job".into()),
                None,
                NonZeroUsize::new(6).unwrap(),
                |s| {
                    s.send(Intent::Progress(progress(7)), |e| {
                        *e.view = Some(Ok(progress(7)));
                        e.state.last = e.view.clone();
                        e.fact(Fact::Publish);
                    });
                    s.send(Intent::Progress(progress(7)), |_| {});
                    s.send(Intent::Progress(progress(6)), |_| {});
                    s.send(intent, |e| {
                        e.state.ended = true;
                        e.state.last = error.map(Err);
                        *e.view = error.map(Err);
                        if error.is_some() {
                            e.fact(Fact::Failed);
                            e.metric(LibraryMetric::JobObservationFailed);
                        }
                    });
                    s.send(Intent::Progress(progress(9)), |_| {});
                    s.send(Intent::End, |_| {});
                },
            );
            assert_eq!(tape.replay().unwrap().last, error.map(Err));
            assert_eq!(tape.metrics().count(), usize::from(error.is_some()));
        }
    }
}
