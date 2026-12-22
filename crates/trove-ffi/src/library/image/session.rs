//! Latest detail demand and source validation for one fixed selection.
use super::{
    DemandKind, ImageSourceMetadata, ImageViewport, LibraryError, LibraryImagePhase as Phase,
    LibraryImageView, Result,
};
use crate::library::LibraryMetric;
use rust_state::{Context, Feature, Input, Step, TaskId};

#[derive(Clone, Debug, PartialEq)]
pub(super) struct Preview {
    pub view: LibraryImageView,
    pub validation_generation: u64,
    task: Option<TaskId>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Intent {
    View(ImageViewport),
    Request {
        kind: DemandKind,
        preview_live: bool,
        details_live: usize,
    },
    Started(TaskId),
    SourceChanged,
    Validated(u64, Result<()>),
    Close(Option<LibraryError>),
    Closed(Option<LibraryError>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fact {
    RetireDetails,
    Seal(Option<LibraryError>),
    Invalidated(LibraryError),
    Rejected(LibraryError),
    Ready(DemandKind),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Decode {
    pub selection_id: u64,
    pub selected_page_revision: u64,
    pub kind: DemandKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Decoded {
    pub source: Decode,
    pub result: Result<(u64, ImageSourceMetadata)>,
}

type Decisions<'a> = Context<'a, Decode, Fact>;

impl Preview {
    pub fn new(selection_id: u64, selected_page_revision: u64) -> Self {
        Self {
            view: LibraryImageView {
                selection_id,
                selected_page_revision,
                view_epoch: 0,
                viewport: None,
                original_metadata: None,
                phase: Phase::Selected,
                pending_epoch: None,
                source_validation_pending: false,
                error: None,
            },
            validation_generation: 0,
            task: None,
        }
    }

    pub fn closing(&self) -> bool {
        matches!(
            self.view.phase,
            Phase::Closing | Phase::Failed | Phase::Closed
        )
    }

    fn ensure_open(&self) -> Result<()> {
        if self.closing() {
            Err(LibraryError::Closed)
        } else {
            Ok(())
        }
    }

    pub fn current_epoch(&self, epoch: u64) -> Result<()> {
        self.ensure_open()?;
        if epoch == 0 || epoch != self.view.view_epoch {
            return Err(LibraryError::Cancelled);
        }
        if self.view.viewport.is_none() {
            return Err(LibraryError::NotReady);
        }
        Ok(())
    }

    pub fn current_demand(&self, kind: DemandKind) -> Result<()> {
        self.ensure_open()?;
        if let DemandKind::Detail(epoch) = kind {
            self.current_epoch(epoch)?;
        }
        Ok(())
    }

    fn source(&self, kind: DemandKind) -> Decode {
        Decode {
            selection_id: self.view.selection_id,
            selected_page_revision: self.view.selected_page_revision,
            kind,
        }
    }

    pub fn admit_ready(&self, source: Decode, generation: u64) -> Result<()> {
        self.current_demand(source.kind)?;
        if self.source(source.kind) != source {
            return Err(LibraryError::Cancelled);
        }
        if self.view.source_validation_pending || generation != self.validation_generation {
            return Err(LibraryError::NotReady);
        }
        Ok(())
    }

    fn cancel(&mut self, cx: &mut Decisions<'_>) {
        cx.cancel_slot(&mut self.task);
        self.view.pending_epoch = None;
    }

    fn set_view(&mut self, viewport: &ImageViewport, cx: &mut Decisions<'_>) -> Result<()> {
        validate_view(viewport)?;
        self.ensure_open()?;
        if self.view.viewport.as_ref() == Some(viewport) {
            return Ok(());
        }
        self.view.view_epoch = self
            .view
            .view_epoch
            .checked_add(1)
            .ok_or(LibraryError::Worker)?;
        self.view.viewport = Some(viewport.clone());
        self.view.error = None;
        if self.view.phase == Phase::LoadingDetail {
            self.cancel(cx);
            self.view.phase = Phase::PreviewReady;
        }
        cx.fact(Fact::RetireDetails);
        Ok(())
    }

    fn request(
        &mut self,
        kind: DemandKind,
        preview_live: bool,
        details_live: usize,
        cx: &mut Decisions<'_>,
    ) -> Result<()> {
        self.ensure_open()?;
        if self.view.source_validation_pending {
            return Err(LibraryError::NotReady);
        }
        if let DemandKind::Detail(epoch) = kind {
            self.current_epoch(epoch)?;
            if self.view.original_metadata.is_none() {
                return Err(LibraryError::NotReady);
            }
        }
        if self.task.is_some() {
            return Err(LibraryError::Busy);
        }
        match kind {
            DemandKind::Preview if preview_live => return Err(LibraryError::Busy),
            DemandKind::Detail(_) if details_live >= 2 => return Err(LibraryError::Busy),
            DemandKind::Preview => self.view.phase = Phase::PreparingPreview,
            DemandKind::Detail(epoch) => {
                self.view.phase = Phase::LoadingDetail;
                self.view.pending_epoch = Some(epoch);
            }
        }
        self.task = Some(cx.run(self.source(kind)));
        self.view.error = None;
        Ok(())
    }

    fn seal(&mut self, reason: Option<LibraryError>, cx: &mut Decisions<'_>) {
        if self.closing() {
            return;
        }
        self.cancel(cx);
        self.view.phase = if reason.is_some_and(|e| e != LibraryError::Cancelled) {
            Phase::Failed
        } else {
            Phase::Closing
        };
        if reason.is_some() {
            self.view.error = reason;
        }
        cx.fact(Fact::Seal(reason));
    }
}

impl Feature for Preview {
    type Intent = Intent;
    type Reply = Decoded;
    type Work = Decode;
    type ExpectedReply = Decode;

    fn expected(work: &Decode) -> Decode {
        *work
    }

    fn accepts(&self, id: TaskId, expected: &Decode, reply: &Decoded) -> bool {
        self.task == Some(id)
            && expected == &reply.source
            && match reply.result {
                Ok((generation, _)) => self.admit_ready(reply.source, generation).is_ok(),
                Err(_) => true,
            }
    }
    type Fact = Fact;
    type View = LibraryImageView;
    type Metric = LibraryMetric;
    const SCHEMA: &'static str = "trove.library.preview.v2";

    fn view(&self) -> Self::View {
        self.view.clone()
    }
    fn metrics(
        &self,
        _: &Input<Intent, Self::Reply>,
        step: &Step<Decode, Fact>,
    ) -> Vec<LibraryMetric> {
        step.facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::Ready(DemandKind::Preview) => Some(LibraryMetric::PreviewReady),
                Fact::Ready(DemandKind::Detail(_)) => Some(LibraryMetric::DetailReady),
                _ => None,
            })
            .collect()
    }

    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Decisions<'_>) {
        use Input::{Receive, Send};
        match input {
            Send(Intent::View(view)) => {
                if let Err(error) = self.set_view(view, cx) {
                    cx.fact(Fact::Rejected(error));
                }
            }
            Send(Intent::Request {
                kind,
                preview_live,
                details_live,
            }) => {
                if let Err(error) = self.request(*kind, *preview_live, *details_live, cx) {
                    cx.fact(Fact::Rejected(error));
                }
            }
            Send(Intent::Started(id)) => {
                if self.task == Some(*id) {
                    self.view.pending_epoch = None;
                }
            }
            Send(Intent::SourceChanged) if !self.closing() => {
                if let Some(generation) = self.validation_generation.checked_add(1) {
                    self.validation_generation = generation;
                    self.view.source_validation_pending = true;
                } else {
                    cx.fact(Fact::Invalidated(LibraryError::Worker));
                    self.seal(Some(LibraryError::Worker), cx);
                }
            }
            Send(Intent::Validated(generation, result))
                if !self.closing()
                    && self.view.source_validation_pending
                    && self.validation_generation == *generation =>
            {
                match result {
                    Ok(()) => self.view.source_validation_pending = false,
                    Err(error) => {
                        cx.fact(Fact::Invalidated(*error));
                        self.seal(Some(*error), cx);
                    }
                }
            }
            Send(Intent::SourceChanged | Intent::Validated(..)) => {}
            Send(Intent::Close(reason)) => self.seal(*reason, cx),
            Send(Intent::Closed(error)) => {
                self.seal(*error, cx);
                self.view.phase = Phase::Closed;
                self.view.error = *error;
            }
            Receive { reply, .. } => {
                self.task = None;
                let kind = reply.source.kind;
                self.view.pending_epoch = None;
                match &reply.result {
                    Ok((_, metadata)) => {
                        self.view.original_metadata = Some(*metadata);
                        self.view.error = None;
                        cx.fact(Fact::Ready(kind));
                    }
                    Err(error) => self.view.error = Some(*error),
                }
                self.view.phase = if self.view.original_metadata.is_some() {
                    Phase::PreviewReady
                } else {
                    Phase::Selected
                };
            }
        }
    }
}
fn validate_view(view: &ImageViewport) -> Result<()> {
    // The same finite image pipeline admission limits also apply before metadata is known.
    if view.width == 0
        || view.height == 0
        || view.width > 4096
        || view.height > 4096
        || !view.zoom.is_finite()
        || !(1.0..=64.0).contains(&view.zoom)
        || !view.center_x.is_finite()
        || !(0.0..=1.0).contains(&view.center_x)
        || !view.center_y.is_finite()
        || !(0.0..=1.0).contains(&view.center_y)
    {
        return Err(LibraryError::InvalidInput);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;
    use std::num::NonZeroUsize;

    fn request(kind: DemandKind) -> Intent {
        Intent::Request {
            kind,
            preview_live: false,
            details_live: 0,
        }
    }

    fn viewport(center: f64) -> ImageViewport {
        ImageViewport {
            width: 640,
            height: 480,
            zoom: 2.0,
            center_x: center,
            center_y: 0.5,
        }
    }

    #[test]
    fn new_detail_replaces_only_the_old_region_and_ignores_its_late_success() {
        let initial = Preview::new(5, 17);
        let view = LibraryImageView {
            selection_id: 5,
            selected_page_revision: 17,
            view_epoch: 0,
            viewport: None,
            original_metadata: None,
            phase: Phase::Selected,
            pending_epoch: None,
            source_validation_pending: false,
            error: None,
        };
        let metadata = ImageSourceMetadata {
            stored_width: 800,
            stored_height: 600,
            exif_orientation: 1,
            oriented_width: 800,
            oriented_height: 600,
        };
        let decode = |kind| Decode {
            selection_id: 5,
            selected_page_revision: 17,
            kind,
        };
        let success = |kind, generation| Decoded {
            source: decode(kind),
            result: Ok((generation, metadata)),
        };
        let tape = TestStore::record(initial, view, NonZeroUsize::new(24).unwrap(), |s| {
            let preview = s.send(request(DemandKind::Preview), |e| {
                let task = e.run(decode(DemandKind::Preview));
                e.state.task = Some(task);
                e.state.view.phase = Phase::PreparingPreview;
                e.view.phase = Phase::PreparingPreview;
                task
            });
            s.send(request(DemandKind::Preview), |e| {
                e.fact(Fact::Rejected(LibraryError::Busy))
            });
            s.send(Intent::View(viewport(0.25)), |e| {
                e.view.viewport = Some(viewport(0.25));
                e.view.view_epoch = 1;
                e.state.view = e.view.clone();
                e.fact(Fact::RetireDetails);
            });
            s.invalid_reply(
                preview,
                Decoded {
                    source: Decode {
                        selection_id: 4,
                        ..decode(DemandKind::Preview)
                    },
                    result: Err(LibraryError::Storage),
                },
            );
            s.receive(preview, success(DemandKind::Preview, 0), |e| {
                e.state.task = None;
                e.view.original_metadata = Some(metadata);
                e.view.phase = Phase::PreviewReady;
                e.state.view = e.view.clone();
                e.fact(Fact::Ready(DemandKind::Preview));
                e.metric(LibraryMetric::PreviewReady);
            });
            let detail = |s: &mut TestStore<Preview>, epoch| {
                let kind = DemandKind::Detail(epoch);
                s.send(request(kind), |e| {
                    let task = e.run(decode(kind));
                    e.state.task = Some(task);
                    e.view.pending_epoch = Some(epoch);
                    e.view.phase = Phase::LoadingDetail;
                    e.state.view = e.view.clone();
                    task
                })
            };
            let old = detail(s, 1);
            s.send(Intent::Started(old), |e| {
                e.state.view.pending_epoch = None;
                e.view.pending_epoch = None;
            });
            s.send(Intent::View(viewport(0.75)), |e| {
                e.cancel(old);
                e.state.task = None;
                e.view.viewport = Some(viewport(0.75));
                e.view.view_epoch = 2;
                e.view.phase = Phase::PreviewReady;
                e.state.view = e.view.clone();
                e.fact(Fact::RetireDetails);
            });
            let latest = detail(s, 2);
            s.late(old, success(DemandKind::Detail(1), 0));
            s.invalid_reply(latest, success(DemandKind::Detail(1), 0));
            s.send(Intent::SourceChanged, |e| {
                e.state.validation_generation = 1;
                e.view.source_validation_pending = true;
                e.state.view.source_validation_pending = true;
            });
            s.send(Intent::Validated(0, Err(LibraryError::Storage)), |_| {});
            s.send(request(DemandKind::Preview), |e| {
                e.fact(Fact::Rejected(LibraryError::NotReady))
            });
            s.send(Intent::Validated(1, Ok(())), |e| {
                e.view.source_validation_pending = false;
                e.state.view.source_validation_pending = false;
            });
            s.invalid_reply(latest, success(DemandKind::Detail(2), 0));
            s.receive(latest, success(DemandKind::Detail(2), 1), |e| {
                e.state.task = None;
                e.view.pending_epoch = None;
                e.view.phase = Phase::PreviewReady;
                e.state.view = e.view.clone();
                e.fact(Fact::Ready(DemandKind::Detail(2)));
                e.metric(LibraryMetric::DetailReady);
            });
            let closing = detail(s, 2);
            s.send(Intent::Close(None), |e| {
                e.cancel(closing);
                e.state.task = None;
                e.view.pending_epoch = None;
                e.view.phase = Phase::Closing;
                e.state.view = e.view.clone();
                e.fact(Fact::Seal(None));
            });
            s.late(closing, success(DemandKind::Detail(2), 1));
            s.send(Intent::Closed(None), |e| {
                e.view.phase = Phase::Closed;
                e.state.view.phase = Phase::Closed;
            });
        });
        assert_eq!(tape.replay().unwrap().view.phase, Phase::Closed);
        assert_eq!(
            tape.metrics().collect::<Vec<_>>(),
            [
                (5, &LibraryMetric::PreviewReady),
                (17, &LibraryMetric::DetailReady)
            ]
        );
    }
}
