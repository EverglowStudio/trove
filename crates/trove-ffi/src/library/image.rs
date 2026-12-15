//! One captured original, one owned operation and one replaceable detail demand.
mod control;
pub mod output;
#[cfg(test)]
mod tests;
pub mod types;

pub use output::TroveLibraryImageOutput;
pub use types::*;

use super::{
    LibraryError,
    runtime::{Backing, Media, Shared},
};
use crate::ImageViewport;
use output::Output;
use rust_runtime::BoxStream;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::{oneshot, watch};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{ItemFile, ItemSpaceKey},
    task::{Completion, Owned},
};

type Result<T> = std::result::Result<T, LibraryError>;
type Reply = oneshot::Sender<Result<Arc<TroveLibraryImageOutput>>>;

pub(super) struct ImageSelectionKey {
    pub selection_id: u64,
    pub selected_page_revision: u64,
    pub navigation_epoch: u64,
    pub space: ItemSpaceKey,
    pub item_id: String,
    pub entry_id: Option<String>,
    pub display_name: String,
    pub expected: ItemFile,
}

#[derive(uniffi::Object)]
pub struct TroveLibraryImage {
    pub(super) inner: Arc<Selection>,
}

#[uniffi::export]
impl TroveLibraryImage {
    pub fn snapshot(&self) -> LibraryImageView {
        self.inner.lock().view.clone()
    }

    pub fn states(
        &self,
    ) -> BoxStream<'static, std::result::Result<LibraryImageView, LibraryError>> {
        let receiver = self.inner.views.subscribe();
        Box::pin(futures::stream::unfold(
            (receiver, true, false),
            |(mut receiver, first, ended)| async move {
                if ended || (!first && receiver.changed().await.is_err()) {
                    return None;
                }
                let view = receiver.borrow_and_update().clone();
                let ended = view.phase == LibraryImagePhase::Closed;
                Some((Ok(view), (receiver, false, ended)))
            },
        ))
    }

    pub fn set_view(&self, viewport: ImageViewport) -> Result<LibraryImageView> {
        self.inner.set_view(viewport)
    }

    pub async fn prepare_preview(&self) -> Result<Arc<TroveLibraryImageOutput>> {
        self.inner
            .request(DemandKind::Preview)?
            .await
            .map_err(|_| LibraryError::Worker)?
    }

    pub async fn detail(&self, view_epoch: u64) -> Result<Arc<TroveLibraryImageOutput>> {
        self.inner
            .request(DemandKind::Detail(view_epoch))?
            .await
            .map_err(|_| LibraryError::Worker)?
    }

    pub fn begin_close(&self) {
        self.inner.begin_close();
    }

    pub async fn owned_cancel_and_wait(&self) -> LibraryImageCloseReport {
        self.inner.begin_close();
        self.inner.wait().await
    }
}

impl Drop for TroveLibraryImage {
    fn drop(&mut self) {
        self.inner.begin_close();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DemandKind {
    Preview,
    Detail(u64),
}

struct Demand {
    kind: DemandKind,
    reply: Reply,
}
struct Active {
    kind: DemandKind,
    cancel: CancellationToken,
}

pub(super) struct Selection {
    key: ImageSelectionKey,
    parent: Weak<Shared>,
    original: Arc<Media>,
    state: Mutex<State>,
    views: watch::Sender<LibraryImageView>,
    done: Owned<LibraryImageCloseReport>,
}

struct State {
    view: LibraryImageView,
    closing: bool,
    validation_generation: u64,
    active: Option<Active>,
    pending: Option<Demand>,
    outputs: Vec<Arc<Output>>,
    original_reported: bool,
    last_failure_operation: Option<(String, String)>,
    report: LibraryImageCloseReport,
}

impl Selection {
    pub(super) fn new(
        key: ImageSelectionKey,
        parent: Weak<Shared>,
        original: Arc<Media>,
    ) -> (Arc<Self>, Completion<LibraryImageCloseReport>) {
        let view = LibraryImageView {
            selection_id: key.selection_id,
            selected_page_revision: key.selected_page_revision,
            view_epoch: 0,
            viewport: None,
            original_metadata: None,
            phase: LibraryImagePhase::Selected,
            pending_epoch: None,
            source_validation_pending: false,
            error: None,
        };
        let (views, _) = watch::channel(view.clone());
        let (complete, done) =
            Owned::channel(CancellationToken::new(), || LibraryImageCloseReport {
                first_error: Some(LibraryError::Worker),
                cleanup_errors: Vec::new(),
                operation_settled: false,
                media_drained: false,
            });
        (
            Arc::new(Self {
                key,
                parent,
                original,
                views,
                done,
                state: Mutex::new(State {
                    view,
                    closing: false,
                    validation_generation: 0,
                    active: None,
                    pending: None,
                    outputs: Vec::new(),
                    original_reported: false,
                    last_failure_operation: None,
                    report: LibraryImageCloseReport {
                        first_error: None,
                        cleanup_errors: Vec::new(),
                        operation_settled: true,
                        media_drained: false,
                    },
                }),
            }),
            complete,
        )
    }

    pub(super) fn start(
        self: &Arc<Self>,
        client: Client,
        backing: Arc<Backing>,
        complete: Completion<LibraryImageCloseReport>,
    ) {
        let selection = self.clone();
        let work = weft_core::spawn(control::run(selection, client, backing));
        let selection = self.clone();
        // The completion channel owns the close result after the initiator leaves.
        drop(weft_core::spawn(async move {
            if work.wait().await.is_err() {
                let mut state = selection.lock();
                state.report.operation_settled = false;
                state.report.record(LibraryError::Worker);
                selection.seal(&mut state, Some(LibraryError::Worker));
            }
            // Even an owner failure cannot skip the child media completion barrier.
            selection.drain().await;
            let report = {
                let mut state = selection.lock();
                state.view.phase = LibraryImagePhase::Closed;
                state.view.pending_epoch = None;
                state.view.error = state.report.first_error;
                selection.publish(&state);
                state.report.clone()
            };
            if let Some(parent) = selection.parent.upgrade() {
                parent.image_finished(&report);
            }
            complete.finish(report);
        }));
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn publish(&self, state: &State) {
        self.views.send_replace(state.view.clone());
    }

    fn current_parent(&self) -> Result<Arc<Shared>> {
        let parent = self.parent.upgrade().ok_or(LibraryError::Closed)?;
        parent.image_current(&self.key)?;
        Ok(parent)
    }

    fn set_view(&self, viewport: ImageViewport) -> Result<LibraryImageView> {
        validate_view(&viewport)?;
        self.current_parent()?;
        let mut state = self.lock();
        state.ensure_open()?;
        if state
            .view
            .viewport
            .as_ref()
            .is_some_and(|old| same_view(old, &viewport))
        {
            return Ok(state.view.clone());
        }
        let epoch = state
            .view
            .view_epoch
            .checked_add(1)
            .ok_or(LibraryError::Worker)?;
        state.view.view_epoch = epoch;
        state.view.viewport = Some(viewport);
        state.view.error = None;
        if let Some(active) = &state.active
            && matches!(active.kind, DemandKind::Detail(_))
        {
            active.cancel.cancel();
        }
        if state
            .pending
            .as_ref()
            .is_some_and(|d| matches!(d.kind, DemandKind::Detail(_)))
        {
            if let Some(demand) = state.pending.take() {
                let _ = demand.reply.send(Err(LibraryError::Cancelled));
            }
            state.view.pending_epoch = None;
        }
        for output in &state.outputs {
            if output.info.kind == LibraryImageOutputKind::Detail {
                output.media.begin_close();
            }
        }
        self.publish(&state);
        Ok(state.view.clone())
    }

    fn request(
        &self,
        kind: DemandKind,
    ) -> Result<oneshot::Receiver<Result<Arc<TroveLibraryImageOutput>>>> {
        self.current_parent()?;
        let mut state = self.lock();
        state.ensure_open()?;
        if state.view.source_validation_pending {
            return Err(LibraryError::NotReady);
        }
        match kind {
            DemandKind::Preview => {
                if state.active.is_some()
                    || state.pending.is_some()
                    || state.outputs.iter().any(|output| {
                        output.info.kind == LibraryImageOutputKind::Preview
                            && output.media.session.inner.snapshot().close_result.is_none()
                    })
                {
                    return Err(LibraryError::Busy);
                }
                state.view.phase = LibraryImagePhase::PreparingPreview;
            }
            DemandKind::Detail(epoch) => {
                state.current_epoch(epoch)?;
                if state.view.original_metadata.is_none() {
                    return Err(LibraryError::NotReady);
                }
                if state
                    .outputs
                    .iter()
                    .filter(|output| {
                        output.info.kind == LibraryImageOutputKind::Detail
                            && output.media.session.inner.snapshot().close_result.is_none()
                    })
                    .count()
                    >= 2
                {
                    return Err(LibraryError::Busy);
                }
                if state
                    .active
                    .as_ref()
                    .is_some_and(|a| a.kind == DemandKind::Preview || a.kind == kind)
                    || state
                        .pending
                        .as_ref()
                        .is_some_and(|d| d.kind == DemandKind::Preview || d.kind == kind)
                {
                    return Err(LibraryError::Busy);
                }
                if let Some(active) = &state.active {
                    active.cancel.cancel();
                }
                state.view.phase = LibraryImagePhase::LoadingDetail;
                state.view.pending_epoch = Some(epoch);
            }
        }
        let (reply, receive) = oneshot::channel();
        if let Some(previous) = state.pending.replace(Demand { kind, reply }) {
            let _ = previous.reply.send(Err(LibraryError::Cancelled));
        }
        state.view.error = None;
        self.publish(&state);
        Ok(receive)
    }

    pub(super) fn source_changed(&self) {
        let mut state = self.lock();
        if state.closing {
            return;
        }
        if let Some(generation) = state.validation_generation.checked_add(1) {
            state.validation_generation = generation;
            state.view.source_validation_pending = true;
            self.publish(&state);
        } else {
            state.report.record(LibraryError::Worker);
            self.seal(&mut state, Some(LibraryError::Worker));
        }
    }

    pub(super) fn invalidate(&self, error: LibraryError) {
        let mut state = self.lock();
        if !state.closing {
            if error != LibraryError::Cancelled {
                state.report.record(error);
            }
            self.seal(&mut state, Some(error));
        }
    }

    pub(super) fn begin_close(&self) {
        let mut state = self.lock();
        self.seal(&mut state, None);
    }

    fn seal(&self, state: &mut State, error: Option<LibraryError>) {
        if state.closing {
            return;
        }
        state.closing = true;
        state.view.phase = if error.is_some_and(|e| e != LibraryError::Cancelled) {
            LibraryImagePhase::Failed
        } else {
            LibraryImagePhase::Closing
        };
        if let Some(error) = error {
            state.view.error = Some(error);
        }
        state.view.pending_epoch = None;
        if let Some(active) = &state.active {
            active.cancel.cancel();
        }
        if let Some(pending) = state.pending.take() {
            let _ = pending
                .reply
                .send(Err(error.unwrap_or(LibraryError::Closed)));
        }
        self.original.begin_close();
        for output in &state.outputs {
            output.media.begin_close();
        }
        self.publish(state);
    }

    pub(super) fn is_drained(&self) -> bool {
        self.done
            .completed()
            .is_some_and(|report| report.operation_settled && report.media_drained)
    }

    pub(super) async fn wait(&self) -> LibraryImageCloseReport {
        self.done.wait().await
    }

    fn prune(&self) {
        let mut state = self.lock();
        let mut errors = Vec::new();
        if !state.original_reported
            && let Some(result) = self.original.session.inner.snapshot().close_result
        {
            state.original_reported = true;
            errors.extend(super::error::media_close_errors(&result));
        }
        state.outputs.retain(
            |output| match output.media.session.inner.snapshot().close_result {
                None => true,
                Some(result) => {
                    errors.extend(super::error::media_close_errors(&result));
                    false
                }
            },
        );
        if !errors.is_empty() {
            for error in errors {
                state.report.record(error);
            }
            self.seal(&mut state, Some(LibraryError::Media));
        }
    }

    async fn drain(&self) {
        self.begin_close();
        let children = self
            .lock()
            .outputs
            .iter()
            .map(|output| output.media.clone())
            .collect::<Vec<_>>();
        let original = self.original.close().await;
        let results = futures::future::join_all(children.iter().map(|media| media.close())).await;
        // Record actual close_result once, independent of foreign close observers.
        self.prune();
        let mut state = self.lock();
        for (media, result) in
            std::iter::once((&self.original, original)).chain(children.iter().zip(results))
        {
            if let Err(error) = result
                && media.session.inner.snapshot().close_result.is_none()
            {
                state.report.record(error);
            }
        }
        state.report.media_drained = self
            .original
            .session
            .inner
            .snapshot()
            .close_result
            .is_some()
            && children
                .iter()
                .all(|media| media.session.inner.snapshot().close_result.is_some());
    }
}

impl State {
    fn ensure_open(&self) -> Result<()> {
        if self.closing {
            Err(LibraryError::Closed)
        } else {
            Ok(())
        }
    }
    fn current_epoch(&self, epoch: u64) -> Result<()> {
        self.ensure_open()?;
        if epoch == 0 || epoch != self.view.view_epoch {
            return Err(LibraryError::Cancelled);
        }
        if self.view.viewport.is_none() {
            return Err(LibraryError::NotReady);
        }
        Ok(())
    }
    fn current_demand(&self, kind: DemandKind) -> Result<()> {
        self.ensure_open()?;
        if let DemandKind::Detail(epoch) = kind {
            self.current_epoch(epoch)?;
        }
        Ok(())
    }
}

fn same_view(a: &ImageViewport, b: &ImageViewport) -> bool {
    a.width == b.width
        && a.height == b.height
        && a.zoom == b.zoom
        && a.center_x == b.center_x
        && a.center_y == b.center_y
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
