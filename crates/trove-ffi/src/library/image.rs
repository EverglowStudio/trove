//! One captured original, one owned operation and one replaceable detail demand.
mod control;
pub mod output;
mod session;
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
use rust_state::{Admission, Effect, Hub, Input, TaskId};
use session::{Decode, Decoded, Fact, Intent, Preview};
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
    pub target_validated: bool,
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
        self.inner.lock().preview().view.clone()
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
    task: TaskId,
    source: Decode,
    reply: Reply,
}
struct Active {
    task: TaskId,
    cancel: CancellationToken,
}

pub(super) struct Selection {
    key: ImageSelectionKey,
    parent: Weak<Shared>,
    metrics: super::metrics::Sink,
    original: Arc<Media>,
    state: Mutex<State>,
    views: watch::Sender<LibraryImageView>,
    done: Owned<LibraryImageCloseReport>,
}

struct State {
    hub: Hub<Preview>,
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
        let preview = Preview::new(key.selection_id, key.selected_page_revision);
        let (views, _) = watch::channel(preview.view.clone());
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
                metrics: parent
                    .upgrade()
                    .map(|owner| owner.metrics.clone())
                    .unwrap_or_default(),
                parent,
                original,
                views,
                done,
                state: Mutex::new(State {
                    hub: Hub::new(preview),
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
                let error = state.report.first_error;
                let _ = selection.dispatch(&mut state, Input::Send(Intent::Closed(error)));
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

    fn dispatch(
        &self,
        state: &mut State,
        input: Input<Intent, Decoded>,
    ) -> Result<Option<(TaskId, Decode)>> {
        let transition = super::metrics::apply(&mut state.hub, input, &self.metrics);
        if transition.step.admission != Admission::Applied {
            return Err(LibraryError::Cancelled);
        }
        let mut reason = LibraryError::Cancelled;
        for fact in transition.step.facts {
            match fact {
                Fact::RetireDetails => {
                    for output in &state.outputs {
                        if output.info.kind == LibraryImageOutputKind::Detail {
                            output.media.begin_close();
                        }
                    }
                }
                Fact::Seal(error) => {
                    reason = error.unwrap_or(LibraryError::Closed);
                    self.original.begin_close();
                    for output in &state.outputs {
                        output.media.begin_close();
                    }
                }
                Fact::Invalidated(error) => state.report.record(error),
                Fact::Rejected(error) => return Err(error),
                Fact::Ready(_) => {}
            }
        }
        let mut run = None;
        for effect in transition.step.effects {
            match effect {
                Effect::Run { id, work } => run = Some((id, work)),
                Effect::Notify { .. } => unreachable!("decodes require a reply"),
                Effect::Cancel { id } => {
                    if let Some(active) = &state.active
                        && active.task == id
                    {
                        active.cancel.cancel();
                    }
                    if state
                        .pending
                        .as_ref()
                        .is_some_and(|demand| demand.task == id)
                        && let Some(demand) = state.pending.take()
                    {
                        let _ = demand.reply.send(Err(reason));
                    }
                }
            }
        }
        if transition.changed {
            self.views.send_replace(transition.view);
        }
        Ok(run)
    }

    fn current_parent(&self) -> Result<Arc<Shared>> {
        let parent = self.parent.upgrade().ok_or(LibraryError::Closed)?;
        parent.image_current(&self.key)?;
        Ok(parent)
    }

    fn set_view(&self, viewport: ImageViewport) -> Result<LibraryImageView> {
        self.current_parent()?;
        let mut state = self.lock();
        self.dispatch(&mut state, Input::Send(Intent::View(viewport)))?;
        Ok(state.preview().view.clone())
    }

    fn request(
        &self,
        kind: DemandKind,
    ) -> Result<oneshot::Receiver<Result<Arc<TroveLibraryImageOutput>>>> {
        self.current_parent()?;
        let mut state = self.lock();
        let mut preview_live = state.active.is_some();
        let mut details_live = 0;
        for output in &state.outputs {
            if output.media.session.inner.snapshot().close_result.is_none() {
                match output.info.kind {
                    LibraryImageOutputKind::Preview => preview_live = true,
                    LibraryImageOutputKind::Detail => details_live += 1,
                }
            }
        }
        let (task, source) = self
            .dispatch(
                &mut state,
                Input::Send(Intent::Request {
                    kind,
                    preview_live,
                    details_live,
                }),
            )?
            .ok_or(LibraryError::Worker)?;
        let (reply, receive) = oneshot::channel();
        state.pending = Some(Demand {
            task,
            source,
            reply,
        });
        Ok(receive)
    }

    pub(super) fn is_target_validated(&self) -> bool {
        self.key.target_validated
    }

    pub(super) fn source_changed(&self) {
        let _ = self.dispatch(&mut self.lock(), Input::Send(Intent::SourceChanged));
    }

    pub(super) fn invalidate(&self, error: LibraryError) {
        let mut state = self.lock();
        if !state.preview().closing() {
            if error != LibraryError::Cancelled {
                state.report.record(error);
            }
            self.seal(&mut state, Some(error));
        }
    }

    pub(super) fn begin_close(&self) {
        self.seal(&mut self.lock(), None);
    }

    fn seal(&self, state: &mut State, error: Option<LibraryError>) {
        let _ = self.dispatch(state, Input::Send(Intent::Close(error)));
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
    fn preview(&self) -> &Preview {
        self.hub.state()
    }
}
