#[cfg(all(test, unix))]
pub(super) mod close_tests;

use super::directory::{
    self, Directory, Fact, Intent, Loaded, Navigation, Original, Query, Target,
};
use super::thumbnails::window::Thumbnails;
use super::thumbnails::{control as thumbnail_control, reconcile};
use super::{
    LIBRARY_COMMAND_CAPACITY, LIBRARY_MAX_MEDIA, LIBRARY_PAGE_SIZE, LibraryCloseReport,
    LibraryEntry, LibraryError, LibraryFile, LibraryItemKind, LibraryMediaInfo, LibraryView,
    TroveLibraryMedia, TroveLibraryVideoProbe,
    image::{ImageSelectionKey, Selection, TroveLibraryImage},
};
use futures::{StreamExt, future::join_all};
use rust_runtime::BoxFuture;
use rust_runtime::BoxStream;
use rust_state::{Admission, Effect, Input, Store, TaskId};
use std::future::{Future, pending};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use trove_core::library::Library;
use weft_core::{
    CancellationToken,
    items::{ItemContentKind, ItemEntry, ItemFile, ItemSpaceKey},
};
use weft_core::{client::Client, task::Owned};

type Result<T> = std::result::Result<T, LibraryError>;

pub(super) struct Media {
    pub session: Arc<crate::TroveMediaSession>,
    pub info: LibraryMediaInfo,
    pub owner: Weak<Shared>,
    pub revision: u64,
    #[cfg(unix)]
    pub derivation: Option<weft_media_derive::ReadyDerivation>,
}
impl Media {
    pub fn begin_close(&self) {
        let _ = self.session.inner.command(weft_media::MediaCommand::Close);
    }
    pub async fn close(&self) -> Result<weft_media::MediaCloseResult> {
        let result = self.session.inner.close().await.map_err(Into::into);
        if let Some(owner) = self.owner.upgrade() {
            owner.wake.notify_one();
        }
        result
    }
}

pub(super) enum Backing {
    #[cfg(unix)]
    Native(super::native::Native),
    Web(super::web::Web),
}

impl Backing {
    async fn open_item(
        &self,
        client: &Client,
        space: weft_core::items::ItemSpaceKey,
        entry: LibraryEntry,
    ) -> Result<Media> {
        match self {
            #[cfg(unix)]
            Self::Native(native) => native.open_item(client, space, entry).await,
            Self::Web(web) => web.open_item(client, space, entry).await,
        }
    }

    #[cfg(unix)]
    fn native(&self) -> Result<&super::native::Native> {
        match self {
            Self::Native(native) => Ok(native),
            Self::Web(_) => Err(LibraryError::Unsupported),
        }
    }

    async fn close(&self, client: &Client, report: LibraryCloseReport) -> LibraryCloseReport {
        match self {
            #[cfg(unix)]
            Self::Native(native) => native.close(client, report).await,
            Self::Web(web) => web.close(client, report).await,
        }
    }
}

pub(super) struct Runtime {
    pub shared: Arc<Shared>,
    client: Client,
    space: ItemSpaceKey,
    backing: Arc<Backing>,
    tx: mpsc::Sender<Command>,
    done: Owned<LibraryCloseReport>,
    capture: Arc<super::capture::Registry>,
}

pub(super) struct Shared {
    state: Mutex<State>,
    pub(super) metrics: super::metrics::Sink,
    #[cfg(unix)]
    pub(super) jobs: super::job_progress::Observers,
    pub(super) views: watch::Sender<LibraryView>,
    pub(super) wake: Notify,
    pub(super) stop: CancellationToken,
}
pub(super) struct State {
    directory: Store<Directory>,
    pub(super) media: Vec<MediaSlot>,
    pub(super) reserved: usize,
    selection: Option<Arc<Selection>>,
    failure: Option<LibraryError>,
    cleanup_failures: Vec<LibraryError>,
    media_close_failed: bool,
    pub(super) thumbnails: Thumbnails,
    pub(super) foreground: bool,
    pub(super) control_uncertain: bool,
}

pub(super) struct MediaSlot {
    pub(super) media: Arc<Media>,
    // Selection completion owns these errors; never merge the same child twice.
    selection_id: Option<u64>,
    reported: bool,
}

/// Pending opens and live/draining media share the same five slots.
pub(super) struct Reservation {
    pub(super) shared: Arc<Shared>,
    pub(super) pending: bool,
}

impl Reservation {
    pub fn register(
        mut self,
        mut media: Media,
        revision: u64,
        selection_id: Option<u64>,
    ) -> Arc<Media> {
        media.owner = Arc::downgrade(&self.shared);
        media.revision = revision;
        let media = Arc::new(media);
        let mut state = self.shared.lock();
        state.reserved -= 1;
        self.pending = false;
        state.media.push(MediaSlot {
            media: media.clone(),
            selection_id,
            reported: false,
        });
        if state.directory().page.closing {
            media.begin_close();
        }
        self.shared.wake.notify_one();
        media
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.pending {
            self.shared.lock().reserved -= 1;
            self.shared.wake.notify_one();
        }
    }
}
enum Command {
    #[cfg(unix)]
    Capture {
        config: super::native::PreparedCapture,
        registry: Arc<super::capture::Registry>,
        reply: oneshot::Sender<
            std::result::Result<Arc<super::TroveCaptureSession>, super::CaptureError>,
        >,
    },
    Page {
        id: TaskId,
        query: Query,
        reply: oneshot::Sender<Result<()>>,
    },
    Open {
        revision: u64,
        entry: LibraryEntry,
        reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
    },
    Preview {
        revision: u64,
        original: Arc<TroveLibraryMedia>,
        reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
    },
    ProbeVideo {
        revision: u64,
        original: Arc<TroveLibraryMedia>,
        reply: oneshot::Sender<Result<Arc<TroveLibraryVideoProbe>>>,
    },
    RemoteRemux {
        revision: u64,
        work: Box<super::remux::RemuxWork>,
        reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
    },
    #[cfg(unix)]
    Ready {
        revision: u64,
        original: Arc<TroveLibraryMedia>,
        ready: Box<weft_media_derive::ReadyDerivation>,
        reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
    },
    #[cfg(unix)]
    Derive {
        revision: u64,
        work: super::ready::ImageWork,
        reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
    },
}

impl Runtime {
    #[cfg(unix)]
    pub(super) fn job_access(&self, token: Option<&str>) -> Result<super::job_progress::Access> {
        use super::{LibraryLocation, job_progress::Access};
        self.shared.lock().ensure_open()?;
        let native = self.backing.native()?;
        match (&native.location, token) {
            (LibraryLocation::Local, None) => Ok(Access::Local(native.host.get().management())),
            (LibraryLocation::Pair { .. }, Some(token)) => {
                trove_host::browser_capture::paired_management_client(&self.client, token)
                    .map(|client| Access::Paired(Box::new(client)))
                    .map_err(|_| LibraryError::InvalidInput)
            }
            _ => Err(LibraryError::Unsupported),
        }
    }

    pub fn new(client: Client, workspace: String, backing: Backing) -> Arc<Self> {
        let library = Library::new(client.clone(), workspace);
        let shared = Arc::new(Shared::new(library.space()));
        let (tx, rx) = mpsc::channel(LIBRARY_COMMAND_CAPACITY);
        let (complete, done) = Owned::channel(shared.stop.clone(), failed_close);
        let backing = Arc::new(backing);
        let capture = Arc::new(super::capture::Registry::default());
        let runtime = Arc::new(Self {
            shared: shared.clone(),
            client: client.clone(),
            space: library.space(),
            backing: backing.clone(),
            tx,
            done,
            capture: capture.clone(),
        });
        // The owned worker holds Shared, never Runtime or a foreign object.
        // Detaching a method/close observer cannot cancel accepted resource work.
        let worker = weft_core::spawn(run(shared, library, client, backing, rx, capture));
        let final_state = runtime.shared.clone();
        let final_capture = runtime.capture.clone();
        // The completion channel owns the close result after the initiator leaves.
        drop(weft_core::spawn(async move {
            let report = match worker.wait().await {
                Ok(report) => report,
                Err(_) => {
                    let mut report = failed_close();
                    #[cfg(unix)]
                    if final_state.jobs.owner.close().await.is_err() {
                        record(&mut report, LibraryError::Worker);
                    }
                    report.capture = final_capture.close().await;
                    report
                }
            };
            let mut state = final_state.lock();
            if state.thumbnails.done.completed().is_none() {
                // An owner failure is a retained unknown completion, never a
                // successful drain or an observer that waits forever.
                state.thumbnails.withdraw();
                state
                    .thumbnails
                    .report
                    .first_error
                    .get_or_insert(LibraryError::Worker);
                state.thumbnails.report.operation_settled = false;
                state.thumbnails.report.media_drained = false;
                state.thumbnails.publish_close();
            }
            let _ =
                final_state.dispatch(&mut state, Input::Send(Intent::Closed(report.first_error)));
            complete.finish(report);
        }));
        runtime
    }

    pub fn snapshot(&self) -> LibraryView {
        self.shared.snapshot()
    }

    pub async fn enable_capture(
        &self,
        config: super::CaptureConfig,
        management_token: Option<String>,
    ) -> std::result::Result<Arc<super::TroveCaptureSession>, super::CaptureError> {
        use super::{CaptureError, CaptureErrorKind};
        #[cfg(unix)]
        {
            let Backing::Native(native) = self.backing.as_ref() else {
                return Err(CaptureError::kind(CaptureErrorKind::Unsupported));
            };
            let config = native.prepare_capture(
                self.space.workspace_id.clone(),
                config,
                management_token,
            )?;
            let (reply, receive) = oneshot::channel();
            {
                let state = self.shared.lock();
                if state.directory().page.closing {
                    return Err(CaptureError::kind(CaptureErrorKind::Closed));
                }
                let mut capture = self.capture.lock();
                if capture.is_some() {
                    return Err(CaptureError::kind(CaptureErrorKind::Busy));
                }
                self.tx
                    .try_send(Command::Capture {
                        config,
                        registry: self.capture.clone(),
                        reply,
                    })
                    .map_err(|error| {
                        CaptureError::kind(match error {
                            mpsc::error::TrySendError::Full(_) => CaptureErrorKind::Busy,
                            mpsc::error::TrySendError::Closed(_) => CaptureErrorKind::Closed,
                        })
                    })?;
                *capture = Some(super::capture::Slot::Starting);
            }
            receive
                .await
                .map_err(|_| CaptureError::kind(CaptureErrorKind::Worker))?
        }
        #[cfg(not(unix))]
        {
            let _ = (config, management_token);
            Err(CaptureError::kind(CaptureErrorKind::Unsupported))
        }
    }
    pub fn states(&self) -> BoxStream<'static, Result<LibraryView>> {
        let receiver = self.shared.views.subscribe();
        Box::pin(futures::stream::unfold(
            (receiver, true, false),
            |(mut receiver, first, ended)| async move {
                if ended || (!first && receiver.changed().await.is_err()) {
                    return None;
                }
                let view = receiver.borrow_and_update().clone();
                let ended = view.closed;
                Some((Ok(view), (receiver, false, ended)))
            },
        ))
    }

    pub async fn show_directory(&self, parent: Option<String>) -> Result<()> {
        self.page(Navigation::Show(parent)).await
    }
    pub async fn refresh(&self) -> Result<()> {
        self.page(Navigation::Refresh).await
    }
    pub async fn next_page(&self) -> Result<()> {
        self.page(Navigation::Next).await
    }

    async fn page(&self, navigation: Navigation) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        {
            let mut state = self.shared.lock();
            state.ensure_open()?;
            // A full queue must leave the current page and outstanding read intact.
            let permit = self.tx.try_reserve().map_err(queue_error)?;
            let (id, query) = self
                .shared
                .dispatch(&mut state, Input::Send(Intent::Navigate(navigation)))?
                .ok_or(LibraryError::Worker)?;
            permit.send(Command::Page { id, query, reply });
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub async fn open_item(
        &self,
        item_id: String,
        hash: String,
        size: u64,
    ) -> Result<Arc<TroveLibraryMedia>> {
        self.open_matching(Target::Item {
            id: item_id,
            hash,
            size,
        })
        .await
    }

    pub(super) async fn open_matching(&self, target: Target) -> Result<Arc<TroveLibraryMedia>> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            let entry = state.directory().resolve(&target)?;
            self.tx
                .try_send(Command::Open {
                    revision: state.directory().page.revision,
                    entry,
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub async fn preview_image(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryMedia>> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.ensure_open()?;
            self.tx
                .try_send(Command::Preview {
                    revision: state.directory().page.revision,
                    original,
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub async fn probe_video(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryVideoProbe>> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.directory().ready()?;
            self.tx
                .try_send(Command::ProbeVideo {
                    revision: state.directory().page.revision,
                    original,
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub async fn remote_remux(
        &self,
        probe: Arc<TroveLibraryVideoProbe>,
        streams: Vec<u32>,
    ) -> Result<Arc<TroveLibraryMedia>> {
        let work = Box::new(super::remux::RemuxWork::new(probe, streams)?);
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.directory().ready()?;
            self.tx
                .try_send(Command::RemoteRemux {
                    revision: state.directory().page.revision,
                    work,
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub fn select_image(&self, original: Arc<TroveLibraryMedia>) -> Result<Arc<TroveLibraryImage>> {
        let mut state = self.shared.lock();
        let info = original.info();
        let captured = Original {
            revision: original.inner.revision,
            item: info.item_id.clone(),
            entry: info.entry_id.clone(),
            file: info.file.clone(),
            owned_original: original.inner.owner.ptr_eq(&Arc::downgrade(&self.shared))
                && info.representation == crate::Representation::Original,
            closed: matches!(
                original.inner.session.inner.snapshot().phase,
                weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
            ),
            registered: state
                .media
                .iter()
                .any(|slot| Arc::ptr_eq(&slot.media, &original.inner)),
            previous_drained: state
                .selection
                .as_ref()
                .is_none_or(|value| value.is_drained()),
        };
        self.shared
            .dispatch(&mut state, Input::Send(Intent::Select(captured)))?;
        let selection_id = state.directory().selection_id;
        let key = ImageSelectionKey {
            selection_id,
            selected_page_revision: state.directory().page.revision,
            navigation_epoch: state.directory().navigation_epoch,
            space: self.space.clone(),
            item_id: info.item_id,
            entry_id: info.entry_id,
            display_name: info.display_name,
            expected: ItemFile {
                hash: info.file.hash,
                size: info.file.size,
                media_type: info.file.media_type,
            },
        };
        let (selection, complete) =
            Selection::new(key, Arc::downgrade(&self.shared), original.inner.clone());
        for slot in &mut state.media {
            if Arc::ptr_eq(&slot.media, &original.inner) {
                slot.selection_id = Some(selection_id);
            }
        }
        state.selection = Some(selection.clone());
        // Only the control owner starts here. Pixel/tool work needs explicit demand.
        selection.start(self.client.clone(), self.backing.clone(), complete);
        Ok(Arc::new(TroveLibraryImage { inner: selection }))
    }

    #[cfg(unix)]
    pub async fn open_ready(
        &self,
        original: Arc<TroveLibraryMedia>,
        ready: weft_media_derive::ReadyDerivation,
    ) -> Result<Arc<TroveLibraryMedia>> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.ensure_open()?;
            self.tx
                .try_send(Command::Ready {
                    revision: state.directory().page.revision,
                    original,
                    ready: Box::new(ready),
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    #[cfg(unix)]
    pub async fn derive_image(
        &self,
        work: super::ready::ImageWork,
    ) -> Result<Arc<TroveLibraryMedia>> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.ensure_open()?;
            self.tx
                .try_send(Command::Derive {
                    revision: state.directory().page.revision,
                    work,
                    reply,
                })
                .map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub fn begin_close(&self) {
        let mut state = self.shared.lock();
        if state.directory().page.closing {
            return;
        }
        let _ = self
            .shared
            .dispatch(&mut state, Input::Send(Intent::Close(None)));
        self.shared.stop.cancel();
        for media in &state.media {
            media.media.begin_close();
        }
        drop(state);
        let capture = self
            .capture
            .lock()
            .as_ref()
            .and_then(super::capture::Slot::session);
        if let Some(capture) = capture {
            capture.begin_close();
        }
    }
    pub async fn close(&self) -> LibraryCloseReport {
        self.begin_close();
        self.done.wait().await
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Shared {
    fn new(_space: ItemSpaceKey) -> Self {
        let metrics = super::metrics::Sink::default();
        let state = State {
            directory: Store::new(Directory::default()),
            media: Vec::new(),
            reserved: 0,
            selection: None,
            failure: None,
            cleanup_failures: Vec::new(),
            media_close_failed: false,
            thumbnails: Thumbnails::new(metrics.clone()),
            foreground: false,
            control_uncertain: false,
        };
        let views = watch::channel(state.view()).0;
        Self {
            state: Mutex::new(state),
            #[cfg(unix)]
            jobs: super::job_progress::Observers::new(_space, metrics.clone()),
            metrics,
            views,
            wake: Notify::new(),
            stop: CancellationToken::new(),
        }
    }

    pub(super) fn dispatch(
        &self,
        state: &mut State,
        input: Input<Intent, Result<Loaded>>,
    ) -> Result<Option<(TaskId, Query)>> {
        let transition = state.directory.dispatch(input);
        if transition.step.admission != Admission::Applied {
            state.ensure_open()?;
            return Err(LibraryError::Cancelled);
        }
        self.metrics.record(transition.metrics);
        let mut query = None;
        for effect in transition.step.effects {
            match effect {
                Effect::Run { id, work } => query = Some((id, work)),
                // Already-issued Client reads finish on their original owner. Queued
                // reads check the same Store task set before touching storage.
                Effect::Cancel { .. } => {}
            }
        }
        let mut error = None;
        for fact in transition.step.facts {
            match fact {
                Fact::Invalidate(reason) => {
                    state.thumbnails.withdraw();
                    if let Some(selection) = &state.selection {
                        if let Some(error) = reason {
                            selection.invalidate(error);
                        } else {
                            selection.begin_close();
                        }
                    }
                }
                Fact::SourceChanged => {
                    if let Some(selection) = &state.selection {
                        selection.source_changed();
                    }
                }
                Fact::Rows(results) => state.thumbnails.validated(results),
                Fact::Rejected(reason) => error = Some(reason),
                Fact::Loaded | Fact::Selected => {}
            }
        }
        let view = transition
            .view
            .with_thumbnails(state.thumbnails.view(state.directory()));
        self.views.send_if_modified(|old| {
            if *old == view {
                false
            } else {
                *old = view;
                true
            }
        });
        self.wake.notify_one();
        match error {
            Some(error) => Err(error),
            None => Ok(query),
        }
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
    pub(super) fn publish(&self, state: &State) {
        self.views.send_replace(state.view());
        self.wake.notify_one();
    }
    fn snapshot(&self) -> LibraryView {
        self.lock().view()
    }
    pub(super) fn current(&self, revision: u64) -> Result<()> {
        self.lock().directory().current(revision)
    }
    #[cfg(unix)]
    pub fn cancellation(&self) -> CancellationToken {
        self.stop.clone()
    }
    pub fn remember_failure(
        &self,
        primary: LibraryError,
        cleanup: impl IntoIterator<Item = LibraryError>,
    ) {
        let mut state = self.lock();
        state.remember_failure(primary, cleanup);
    }
    pub(super) fn original(&self, revision: u64, original: &TroveLibraryMedia) -> Result<()> {
        let state = self.lock();
        state.ensure_open()?;
        if matches!(
            original.inner.session.inner.snapshot().phase,
            weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
        ) {
            return Err(LibraryError::Closed);
        }
        if state.directory().page.revision != revision
            || original.inner.revision != revision
            || !state
                .media
                .iter()
                .any(|slot| Arc::ptr_eq(&slot.media, &original.inner))
        {
            return Err(LibraryError::Cancelled);
        }
        Ok(())
    }
    pub(super) async fn superseded(&self, revision: u64) {
        let mut views = self.views.subscribe();
        loop {
            let current = views.borrow_and_update().clone();
            if current.closing || current.revision != revision {
                return;
            }
            if views.changed().await.is_err() {
                return;
            }
        }
    }
    pub(super) fn media_failure(
        &self,
        media: &Arc<Media>,
        result: Result<weft_media::MediaCloseResult>,
    ) {
        let mut state = self.lock();
        if let Some(slot) = state
            .media
            .iter_mut()
            .find(|slot| Arc::ptr_eq(&slot.media, media))
            && slot.selection_id.is_none()
            && !slot.reported
        {
            // A failed observer did not deliver the retained report. Leave that
            // report eligible for the later prune/finish path.
            slot.reported = result.is_ok();
            let errors = match result {
                Ok(report) => super::error::media_close_errors(&report).collect::<Vec<_>>(),
                Err(error) => vec![error],
            };
            for error in errors {
                state.record(error);
                state.media_close_failed = true;
            }
        }
    }
    fn fail(&self, error: LibraryError) {
        let mut state = self.lock();
        state.failure.get_or_insert(error);
        let _ = self.dispatch(&mut state, Input::Send(Intent::Close(Some(error))));
        self.stop.cancel();
        for media in &state.media {
            media.media.begin_close();
        }
    }
    pub(super) fn reserve(self: &Arc<Self>) -> Result<Reservation> {
        let mut state = self.lock();
        state.ensure_open()?;
        state.prune();
        if state.media.len() + state.reserved >= LIBRARY_MAX_MEDIA {
            return Err(LibraryError::Busy);
        }
        state.reserved += 1;
        Ok(Reservation {
            shared: self.clone(),
            pending: true,
        })
    }

    pub(super) fn image_current(&self, key: &ImageSelectionKey) -> Result<()> {
        let state = self.lock();
        state.ensure_open()?;
        if state.directory().navigation_epoch != key.navigation_epoch
            || state.directory().selection_id != key.selection_id
        {
            return Err(LibraryError::Cancelled);
        }
        Ok(())
    }

    pub(super) fn image_finished(&self, report: &super::LibraryImageCloseReport) {
        let mut state = self.lock();
        if let Some(error) = report.first_error {
            state.record(error);
        }
        for error in &report.cleanup_errors {
            state.record(*error);
        }
        state.media_close_failed |= !report.media_drained;
        self.wake.notify_one();
    }
}
impl State {
    pub(super) fn remember_failure(
        &mut self,
        primary: LibraryError,
        cleanup: impl IntoIterator<Item = LibraryError>,
    ) {
        self.failure.get_or_insert(primary);
        // Preserve the existing first cleanup group; preview validation bounds it.
        if self.cleanup_failures.is_empty() {
            self.cleanup_failures.extend(cleanup);
        }
    }

    pub(super) fn record(&mut self, error: LibraryError) {
        if self.failure.is_none() {
            self.failure = Some(error);
        } else {
            self.cleanup_failures.push(error);
        }
    }

    pub(super) fn prune(&mut self) {
        let mut errors = Vec::new();
        self.media.retain(
            |slot| match slot.media.session.inner.snapshot().close_result {
                Some(result) => {
                    if slot.selection_id.is_none() && !slot.reported {
                        errors.extend(super::error::media_close_errors(&result));
                    }
                    false
                }
                None => true,
            },
        );
        for error in errors {
            self.record(error);
            self.media_close_failed = true;
        }
    }
    pub(super) fn ensure_open(&self) -> Result<()> {
        self.directory().ensure_open()
    }
    pub(super) fn directory(&self) -> &Directory {
        self.directory.state()
    }
    fn view(&self) -> LibraryView {
        self.directory()
            .page
            .clone()
            .with_thumbnails(self.thumbnails.view(self.directory()))
    }
}
fn queue_error<T>(error: mpsc::error::TrySendError<T>) -> LibraryError {
    match error {
        mpsc::error::TrySendError::Full(_) => LibraryError::Busy,
        mpsc::error::TrySendError::Closed(_) => LibraryError::Closed,
    }
}

async fn run(
    shared: Arc<Shared>,
    library: Library,
    client: Client,
    backing: Arc<Backing>,
    mut rx: mpsc::Receiver<Command>,
    capture: Arc<super::capture::Registry>,
) -> LibraryCloseReport {
    let library = Arc::new(library);
    let mut changes = library.watch();
    let mut command: Option<BoxFuture<'static, ()>> = None;
    let mut thumbnail: Option<BoxFuture<'static, ()>> = None;
    let mut validation = None;
    let mut stopping = false;
    loop {
        thumbnail_control::reap(&shared);
        if !stopping {
            // S1 keeps its admitted revision until its owned command settles.
            // Watch still seals guards immediately and coalesces the latest proof.
            if command.is_none() && validation.is_none() {
                validation = reconcile::start(&shared, &library, &client);
            }
            if thumbnail.is_none() {
                thumbnail = thumbnail_control::start(&shared, &client, &library.space(), &backing);
            }
        }
        if stopping && command.is_none() && thumbnail.is_none() && validation.is_none() {
            break;
        }
        let media = shared
            .lock()
            .media
            .iter()
            .map(|slot| slot.media.clone())
            .collect();
        tokio::select! { biased;
            _ = shared.stop.cancelled(), if !stopping => {
                stopping = true;
                #[cfg(unix)]
                shared.jobs.owner.cancel();
                rx.close();
                let session = capture.lock().as_ref().and_then(super::capture::Slot::session);
                if let Some(session) = session { session.begin_close(); }
            },
            event = changes.next(), if !stopping => {
                match event {
                    Some(Ok(value)) => {
                        let _ = shared.dispatch(&mut shared.lock(), Input::Send(Intent::Changed(value)));
                    }
                    Some(Err(error)) => { shared.fail(error.into()); },
                    None => { shared.fail(LibraryError::Unavailable); },
                }
            },
            _ = poll(&mut command), if command.is_some() => { command = None; },
            proof = poll(&mut validation), if validation.is_some() => {
                validation = None;
                reconcile::commit(&shared, proof);
            },
            value = rx.recv(), if !stopping && command.is_none() && validation.is_none() => {
                if let Some(value) = value {
                    command = Some(Box::pin(dispatch(shared.clone(), library.clone(), client.clone(), backing.clone(), value)));
                } else {
                    shared.fail(LibraryError::Closed);
                }
            },
            _ = poll(&mut thumbnail), if thumbnail.is_some() => { thumbnail = None; },
            _ = shared.wake.notified() => {},
            _ = thumbnail_control::media_changed(media) => {},
        }
    }
    rx.close();
    drop(changes);
    while let Some(command) = rx.recv().await {
        match command {
            #[cfg(unix)]
            Command::Capture {
                reply, registry, ..
            } => {
                // The queued input never entered Host admission; dropping it releases authorization.
                *registry.lock() = Some(super::capture::Slot::Settled(
                    super::CaptureCloseReport::settled(None, true),
                ));
                let _ = reply.send(Err(super::CaptureError::kind(
                    super::CaptureErrorKind::Closed,
                )));
            }
            Command::Page { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            Command::Open { reply, .. }
            | Command::Preview { reply, .. }
            | Command::RemoteRemux { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            Command::ProbeVideo { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            #[cfg(unix)]
            Command::Ready { reply, .. } | Command::Derive { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
        }
    }
    // Start is an owned command, so this slot cannot be replaced while close awaits it.
    // Drain Capture before any borrowed Client or Host close, also for embedded Libraries.
    #[cfg(unix)]
    if shared.jobs.owner.close().await.is_err() {
        shared.lock().record(LibraryError::Worker);
    }
    let capture = capture.close().await;
    let selection = shared.lock().selection.clone();
    if let Some(selection) = selection {
        selection.begin_close();
        selection.wait().await;
    }
    let (media, first_error, cleanup_failures, media_close_failed) = {
        let mut state = shared.lock();
        (
            std::mem::take(&mut state.media),
            state.failure,
            std::mem::take(&mut state.cleanup_failures),
            state.media_close_failed,
        )
    };
    for media in &media {
        media.media.begin_close();
    }
    let mut report = LibraryCloseReport {
        capture,
        first_error,
        cleanup_errors: Vec::new(),
        media_drained: !media_close_failed,
        cache_closed: false,
        client_local_drained: false,
        client_cleanup_acknowledged: false,
        host_closed: None,
    };
    for error in cleanup_failures {
        record(&mut report, error);
    }
    for (slot, result) in media
        .iter()
        .zip(join_all(media.iter().map(|slot| slot.media.close())).await)
    {
        if slot.selection_id.is_none() && !slot.reported {
            let errors = match result {
                Ok(result) => super::error::media_close_errors(&result).collect::<Vec<_>>(),
                Err(error) => vec![error],
            };
            for error in errors {
                report.media_drained = false;
                record(&mut report, error);
            }
        }
    }
    drop(media);
    thumbnail_control::reap(&shared);
    backing.close(&client, report).await
}

async fn poll<F: Future + Unpin>(future: &mut Option<F>) -> F::Output {
    match future {
        Some(future) => future.await,
        None => pending().await,
    }
}

async fn dispatch(
    shared: Arc<Shared>,
    library: Arc<Library>,
    client: Client,
    backing: Arc<Backing>,
    command: Command,
) {
    match command {
        #[cfg(unix)]
        Command::Capture {
            config,
            registry,
            reply,
        } => {
            let result = match backing.as_ref() {
                Backing::Native(native) => native.enable_capture(&client, config).await,
                Backing::Web(_) => Err(super::CaptureError::kind(
                    super::CaptureErrorKind::Unsupported,
                )),
            };
            match result {
                Ok(session) => {
                    let closing = {
                        let state = shared.lock();
                        *registry.lock() = Some(super::capture::Slot::Active(session.clone()));
                        state.directory().page.closing
                    };
                    if closing || reply.is_closed() {
                        let report = session.close().await;
                        let mut cleanup_errors =
                            report.first_error.iter().cloned().collect::<Vec<_>>();
                        cleanup_errors.extend(report.cleanup_errors.iter().cloned());
                        *registry.lock() = Some(super::capture::Slot::Settled(report));
                        let _ = reply.send(Err(super::CaptureError::Failed {
                            first_error: super::CaptureFailure {
                                kind: super::CaptureErrorKind::Closed,
                                error_id: None,
                            },
                            cleanup_errors,
                        }));
                    } else if reply.send(Ok(session.clone())).is_err() {
                        let report = session.close().await;
                        *registry.lock() = Some(super::capture::Slot::Settled(report));
                    }
                }
                Err(error) => {
                    // Both Host enable methods await failed-start cleanup before returning.
                    // A worker failure does not prove its local resource teardown completed.
                    let super::CaptureError::Failed {
                        first_error,
                        cleanup_errors,
                    } = &error;
                    let drained = first_error.kind != super::CaptureErrorKind::Worker
                        && cleanup_errors
                            .iter()
                            .all(|failure| failure.kind != super::CaptureErrorKind::Worker);
                    *registry.lock() = Some(super::capture::Slot::Settled(
                        super::CaptureCloseReport::settled(Some(error.clone()), drained),
                    ));
                    let _ = reply.send(Err(error));
                }
            }
        }
        Command::Page { id, query, reply } => {
            let result = load_page(&shared, &library, id, query).await;
            let _ = reply.send(result);
        }
        Command::Open {
            revision,
            entry,
            reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                let reservation = shared.reserve_foreground().await?;
                let media = backing.open_item(&client, library.space(), entry).await?;
                Ok(reservation.register(media, revision, None))
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            deliver(&shared, revision, result, reply).await;
        }
        Command::Preview {
            revision,
            original,
            mut reply,
        } => {
            let result = async {
                let _foreground = shared.foreground(&shared.stop).await?;
                super::preview::prepare(
                    &shared,
                    &backing,
                    &client,
                    library.space(),
                    revision,
                    original,
                    &mut reply,
                )
                .await
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            deliver(&shared, revision, result, reply).await;
        }
        Command::ProbeVideo {
            revision,
            original,
            mut reply,
        } => {
            let result = super::remux::prepare_probe(
                &shared,
                &backing,
                &client,
                library.space(),
                revision,
                original,
                &mut reply,
            )
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            super::remux::deliver_probe(&shared, revision, result, reply);
        }
        Command::RemoteRemux {
            revision,
            work,
            mut reply,
        } => {
            let result = super::remux::prepare_remux(
                &shared,
                &backing,
                &client,
                library.space(),
                revision,
                *work,
                &mut reply,
            )
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            deliver(&shared, revision, result, reply).await;
        }
        #[cfg(unix)]
        Command::Ready {
            revision,
            original,
            ready,
            reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                super::ready::prepare(
                    &shared,
                    backing.native()?,
                    &client,
                    library.space(),
                    original,
                    *ready,
                )
                .await
            }
            .await;
            deliver(&shared, revision, result, reply).await;
        }
        #[cfg(unix)]
        Command::Derive {
            revision,
            work,
            mut reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                super::ready::derive(
                    &shared,
                    backing.native()?,
                    &client,
                    library.space(),
                    work,
                    &mut reply,
                )
                .await
            }
            .await;
            deliver(&shared, revision, result, reply).await;
        }
    }
}

async fn load_page(shared: &Shared, library: &Library, id: TaskId, query: Query) -> Result<()> {
    {
        let state = shared.lock();
        state.ensure_open()?;
        if !state.directory.pending().contains(&id) {
            return Err(LibraryError::Cancelled);
        }
    }
    let Query::Children {
        parent,
        after,
        expected,
    } = query
    else {
        return Err(LibraryError::Worker);
    };
    let result = async {
        let before = library.state().await?;
        if expected
            .as_ref()
            .is_some_and(|stamp| !directory::same_stamp(stamp, &before))
        {
            return Err(LibraryError::NotReady);
        }
        let page = library.children(parent, after, LIBRARY_PAGE_SIZE).await?;
        let stamp = library.state().await?;
        if !directory::same_stamp(&before, &stamp) {
            return Err(LibraryError::NotReady);
        }
        Ok(Loaded {
            entries: page.entries.into_iter().map(entry).collect(),
            through: page.through,
            has_more: page.has_more,
            stamp,
            rows: Vec::new(),
        })
    }
    .await;
    shared
        .dispatch(&mut shared.lock(), Input::Receive { id, reply: result })
        .map(|_| ())
}

async fn deliver(
    shared: &Arc<Shared>,
    revision: u64,
    result: Result<Arc<Media>>,
    reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
) {
    let media = match result {
        Ok(media) => media,
        Err(error) => {
            let _ = reply.send(Err(error));
            return;
        }
    };
    let admission = {
        let state = shared.lock();
        if state.directory().page.closing {
            Err(LibraryError::Closed)
        } else if state.directory().page.revision != revision || reply.is_closed() {
            Err(LibraryError::Cancelled)
        } else {
            Ok(())
        }
    };
    if let Err(error) = admission {
        let closed = media.close().await;
        shared.media_failure(&media, closed);
        let _ = reply.send(Err(error));
        return;
    }
    if let Err(Ok(value)) = reply.send(Ok(Arc::new(TroveLibraryMedia { inner: media }))) {
        // Receiver disappeared after admission: the product retains and drains this source.
        let closed = value.inner.close().await;
        shared.media_failure(&value.inner, closed);
    }
}

fn refresh_after_conflict(shared: &Shared, previous: u64) {
    let _ = shared.dispatch(&mut shared.lock(), Input::Send(Intent::Conflict(previous)));
}

pub(super) fn entry(value: ItemEntry) -> LibraryEntry {
    LibraryEntry {
        item_id: value.item.id,
        display_name: value
            .edge
            .as_ref()
            .map(|edge| edge.name.clone())
            .unwrap_or(value.item.title),
        entry_id: value.edge.map(|edge| edge.id),
        kind: match value.item.kind {
            ItemContentKind::Metadata
                if value
                    .item
                    .types
                    .iter()
                    .any(|t| t == weft_core::items::DIRECTORY_TYPE) =>
            {
                LibraryItemKind::Folder
            }
            ItemContentKind::Metadata => LibraryItemKind::Metadata,
            ItemContentKind::Text => LibraryItemKind::Document,
            ItemContentKind::Structured => LibraryItemKind::Message,
            ItemContentKind::File => LibraryItemKind::File,
        },
        file: value.item.file.map(|file| LibraryFile {
            hash: file.hash,
            size: file.size,
            media_type: file.media_type,
        }),
    }
}
pub(super) fn record(report: &mut LibraryCloseReport, error: LibraryError) {
    if report.first_error.is_none() {
        report.first_error = Some(error);
    } else {
        report.cleanup_errors.push(error);
    }
}
fn failed_close() -> LibraryCloseReport {
    LibraryCloseReport {
        capture: None,
        first_error: Some(LibraryError::Worker),
        cleanup_errors: Vec::new(),
        media_drained: false,
        cache_closed: false,
        client_local_drained: false,
        client_cleanup_acknowledged: false,
        host_closed: None,
    }
}
