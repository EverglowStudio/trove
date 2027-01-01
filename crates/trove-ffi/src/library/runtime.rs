mod worker;
use worker::run;
#[cfg(all(test, unix))]
pub(super) mod close_tests;
#[cfg(all(test, unix))]
mod foreground_tests;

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
use rust_state::{Admission, Effect, Hub, Input, TaskId};
use std::future::{Future, pending};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use trove_core::library::Library;
use weft_core::{
    CancellationToken,
    items::{GetItem, ItemContentKind, ItemEntry, ItemFile, ItemSpaceKey},
};
use weft_core::{client::Client, task::Owned};

type Result<T> = std::result::Result<T, LibraryError>;

// Callers establish the local Unix route before using this evidence.
pub(super) fn local_daemon_interrupted(error: &weft_core::ConnectError) -> bool {
    #[cfg(unix)]
    if trove_host::is_local_grant_shutdown(error) {
        return true;
    }
    error.code == weft_core::ErrorCode::Unavailable
        && error.source_arc().is_some()
        && error.details.is_empty()
}

/// A speculative source has a single reader. A failed fill cancels that
/// candidate before MediaSession records a terminal operation failure.
/// Source close (including any retained storage error) is always forwarded.
struct AdjacentSource(Arc<dyn weft_media::MediaSource>);

impl weft_media::MediaSource for AdjacentSource {
    fn descriptor(&self) -> weft_media::SourceDescriptor {
        self.0.descriptor()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, weft_media::MediaResult<weft_media::SourceRead>> {
        Box::pin(async move {
            self.0
                .read_at(offset, length, cancel)
                .await
                .map_err(|_| weft_media::MediaError::Cancelled)
        })
    }

    fn close(&self) -> BoxFuture<'_, weft_media::MediaResult<()>> {
        self.0.close()
    }
}

pub(super) fn open_session(
    source: Arc<dyn weft_media::MediaSource>,
    adjacent: bool,
) -> weft_media::MediaResult<Arc<weft_media::MediaSession>> {
    weft_media::MediaSession::open(if adjacent {
        Arc::new(AdjacentSource(source))
    } else {
        source
    })
}

pub(super) enum ImageAccess {
    #[cfg(unix)]
    Local,
    #[cfg(unix)]
    Remote(Weak<super::authorized::AuthorizedCacheSource>),
    Web,
}

pub(super) struct Media {
    pub session: Arc<crate::TroveMediaSession>,
    pub info: LibraryMediaInfo,
    pub image_access: ImageAccess,
    pub owner: Weak<Shared>,
    pub revision: u64,
    pub target_validated: bool,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LibraryBackingIdentity {
    #[cfg(unix)]
    NativeLocal {
        owner_identity: String,
        root: std::path::PathBuf,
        workspace: String,
    },
    #[cfg(unix)]
    NativePair {
        owner_identity: String,
        root: std::path::PathBuf,
        workspace: String,
        pairing_id: String,
        base_url: String,
    },
    #[cfg(unix)]
    DaemonLocal {
        platform_sock: std::path::PathBuf,
        workspace: String,
    },
    #[cfg(unix)]
    DaemonPair {
        management_sock: std::path::PathBuf,
        workspace: String,
        pairing_id: String,
        base_url: String,
    },
    WebPeer {
        origin: String,
        workspace: String,
    },
    #[cfg(target_arch = "wasm32")]
    WebOpfs {
        owner_identity: String,
        workspace: String,
    },
}

pub(super) enum Backing {
    #[cfg(unix)]
    Native(super::native::Native),
    #[cfg(unix)]
    Daemon(super::daemon::Daemon),
    Web(super::web::Web),
}

impl Backing {
    fn daemon_location(&self) -> Option<&super::LibraryLocation> {
        match self {
            #[cfg(unix)]
            Self::Daemon(daemon) => Some(&daemon.location),
            _ => None,
        }
    }

    pub(super) async fn verify_pairing_live(&self, space: &ItemSpaceKey) -> Result<()> {
        match self {
            #[cfg(unix)]
            Self::Native(native) => native.verify_pairing_active(space).await,
            #[cfg(unix)]
            Self::Daemon(daemon) => daemon.verify_pairing_active().await,
            Self::Web(_) => {
                let _ = space;
                Ok(())
            }
        }
    }

    pub(super) async fn verify_pairing_live_ui(
        &self,
        space: &ItemSpaceKey,
    ) -> std::result::Result<(), trove_ui::UiError> {
        match self {
            #[cfg(unix)]
            Self::Native(native) => native.verify_pairing_active_ui(space).await,
            #[cfg(unix)]
            Self::Daemon(daemon) => daemon.verify_pairing_active_ui().await,
            Self::Web(_) => {
                let _ = space;
                Ok(())
            }
        }
    }

    pub(super) fn identity(&self, workspace: &str) -> LibraryBackingIdentity {
        match self {
            #[cfg(unix)]
            Self::Native(native) => match &native.location {
                super::LibraryLocation::Local => LibraryBackingIdentity::NativeLocal {
                    owner_identity: native.owner_identity(),
                    root: native.root_path(),
                    workspace: workspace.to_owned(),
                },
                super::LibraryLocation::Pair { pairing_id } => LibraryBackingIdentity::NativePair {
                    owner_identity: native.owner_identity(),
                    root: native.root_path(),
                    workspace: workspace.to_owned(),
                    pairing_id: pairing_id.clone(),
                    base_url: native.pairing_base_url().unwrap_or_default(),
                },
            },
            #[cfg(unix)]
            Self::Daemon(daemon) => match daemon.pairing_identity() {
                Some((management_sock, ws, pairing_id, base_url)) => {
                    LibraryBackingIdentity::DaemonPair {
                        management_sock,
                        workspace: ws,
                        pairing_id,
                        base_url,
                    }
                }
                None => LibraryBackingIdentity::DaemonLocal {
                    platform_sock: daemon.platform_sock.clone(),
                    workspace: workspace.to_owned(),
                },
            },
            Self::Web(web) => match web {
                super::web::Web::Peer { origin, .. } => LibraryBackingIdentity::WebPeer {
                    origin: origin.clone(),
                    workspace: workspace.to_owned(),
                },
                #[cfg(target_arch = "wasm32")]
                super::web::Web::Opfs { owner, .. } => LibraryBackingIdentity::WebOpfs {
                    owner_identity: owner.identity().to_owned(),
                    workspace: workspace.to_owned(),
                },
            },
        }
    }

    async fn open_item(
        &self,
        client: &Client,
        space: ItemSpaceKey,
        entry: LibraryEntry,
        options: OpenOptions<'_>,
    ) -> Result<Media> {
        let expected = entry.file.as_ref().ok_or(LibraryError::InvalidInput)?;
        let get = GetItem {
            space,
            item_id: entry.item_id.clone(),
        };
        let resolve = async {
            self.verify_pairing_live(&get.space).await?;
            client
                .item_get_file_meta(get.clone())
                .await
                .map_err(LibraryError::from)
        };
        let actual = match options.preflight {
            // Web control calls must drain. Native speculative lookups hold
            // no reader yet and may stop as soon as their waiter leaves.
            Some(cancel) if !matches!(self, Self::Web(_)) => tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(LibraryError::Cancelled),
                result = resolve => result?,
            },
            _ => resolve.await?,
        };
        if actual.hash != expected.hash || actual.size != expected.size {
            return Err(LibraryError::VersionChanged);
        }
        let representation = weft_media::Representation::Original;
        #[cfg(unix)]
        let bindings = super::authorized::AuthorizedFileBindings {
            source: super::authorized::BoundItemFile {
                item: get,
                expected_hash: actual.hash.clone(),
                expected_size: actual.size,
            },
            derived_output: None,
        };
        match self {
            #[cfg(unix)]
            Self::Native(native) => {
                native
                    .open_source(client, actual, entry, representation, bindings, options)
                    .await
            }
            #[cfg(unix)]
            Self::Daemon(daemon) => {
                daemon
                    .open_source(client, actual, entry, representation, bindings, options)
                    .await
            }
            Self::Web(web) => {
                web.open_source(client, actual, entry, representation, options.adjacent)
                    .await
            }
        }
    }

    #[cfg(unix)]
    fn native(&self) -> Result<&super::native::Native> {
        match self {
            Self::Native(native) => Ok(native),
            Self::Daemon(_) | Self::Web(_) => Err(LibraryError::Unsupported),
        }
    }

    async fn close(&self, client: &Client, report: LibraryCloseReport) -> LibraryCloseReport {
        match self {
            #[cfg(unix)]
            Self::Native(native) => native.close(client, report).await,
            #[cfg(unix)]
            Self::Daemon(daemon) => daemon.close(client, report).await,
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
    foreground: mpsc::Sender<ForegroundOpen>,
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
    directory: Hub<Directory>,
    pub(super) media: Vec<MediaSlot>,
    pub(super) reserved: usize,
    capacity_changed: watch::Sender<()>,
    selection: Option<Arc<Selection>>,
    disconnect: Option<LibraryError>,
    workspace_denied: bool,
    daemon_interrupted: bool,
    // Monotonic across every error owner. A positive report also requires a failure.
    only_cover_failures: bool,
    failure: Option<LibraryError>,
    cleanup_failures: Vec<LibraryError>,
    media_close_failed: bool,
    pub(super) thumbnails: Thumbnails,
    pub(super) foreground: bool,
    pub(super) control_uncertain: bool,
}

pub(super) struct MediaSlot {
    pub(super) media: Arc<Media>,
    adjacent: Option<watch::Sender<Prefetch>>,
    // Selection completion owns these errors; never merge the same child twice.
    selection_id: Option<u64>,
    reported: bool,
    cover: bool,
}

struct MediaFailure {
    errors: Vec<LibraryError>,
    interrupted_cover: bool,
}

impl MediaSlot {
    // Explicit observation, pruning and final drain consume the same retained
    // report once. A failed wait still leaves that report for a later observer.
    fn claim(&mut self, result: Result<weft_media::MediaCloseResult>) -> Option<MediaFailure> {
        if self.selection_id.is_some() || self.reported {
            return None;
        }
        self.reported = result.is_ok();
        let report = match result {
            Ok(report) => report,
            Err(error) => {
                return Some(MediaFailure {
                    errors: vec![error],
                    interrupted_cover: false,
                });
            }
        };
        let errors: Vec<_> = super::error::media_close_errors(&report).collect();
        if errors.is_empty() {
            return None;
        }
        let interrupted_cover = self.cover
            && report.first_error == Some(weft_media::MediaError::Io)
            && report.cleanup_errors.is_empty()
            && report.omitted_cleanup_errors == 0
            && match &self.media.image_access {
                #[cfg(unix)]
                ImageAccess::Remote(source) => source
                    .upgrade()
                    .is_some_and(|s| s.interrupted_read_closed()),
                _ => false,
            };
        Some(MediaFailure {
            errors,
            interrupted_cover,
        })
    }
}

/// Pending opens and live/draining media share the same five slots.
pub(super) struct Reservation {
    pub(super) shared: Arc<Shared>,
    pub(super) pending: bool,
}

impl Reservation {
    pub fn register(self, media: Media, revision: u64, selection_id: Option<u64>) -> Arc<Media> {
        self.register_source(media, revision, selection_id, None, false)
    }

    fn register_source(
        mut self,
        mut media: Media,
        revision: u64,
        selection_id: Option<u64>,
        adjacent: Option<watch::Sender<Prefetch>>,
        cover: bool,
    ) -> Arc<Media> {
        media.owner = Arc::downgrade(&self.shared);
        #[cfg(unix)]
        if let ImageAccess::Remote(source) = &media.image_access
            && let Some(source) = source.upgrade()
        {
            source.attach_owner(media.owner.clone());
        }
        media.revision = revision;
        let media = Arc::new(media);
        let mut state = self.shared.lock();
        state.reserved -= 1;
        self.pending = false;
        if adjacent.is_some() {
            // A cover may have started waiting during the speculative open.
            state.capacity_changed.send_replace(());
        }
        state.media.push(MediaSlot {
            adjacent,
            media: media.clone(),
            selection_id,
            reported: false,
            cover,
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
            let mut state = self.shared.lock();
            state.reserved -= 1;
            state.capacity_changed.send_replace(());
            self.shared.wake.notify_one();
        }
    }
}

#[derive(Default)]
pub(super) struct OpenOptions<'a> {
    pub adjacent: bool,
    pub preflight: Option<&'a CancellationToken>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Prefetch {
    Pending,
    Claimed,
    Yielding,
}

impl Prefetch {
    pub(crate) fn transition(&mut self, next: Self) -> bool {
        if *self != Self::Pending {
            return false;
        }
        *self = next;
        true
    }
}

pub(super) enum TargetUse {
    Foreground,
    Adjacent(watch::Sender<Prefetch>),
    Cover,
}

// The observer and queued command can each retire an unclaimed cover.
// Once the worker takes the reservation, only normal open/drain can release it.
struct QueuedCover(Arc<Mutex<Option<Reservation>>>);

impl QueuedCover {
    fn pair(reservation: Reservation) -> (Self, Self) {
        let slot = Arc::new(Mutex::new(Some(reservation)));
        (Self(slot.clone()), Self(slot))
    }

    fn take(&self) -> Option<Reservation> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }
}

impl Drop for QueuedCover {
    fn drop(&mut self) {
        // Reservation::drop acquires Shared only after the handoff lock is free.
        drop(self.take());
    }
}

enum TargetAdmission {
    Foreground,
    Adjacent(watch::Sender<Prefetch>, CancellationToken),
    Cover(QueuedCover, CancellationToken),
}

// A queued foreground open consumes one of the same 16 command permits.
// Only the worker releases it, at dispatch or shutdown.
struct ForegroundOpen {
    permit: mpsc::OwnedPermit<Command>,
    entry: LibraryEntry,
    reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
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
    OpenTarget {
        admission: TargetAdmission,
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
    pub(super) fn matches_management_socket(&self, socket: &str) -> bool {
        matches!(self.backing.as_ref(), Backing::Daemon(daemon)
            if daemon.location == super::LibraryLocation::Local
                && daemon.management_sock.as_deref() == Some(socket))
    }

    #[cfg(unix)]
    pub(super) fn job_access(&self, token: Option<&str>) -> Result<super::job_progress::Access> {
        use super::{LibraryLocation, job_progress::Access};
        self.shared.lock().ensure_open()?;
        match self.backing.as_ref() {
            Backing::Native(native) => match (&native.location, token) {
                (LibraryLocation::Local, None) => Ok(Access::Local(native.host.get().management())),
                (LibraryLocation::Pair { .. }, Some(token)) => {
                    trove_host::browser_capture::paired_management_client(&self.client, token)
                        .map(|client| Access::Paired {
                            client: Box::new(client),
                            backing: self.backing.clone(),
                        })
                        .map_err(|_| LibraryError::InvalidInput)
                }
                _ => Err(LibraryError::Unsupported),
            },
            Backing::Daemon(daemon) => match (&daemon.location, token) {
                (LibraryLocation::Local, None) => {
                    let Some(sock) = daemon.management_sock.as_deref() else {
                        return Err(LibraryError::Unsupported);
                    };
                    let (_, mgmt) = super::daemon::unix_management_client(sock)?;
                    Ok(Access::Paired {
                        client: Box::new(mgmt),
                        backing: self.backing.clone(),
                    })
                }
                (LibraryLocation::Pair { .. }, Some(token)) => {
                    trove_host::browser_capture::paired_management_client(&self.client, token)
                        .map(|client| Access::Paired {
                            client: Box::new(client),
                            backing: self.backing.clone(),
                        })
                        .map_err(|_| LibraryError::InvalidInput)
                }
                _ => Err(LibraryError::Unsupported),
            },
            Backing::Web(_) => Err(LibraryError::Unsupported),
        }
    }

    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    pub(crate) fn workspace_id(&self) -> &str {
        &self.space.workspace_id
    }

    pub(crate) async fn verify_pairing_live(&self) -> Result<()> {
        if self.is_closed() {
            return Err(LibraryError::Closed);
        }
        self.backing.verify_pairing_live(&self.space).await
    }

    pub(crate) async fn verify_pairing_live_ui(
        &self,
    ) -> std::result::Result<(), trove_ui::UiError> {
        if self.is_closed() {
            return Err(trove_ui::UiError::new(
                trove_ui::UiErrorCode::Closed,
                "library session closed",
            ));
        }
        self.backing.verify_pairing_live_ui(&self.space).await
    }

    #[cfg(test)]
    pub(super) fn backing(&self) -> &Backing {
        &self.backing
    }

    pub(crate) fn backing_identity(&self) -> LibraryBackingIdentity {
        self.backing.identity(&self.space.workspace_id)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.client.lifetime().is_cancelled() || self.shared.lock().ensure_open().is_err()
    }

    #[cfg(unix)]
    pub(crate) fn native_host(&self) -> Option<Arc<trove_host::TroveHost>> {
        match self.backing.as_ref() {
            Backing::Native(native) => Some(native.host.get().clone()),
            Backing::Daemon(_) | Backing::Web(_) => None,
        }
    }

    pub(crate) fn core_library(&self) -> (Library, Option<Client>) {
        #[cfg(unix)]
        if let Backing::Native(native) = self.backing.as_ref()
            && native.location == super::LibraryLocation::Local
        {
            return (
                Library::local(
                    native.host.get().files().owner(),
                    self.space.workspace_id.clone(),
                ),
                None,
            );
        }
        #[cfg(target_arch = "wasm32")]
        if let Backing::Web(super::web::Web::Opfs { owner, .. }) = self.backing.as_ref() {
            return (
                Library::local(owner.clone(), self.space.workspace_id.clone()),
                None,
            );
        }
        let independent = self.client.independent();
        (
            Library::new(independent.clone(), self.space.workspace_id.clone()),
            Some(independent),
        )
    }

    pub(crate) fn has_management_sock(&self) -> bool {
        #[cfg(unix)]
        {
            match self.backing.as_ref() {
                Backing::Native(native) => native.location == super::LibraryLocation::Local,
                Backing::Daemon(daemon) => {
                    daemon.location == super::LibraryLocation::Local
                        && daemon.management_sock.is_some()
                }
                Backing::Web(_) => false,
            }
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub(crate) fn is_remote_media(&self) -> bool {
        #[cfg(unix)]
        {
            match self.backing.as_ref() {
                Backing::Native(native) => {
                    matches!(native.location, super::LibraryLocation::Pair { .. })
                }
                Backing::Daemon(daemon) => {
                    matches!(daemon.location, super::LibraryLocation::Pair { .. })
                }
                Backing::Web(_) => true,
            }
        }
        #[cfg(not(unix))]
        {
            match self.backing.as_ref() {
                Backing::Web(super::web::Web::Peer { .. }) => true,
                #[cfg(target_arch = "wasm32")]
                Backing::Web(super::web::Web::Opfs { .. }) => false,
            }
        }
    }

    pub fn new(client: Client, workspace: String, backing: Backing) -> Arc<Self> {
        let library = Library::new(client.clone(), workspace);
        let shared = Arc::new(Shared::new(library.space()));
        let (tx, rx) = mpsc::channel(LIBRARY_COMMAND_CAPACITY);
        let (foreground, opens) = mpsc::channel(LIBRARY_COMMAND_CAPACITY);
        let (complete, done) = Owned::channel(shared.stop.clone(), failed_close);
        let backing = Arc::new(backing);
        let capture = Arc::new(super::capture::Registry::default());
        let runtime = Arc::new(Self {
            shared: shared.clone(),
            client: client.clone(),
            space: library.space(),
            backing: backing.clone(),
            tx,
            foreground,
            done,
            capture: capture.clone(),
        });
        // The owned worker holds Shared, never Runtime or a foreign object.
        // Detaching a method/close observer cannot cancel accepted resource work.
        let worker = weft_core::spawn(run(shared, library, client, backing, rx, opens, capture));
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
            let terminal_error = state.disconnect.or(report.first_error);
            let _ = final_state.dispatch(&mut state, Input::Send(Intent::Closed(terminal_error)));
            complete.finish(report);
        }));
        runtime
    }

    pub fn snapshot(&self) -> LibraryView {
        self.shared.snapshot()
    }

    pub fn capture_ready(&self, id: &str) -> Option<super::LibraryCaptureReady> {
        let session = self.capture.lock().as_ref()?.session()?;
        let file = session.ready_file(id)?;
        let state = self.shared.lock();
        state.ensure_open().ok()?;
        let entry = file.current_entry(state.directory());
        Some(super::LibraryCaptureReady { file, entry })
    }

    pub async fn enable_capture(
        &self,
        config: super::CaptureConfig,
        management_token: Option<String>,
    ) -> std::result::Result<Arc<super::TroveCaptureSession>, super::CaptureError> {
        use super::{CaptureError, CaptureErrorKind};
        #[cfg(unix)]
        {
            self.verify_pairing_live().await.map_err(|err| {
                CaptureError::kind(match err {
                    LibraryError::Closed => CaptureErrorKind::Closed,
                    LibraryError::PermissionDenied => CaptureErrorKind::PermissionDenied,
                    _ => CaptureErrorKind::Unavailable,
                })
            })?;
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
    #[cfg(unix)]
    pub(super) async fn initial_refresh(&self) -> Result<()> {
        // Before publication there is no user navigation to supersede. An
        // arriving Item batch can retire the first query or change its stamp
        // between reads. Reissue a bounded number of fully authorized reads.
        for _ in 0..2 {
            match self.refresh().await {
                Err(LibraryError::Cancelled | LibraryError::NotReady) if !self.is_closed() => {}
                result => return result,
            }
        }
        self.refresh().await
    }

    pub async fn next_page(&self) -> Result<()> {
        self.page(Navigation::Next).await
    }

    async fn page(&self, navigation: Navigation) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        {
            let mut state = self.shared.lock();
            // A full queue cannot change the page or mask a rejected navigation.
            let permit = match self.tx.try_reserve() {
                Ok(permit) => permit,
                Err(error) => {
                    state.directory().admit(&navigation)?;
                    return Err(queue_error(error));
                }
            };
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

    pub async fn open_media_target(
        &self,
        target: super::LibraryMediaOpenTarget,
        purpose: TargetUse,
    ) -> Result<Arc<TroveLibraryMedia>> {
        if target.item_id.is_empty() || target.expected_hash.is_empty() {
            return Err(LibraryError::InvalidInput);
        }
        let entry = LibraryEntry {
            item_id: target.item_id,
            entry_id: (!target.entry_id.is_empty()).then_some(target.entry_id),
            display_name: target.display_name,
            kind: LibraryItemKind::File,
            file: Some(LibraryFile {
                hash: target.expected_hash,
                size: target.expected_size,
                media_type: target.media_type,
            }),
        };
        match purpose {
            TargetUse::Foreground => {
                let (reply, receive) = oneshot::channel();
                {
                    let state = self.shared.lock();
                    state.ensure_open()?;
                    let permit = self.tx.clone().try_reserve_owned().map_err(queue_error)?;
                    self.foreground
                        .try_send(ForegroundOpen {
                            permit,
                            entry,
                            reply,
                        })
                        .map_err(queue_error)?;
                }
                receive.await.map_err(|_| LibraryError::Worker)?
            }
            TargetUse::Adjacent(signal) => {
                // Dropping a speculative waiter interrupts only pre-resource checks.
                let guard = CancellationToken::new().drop_guard();
                self.submit(|_, reply| {
                    Ok(Command::OpenTarget {
                        entry,
                        admission: TargetAdmission::Adjacent(signal, guard.token().clone()),
                        reply,
                    })
                })
                .await
            }
            TargetUse::Cover => self.open_cover(entry).await,
        }
    }

    // Wait outside the serial worker. An old viewport can still be draining
    // when the new viewport arrives. Keep the final slot for foreground opens.
    async fn open_cover(&self, entry: LibraryEntry) -> Result<Arc<TroveLibraryMedia>> {
        let guard = CancellationToken::new().drop_guard();
        let (reply, receive) = oneshot::channel();
        let _observer = loop {
            let permit = tokio::select! {
                _ = self.shared.stop.cancelled() => return Err(LibraryError::Closed),
                permit = self.tx.reserve() => permit.map_err(|_| LibraryError::Closed)?,
            };
            let mut released = {
                let mut state = self.shared.lock();
                state.ensure_open()?;
                state.prune();
                if state.media.len() + state.reserved + 1 < LIBRARY_MAX_MEDIA {
                    state.reserved += 1;
                    let (observer, queued) = QueuedCover::pair(Reservation {
                        shared: self.shared.clone(),
                        pending: true,
                    });
                    let admission = TargetAdmission::Cover(queued, guard.token().clone());
                    permit.send(Command::OpenTarget {
                        entry,
                        admission,
                        reply,
                    });
                    break observer;
                }
                // All waiters share one surrender until the owner actually drains.
                let mut adjacent = state
                    .media
                    .iter()
                    .rev()
                    .filter_map(|slot| slot.adjacent.as_ref());
                if !adjacent
                    .clone()
                    .any(|signal| *signal.borrow() == Prefetch::Yielding)
                {
                    adjacent.any(|signal| {
                        signal.send_if_modified(|phase| phase.transition(Prefetch::Yielding))
                    });
                }
                state.capacity_changed.subscribe()
            };
            drop(permit);
            tokio::select! {
                _ = self.shared.stop.cancelled() => return Err(LibraryError::Closed),
                result = released.changed() => result.map_err(|_| LibraryError::Closed)?,
            }
        };
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    async fn submit<T>(
        &self,
        command: impl FnOnce(&Directory, oneshot::Sender<Result<T>>) -> Result<Command>,
    ) -> Result<T> {
        let (reply, receive) = oneshot::channel();
        {
            let state = self.shared.lock();
            state.ensure_open()?;
            let command = command(state.directory(), reply)?;
            self.tx.try_send(command).map_err(queue_error)?;
        }
        receive.await.map_err(|_| LibraryError::Worker)?
    }

    pub(super) async fn open_matching(&self, target: Target) -> Result<Arc<TroveLibraryMedia>> {
        self.submit(|directory, reply| {
            Ok(Command::Open {
                revision: directory.page.revision,
                entry: directory.resolve(&target)?,
                reply,
            })
        })
        .await
    }

    pub async fn preview_image(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryMedia>> {
        self.submit(|directory, reply| {
            Ok(Command::Preview {
                revision: directory.page.revision,
                original,
                reply,
            })
        })
        .await
    }

    pub async fn probe_video(
        &self,
        original: Arc<TroveLibraryMedia>,
    ) -> Result<Arc<TroveLibraryVideoProbe>> {
        self.submit(|directory, reply| {
            directory.ready()?;
            Ok(Command::ProbeVideo {
                revision: directory.page.revision,
                original,
                reply,
            })
        })
        .await
    }

    pub async fn remote_remux(
        &self,
        probe: Arc<TroveLibraryVideoProbe>,
        streams: Vec<u32>,
    ) -> Result<Arc<TroveLibraryMedia>> {
        let work = Box::new(super::remux::RemuxWork::new(probe, streams)?);
        self.submit(|directory, reply| {
            directory.ready()?;
            Ok(Command::RemoteRemux {
                revision: directory.page.revision,
                work,
                reply,
            })
        })
        .await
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
            target_validated: original.inner.target_validated,
        };
        self.shared
            .dispatch(&mut state, Input::Send(Intent::Select(captured)))?;
        let selection_id = state.directory().selection_id;
        let key = ImageSelectionKey {
            selection_id,
            selected_page_revision: state.directory().page.revision,
            navigation_epoch: state.directory().navigation_epoch,
            target_validated: original.inner.target_validated,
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
        self.submit(|directory, reply| {
            Ok(Command::Ready {
                revision: directory.page.revision,
                original,
                ready: Box::new(ready),
                reply,
            })
        })
        .await
    }

    #[cfg(unix)]
    pub async fn derive_image(
        &self,
        work: super::ready::ImageWork,
    ) -> Result<Arc<TroveLibraryMedia>> {
        self.submit(|directory, reply| {
            Ok(Command::Derive {
                revision: directory.page.revision,
                work,
                reply,
            })
        })
        .await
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
            directory: Hub::new(Directory::default()),
            media: Vec::new(),
            reserved: 0,
            capacity_changed: watch::channel(()).0,
            selection: None,
            disconnect: None,
            workspace_denied: false,
            daemon_interrupted: false,
            only_cover_failures: true,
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
        mut input: Input<Intent, directory::Read>,
    ) -> Result<Option<(TaskId, Query)>> {
        // Swift consumes both closing and closed views. Preserve the actual watch
        // failure in disconnect and leave operation and drain results untouched.
        if state.workspace_denied
            && state.disconnect == Some(LibraryError::Unavailable)
            && let Input::Send(Intent::Close(error) | Intent::Closed(error)) = &mut input
            && *error == state.disconnect
        {
            *error = Some(LibraryError::PermissionDenied);
        }
        // A stale page or row proof can still carry a real authorization denial.
        if let Input::Receive { reply, .. } = &input
            && matches!(reply.result, Err(LibraryError::PermissionDenied))
        {
            state.only_cover_failures = false;
        }
        let generation = state.directory().generation;
        let transition = super::metrics::apply(&mut state.directory, input, &self.metrics);
        if transition.step.admission != Admission::Applied {
            state.ensure_open()?;
            return Err(LibraryError::Cancelled);
        }
        let mut query = None;
        for effect in transition.step.effects {
            match effect {
                Effect::Run { id, work } => query = Some((id, work)),
                // Already-issued Client reads finish on their original owner. Queued
                // reads check the same Hub task set before touching storage.
                Effect::Cancel { .. } => {}
                Effect::Notify { .. } => unreachable!("directory reads require a reply"),
            }
        }
        let mut error = None;
        for fact in transition.step.facts {
            match fact {
                Fact::Invalidate(reason) => {
                    state.thumbnails.withdraw();
                    let closing = state.directory().page.closing;
                    if let Some(selection) = &state.selection
                        && (closing || !selection.is_target_validated())
                    {
                        // The parent already owns the disconnect. Let the image report
                        // only its own failures when it drains.
                        let disconnecting = closing && state.disconnect.is_some();
                        if let Some(error) = reason
                            && !disconnecting
                        {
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
        // A second change during pending validation can leave the visible
        // fields unchanged. In-flight remux still needs to check the new source.
        let changed = generation != state.directory().generation;
        self.views.send_if_modified(|old| {
            if !changed && *old == view {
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
    // A failed preflight belongs to its caller, not to the cleanup report.
    // Retain only its veto, even if the observer has already detached.
    pub(super) fn observe_access_error(&self, error: LibraryError) {
        if error == LibraryError::PermissionDenied {
            self.lock().only_cover_failures = false;
        }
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
        let revision_ok = original.inner.target_validated
            || (state.directory().page.revision == revision && original.inner.revision == revision);
        if !revision_ok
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
        if let Some(failure) = state
            .media
            .iter_mut()
            .find(|slot| Arc::ptr_eq(&slot.media, media))
            .and_then(|slot| slot.claim(result))
        {
            state.record_media(failure);
        }
    }
    fn fail_watch(
        &self,
        daemon_location: Option<&super::LibraryLocation>,
        error: Option<weft_core::ConnectError>,
    ) {
        use weft_core::ErrorCode;

        // connect-rust 59f5f8d classify_body_read_error flattens Weft's Unix
        // transport error into Internal and discards its source.
        const BODY_FAILURE: &str =
            "failed to read response body: unavailable: HTTP response body failed: ";

        if !matches!(daemon_location, Some(super::LibraryLocation::Local)) {
            self.fail(error.map_or(LibraryError::Unavailable, LibraryError::from));
            return;
        }

        // Keep the session error separate from failures of the resource drain.
        let (disconnect, daemon_interrupted) = match error {
            None => (LibraryError::Unavailable, false),
            Some(err) => match err.code {
                ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => {
                    (LibraryError::PermissionDenied, false)
                }
                ErrorCode::Canceled => (LibraryError::Cancelled, false),
                ErrorCode::DeadlineExceeded => (LibraryError::Unavailable, false),
                // Database failures also use Unavailable but lack both witnesses.
                ErrorCode::Unavailable if local_daemon_interrupted(&err) => {
                    (LibraryError::Unavailable, true)
                }
                ErrorCode::Internal
                    if err.source_arc().is_none()
                        && err
                            .message
                            .as_deref()
                            .and_then(|m| m.strip_prefix(BODY_FAILURE))
                            .is_some_and(|cause| !cause.trim().is_empty()) =>
                {
                    (LibraryError::Unavailable, true)
                }
                _ => return self.fail(err.into()),
            },
        };
        let mut state = self.lock();
        state.disconnect = Some(disconnect);
        // An ordinary close already in progress must not become a reconnect.
        state.daemon_interrupted = daemon_interrupted && !state.directory().page.closing;
        self.stop_with_error(&mut state, disconnect);
    }

    fn fail(&self, error: LibraryError) {
        let mut state = self.lock();
        state.only_cover_failures = false;
        state.failure.get_or_insert(error);
        self.stop_with_error(&mut state, error);
    }

    fn stop_with_error(&self, state: &mut State, error: LibraryError) {
        let _ = self.dispatch(state, Input::Send(Intent::Close(Some(error))));
        self.stop.cancel();
        for media in &state.media {
            media.media.begin_close();
        }
    }
    pub(super) fn reserve(self: &Arc<Self>) -> Result<Reservation> {
        self.reserve_with_headroom(0)
    }

    fn reserve_with_headroom(self: &Arc<Self>, spare: usize) -> Result<Reservation> {
        let mut state = self.lock();
        state.ensure_open()?;
        state.prune();
        if state.media.len() + state.reserved + spare >= LIBRARY_MAX_MEDIA {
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
        if (!key.target_validated && state.directory().navigation_epoch != key.navigation_epoch)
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
        state.only_cover_failures &= report.operation_settled && report.media_drained;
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
        self.only_cover_failures = false;
        self.failure.get_or_insert(primary);
        // Preserve the existing first cleanup group; preview validation bounds it.
        if self.cleanup_failures.is_empty() {
            self.cleanup_failures.extend(cleanup);
        }
    }

    fn interrupted_cover_reads_only(&self) -> bool {
        self.daemon_interrupted
            && self.only_cover_failures
            && self.media_close_failed
            && self.failure.is_some()
            && !self.control_uncertain
            && self.reserved == 0
            && self.media.is_empty()
            && self.thumbnails.done.completed().is_some_and(|done| {
                done.operation_settled
                    && done.media_drained
                    && done.first_error.is_none()
                    && done.cleanup_errors.is_empty()
            })
    }

    fn record_media(&mut self, failure: MediaFailure) {
        self.only_cover_failures &= failure.interrupted_cover;
        for error in failure.errors {
            self.push_error(error);
        }
        self.media_close_failed = true;
    }

    pub(super) fn record(&mut self, error: LibraryError) {
        self.only_cover_failures = false;
        self.push_error(error);
    }

    fn push_error(&mut self, error: LibraryError) {
        if self.failure.is_none() {
            self.failure = Some(error);
        } else {
            self.cleanup_failures.push(error);
        }
    }

    pub(super) fn prune(&mut self) {
        let previous = self.media.len();
        let mut failures = Vec::new();
        self.media.retain_mut(
            |slot| match slot.media.session.inner.snapshot().close_result {
                Some(result) => {
                    if let Some(failure) = slot.claim(Ok(result)) {
                        failures.push(failure);
                    }
                    false
                }
                None => true,
            },
        );
        if self.media.len() < previous {
            self.capacity_changed.send_replace(());
        }
        for failure in failures {
            self.record_media(failure);
        }
    }
    pub(super) fn ensure_open(&self) -> Result<()> {
        self.directory().ensure_open()
    }
    pub(super) fn directory(&self) -> &Directory {
        self.directory.state()
    }
    fn view(&self) -> LibraryView {
        self.directory
            .view()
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
    report.interrupted_cover_reads_only = false;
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
        interrupted_cover_reads_only: false,
        cache_closed: false,
        client_local_drained: false,
        client_cleanup_acknowledged: false,
        host_closed: None,
    }
}
