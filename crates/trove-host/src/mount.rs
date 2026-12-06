//! macOS FSKit composition owned by the same Trove host, Owner and CAS.
//! Only a successful OS mount, a matching mount table entry and the shared
//! host's strict Attach can produce `Mounted`.

mod command;
pub mod derived;
mod filesystem;
mod recent;
mod reclamation;
mod trash;
pub use derived::recent::NAME as RECENTLY_DELETED_NAME;
pub use trash::RemoteVolume;
#[cfg(test)]
mod tests;
mod transport;

use crate::{Completion, Error, Result, TroveHost};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
pub use weft_file_cache::CacheLimits;
use weft_file_host::{FileHost, mount::MountHost};
pub use weft_writeback::Limits as WritebackLimits;

/// Wait for the exact mount root and selected saved View Items on the local replica.
/// A warm reopen reads them immediately even when its metadata peer is offline.
pub async fn wait_for_inputs(
    host: &TroveHost,
    workspace: &str,
    root: &str,
    saved_views: &[&str],
    deadline: std::time::Duration,
) -> Result<()> {
    use trove_core::library::views::saved::SAVED_VIEW_TYPE;
    use weft_core::items::{DIRECTORY_TYPE, GetItem, ItemContentKind, ItemSpaceKey};
    let owner = host.files().owner();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace.into(),
    };
    let mut changes = owner.changes();
    tokio::time::timeout(deadline, async {
        let inputs = std::iter::once((root, DIRECTORY_TYPE))
            .chain(saved_views.iter().map(|id| (*id, SAVED_VIEW_TYPE)));
        for (id, required_type) in inputs {
            loop {
                changes.borrow_and_update().clone()?;
                match owner
                    .item_get(GetItem {
                        space: space.clone(),
                        item_id: id.to_owned(),
                    })
                    .await
                {
                    Ok(item)
                        if item.summary.kind == ItemContentKind::Metadata
                            && item.summary.types.iter().any(|ty| ty == required_type) =>
                    {
                        break;
                    }
                    Ok(_) => {
                        return Err(Error::Invalid("unexpected mount root or saved View type"));
                    }
                    Err(error) if error.code == weft_core::ErrorCode::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                changes
                    .changed()
                    .await
                    .map_err(|_| Error::Invalid("local organization stream stopped"))?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| Error::Invalid("mount metadata did not arrive before the deadline"))?
}

/// The root Item and mount directory must already exist. No namespace override
/// or automatic library/schema creation is accepted by the product mount API.
#[derive(Clone)]
pub struct Config {
    pub workspace_id: String,
    pub root_item_id: String,
    pub mount_id: String,
    pub path: PathBuf,
    pub volume_name: String,
    pub uid: u32,
    pub gid: u32,
    pub max_realized_entries: u64,
    pub cache: CacheLimits,
    pub writeback: WritebackLimits,
    /// Paired remote bytes and, when explicitly configured, their library authority.
    pub remote: Option<RemoteVolume>,
}

impl Config {
    fn validate(&self) -> Result<()> {
        for id in [&self.mount_id, &self.root_item_id] {
            if !uuid::Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == *id) {
                return Err(Error::Invalid(
                    "canonical mount and root Item UUIDs required",
                ));
            }
        }
        if self.workspace_id.is_empty()
            || self.workspace_id.len() > 128
            || self.workspace_id.contains('\0')
            || self.volume_name.is_empty()
            || self.volume_name.len() > 255
            || self.volume_name.contains('\0')
            || self.max_realized_entries == 0
        {
            return Err(Error::Invalid("mount configuration"));
        }
        // The OS mount table is line-oriented. Spaces remain supported.
        if !self.path.is_absolute()
            || self
                .path
                .to_str()
                .is_none_or(|p| p.contains(['\0', '\n', '\r']))
        {
            return Err(Error::Invalid("absolute UTF-8 mount directory required"));
        }
        Ok(())
    }

    fn options(&self) -> weft_file_host::mount::MountOptions {
        weft_file_host::mount::MountOptions {
            filesystem_type: weft_mount_bridge::FileSystemType::parse("weftfs".into())
                .expect("fixed filesystem type"),
            catalog: weft_mount_catalog::MountConfig {
                mount_id: self.mount_id.clone(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: self.workspace_id.clone(),
                },
                root_item_id: self.root_item_id.clone(),
                max_realized_entries: self.max_realized_entries,
            },
            cache: self.cache,
            writeback: self.writeback.clone(),
            uid: self.uid,
            gid: self.gid,
            volume_name: self.volume_name.clone(),
            remote: self.remote.as_ref().map(|remote| remote.bytes.clone()),
            derived_namespace: None,
        }
    }
}

/// Contains no endpoint, token or private resource URL. The public session is
/// exactly the one negotiated by the real extension's Bootstrap request.
#[derive(Clone, Debug)]
pub struct Mounted {
    pub path: PathBuf,
    pub info: weft_mount_bridge::MountInfo,
}

type Opening = weft_core::task::Owned<Result<Mounted>>;

/// The admission slot owns the completion, not an individual API observer.
#[derive(Clone)]
pub(crate) struct Lifetime {
    opening: Opening,
    done: Completion,
    stop: CancellationToken,
    failure: watch::Receiver<Option<Error>>,
    mounted: watch::Receiver<Option<Arc<MountHost>>>,
    namespace: watch::Receiver<Option<Arc<derived::Namespace>>>,
}

struct MountCommands<M, U, R> {
    mount: M,
    unmount: U,
    retry_unmount: R,
}

struct Signals {
    stop: CancellationToken,
    ready: oneshot::Sender<Result<Mounted>>,
    failure: watch::Sender<Option<Error>>,
    mounted: watch::Sender<Option<Arc<MountHost>>>,
    namespace: watch::Sender<Option<Arc<derived::Namespace>>>,
}

impl Lifetime {
    fn start(
        files: Arc<FileHost>,
        management: Arc<trove_management::Management>,
        config: Config,
        initialize: bool,
    ) -> Self {
        Self::spawn(move |signals| async move {
            run(
                &files,
                management,
                config,
                initialize,
                signals,
                MountCommands {
                    mount: filesystem::mount,
                    unmount: filesystem::unmount_owned_outcome,
                    retry_unmount: filesystem::retry_ordinary_unmount_until_stopped,
                },
                crate::transport::file_services_failure(&files),
            )
            .await
        })
    }

    fn spawn<F: Future<Output = Result<()>> + Send + 'static>(
        worker: impl FnOnce(Signals) -> F,
    ) -> Self {
        let stop = CancellationToken::new();
        let (ready, opening) = oneshot::channel();
        let (failure, failed) = watch::channel(None);
        let (mounted, attached) = watch::channel(None);
        let (namespace_tx, namespace_rx) = watch::channel(None);
        let task = tokio::spawn(worker(Signals {
            stop: stop.clone(),
            ready,
            failure,
            mounted,
            namespace: namespace_tx,
        }));
        Self {
            opening: weft_core::task::Owned::observe(
                async move {
                    opening
                        .await
                        .map_err(|_| Error::Invalid("mount startup worker stopped"))?
                },
                Error::task_lost,
            ),
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
            stop,
            failure: failed,
            mounted: attached,
            namespace: namespace_rx,
        }
    }

    pub(crate) fn request_close(&self) {
        self.stop.cancel();
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.request_close();
        self.done.clone().await
    }

    pub(crate) async fn wait_stopped(&self) -> Result<()> {
        let mut failure = self.failure.clone();
        tokio::select! {
            result = self.done.clone() => result,
            result = async {
                loop {
                    if let Some(error) = failure.borrow_and_update().clone() {
                        return Err(error);
                    }
                    if failure.changed().await.is_err() {
                        return self.done.clone().await;
                    }
                }
            } => result,
        }
    }
}

impl TroveHost {
    /// Publish one saved derived boundary through the attached shared host.
    /// Expected stamps and retained-input lifetime are checked by that host.
    pub async fn publish_view(
        &self,
        request: derived::Publication,
    ) -> Result<weft_mount_catalog::GenerationPublication> {
        let (mount, namespace) = self.attached_mount_and_namespace()?;
        if let Some(namespace) = namespace {
            namespace.notify_immediate_flush();
        }
        derived::publish(&mount, request).await.map_err(Error::from)
    }

    pub async fn refresh_views(&self) -> Result<bool> {
        let (mount, namespace) = self.attached_mount_and_namespace()?;
        if let Some(namespace) = namespace {
            namespace.notify_immediate_flush();
        }
        mount.refresh_derived().await.map_err(Error::from)
    }

    /// Observe failed derived candidates while the last published generation
    /// remains readable. A refresh error does not close the ordinary mount.
    pub fn view_failure(&self) -> Result<watch::Receiver<Option<weft_file_host::Error>>> {
        Ok(self.attached_mount()?.derived_failure())
    }

    fn attached_mount(&self) -> Result<Arc<MountHost>> {
        self.attached_mount_and_namespace().map(|(mount, _)| mount)
    }

    fn attached_mount_and_namespace(
        &self,
    ) -> Result<(Arc<MountHost>, Option<Arc<derived::Namespace>>)> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let lifetime = admission
            .mount
            .as_ref()
            .ok_or(Error::Invalid("mount has not started"))?;
        if lifetime.stop.is_cancelled() {
            return Err(Error::MountCancelled);
        }
        let mounted = lifetime
            .mounted
            .borrow()
            .clone()
            .ok_or(Error::Invalid("mount is not attached"))?;
        let namespace = lifetime.namespace.borrow().clone();
        Ok((mounted, namespace))
    }

    /// Explicitly initialize a new mount domain inside this existing library,
    /// perform the real OS mount and attach that same extension session.
    pub async fn initialize_mount(&self, config: Config) -> Result<Mounted> {
        self.start_mount(config, true)?.await
    }

    /// Strictly reopen the existing catalog/writeback domain and mount it.
    pub async fn open_mount(&self, config: Config) -> Result<Mounted> {
        self.start_mount(config, false)?.await
    }

    fn start_mount(&self, config: Config, initialize: bool) -> Result<Opening> {
        config.validate()?;
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() || admission.mount.is_some() {
            return Err(Error::Invalid("mount already started or host closing"));
        }
        let mount = Lifetime::start(self.files.clone(), self.management(), config, initialize);
        let opening = mount.opening.clone();
        admission.mount = Some(mount);
        Ok(opening)
    }

    /// Observe mount/transport failure even when the optional UDSs are not used.
    pub async fn wait_mount_stopped(&self) -> Result<()> {
        let mount = self
            .admission
            .lock()
            .expect("Trove host admission")
            .mount
            .clone()
            .ok_or(Error::Invalid("mount has not started"))?;
        tokio::select! {
            result = mount.wait_stopped() => result,
            error = crate::transport::file_services_failure(&self.files) => Err(error),
        }
    }
}

fn cancelled(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(Error::MountCancelled)
    } else {
        Ok(())
    }
}

async fn run<M, U, R>(
    files: &FileHost,
    management: Arc<trove_management::Management>,
    config: Config,
    initialize: bool,
    signals: Signals,
    commands: MountCommands<M, U, R>,
    service_failure: impl Future<Output = Error>,
) -> Result<()>
where
    M: AsyncFnOnce(&Path, &transport::Resource, CancellationToken) -> Result<()>,
    U: AsyncFnOnce(&Path, &transport::Resource) -> filesystem::UnmountOutcome,
    R: AsyncFnOnce(&Path, &transport::Resource, CancellationToken),
{
    tokio::pin!(service_failure);
    let Signals {
        stop,
        ready,
        failure,
        mounted: attached,
        namespace: attached_namespace,
    } = signals;
    let mut host: Option<Arc<MountHost>> = None;
    let mut listener: Option<transport::Listener> = None;
    let mut attempted = false;
    let pacer = derived::pacing::RefreshPacer::live(
        files.owner(),
        weft_mount_catalog::CatalogStore::new(&files.platform()),
        config.mount_id.clone(),
        stop.clone(),
        derived::pacing::RefreshPolicy::default(),
    );
    let namespace = Arc::new(
        derived::Namespace::for_mount(files.owner(), management.clone(), config.remote.as_ref())
            .with_pacer(Arc::new(pacer)),
    );
    let result = async {
        cancelled(&stop)?;
        let directory = filesystem::Directory::prepare(config.path.clone(), files.root().into()).await?;
        filesystem::require_unmounted(&config.path).await?;
        cancelled(&stop)?;
        // Register the product executor on the very same Owner for initial
        // publication and reopening saved derived generations.
        let mut options = config.options();
        options.derived_namespace = Some(namespace.clone());
        let mounted = if initialize {
            files.initialize_mount(options).await?
        } else {
            // Publisher::open can initialize an absent mount in an existing
            // catalog. Product reopen must first require this exact domain.
            let catalog = weft_mount_catalog::CatalogStore::open(&files.platform())
                .await.map_err(weft_file_host::Error::from)?;
            catalog.get(&config.mount_id, weft_mount_catalog::OccurrenceId::ROOT)
                .await.map_err(weft_file_host::Error::from)?;
            files.open_mount(options).await?
        };
        host = Some(mounted.clone());
        cancelled(&stop)?;
        listener = Some(transport::Listener::start(mounted.clone(), &config.mount_id).await?);
        let connection = listener.as_ref().expect("started listener");
        directory.recheck().await?;
        filesystem::require_unmounted(&config.path).await?;
        cancelled(&stop)?;
        attempted = true;
        let mounting = (commands.mount)(&config.path, &connection.resource, stop.clone());
        tokio::pin!(mounting);
        let fault = tokio::select! { biased;
            error = &mut service_failure => Some(error),
            result = &mut mounting => { result?; None },
            result = connection.done.clone() =>
                Some(result.err().unwrap_or(Error::Invalid("mount listener stopped unexpectedly"))),
        };
        if let Some(error) = fault {
            stop.cancel();
            return match mounting.await {
                Ok(()) | Err(Error::MountCancelled) => Err(error),
                Err(cleanup) => Error::combine(Err(error), Err(cleanup)),
            };
        }
        filesystem::require_owned(&config.path, &connection.resource).await?;
        cancelled(&stop)?;
        // The owner-only API recovers the exact Bootstrap PID/start/nonce. A
        // second synthetic bootstrap or process identity is never manufactured.
        let info = tokio::select! { biased;
            error = &mut service_failure => return Err(error),
            result = mounted.attach_mounted(config.path.clone()) => result?,
            _ = stop.cancelled() => return Err(Error::MountCancelled),
            result = connection.done.clone() => return Err(result.err().unwrap_or(Error::Invalid("mount listener stopped unexpectedly"))),
        };
        cancelled(&stop)?;
        Ok(Mounted { path: config.path.clone(), info })
    }.await;
    if result.is_ok() {
        attached.send_replace(host.clone());
        attached_namespace.send_replace(Some(namespace.clone()));
    }
    let reclamation = host
        .as_ref()
        .filter(|_| result.is_ok())
        .and_then(|mounted| {
            reclamation::Worker::start(files, management.clone(), mounted, &config)
        });
    let _ = ready.send(result.clone());
    let mut result = match result {
        Ok(_) => {
            let mounted = host.as_ref().expect("attached host");
            let connection = listener.as_ref().expect("attached listener");
            let mut derived = mounted.derived_failure();
            let private_directory =
                recent::maintain(files, &management, mounted, &config, &namespace);
            tokio::pin!(private_directory);
            loop {
                if derived.borrow_and_update().is_some() {
                    // The typed failure remains available through view_failure.
                    // A rejected candidate leaves the published generation open.
                    tracing::warn!(target: "trove::views", category = "derived_candidate_failed");
                }
                tokio::select! { biased;
                    error = &mut service_failure => break Err(error),
                    _ = stop.cancelled() => break Ok(()),
                    result = &mut private_directory => break result,
                    error = mounted.wait_failure() => break Err(error.into()),
                    result = connection.done.clone() => break match result {
                        Err(error) => Err(error),
                        Ok(()) => Err(Error::Invalid("mount listener stopped unexpectedly")),
                    },
                    changed = derived.changed() => {
                        if changed.is_err() {
                            break Err(Error::Invalid("derived failure stream closed"));
                        }
                    },
                }
            }
        }
        Err(error) => Err(error),
    };
    attached.send_replace(None);
    attached_namespace.send_replace(None);
    retain_failure(&failure, &result);
    if let Some(reclamation) = reclamation {
        result = Error::combine(result, reclamation.close().await);
    }
    if let Some(mounted) = host.as_ref() {
        // Drain publisher syscalls and release its mounted root descriptor
        // before OS unmount. Ordinary sync and native reply RPCs remain served.
        result = Error::combine(result, mounted.prepare_unmount().await.map_err(Error::from));
        retain_failure(&failure, &result);
    }
    let mut still_busy_owned = false;
    if attempted {
        let connection = listener.as_ref().expect("attempted mount listener");
        // A failed command can still have installed a volume. The exact private
        // resource in the actual table is the authority for our cleanup scope.
        let outcome = (commands.unmount)(&config.path, &connection.resource).await;
        still_busy_owned = outcome.still_busy_owned;
        result = Error::combine(result, outcome.result);
        retain_failure(&failure, &result);
    }
    if let Some(mounted) = host {
        // No timeout, socket event or failed command can discharge native reply
        // ownership. A probe-only session may await real Detach/NOTE_EXIT here.
        let close_result = if still_busy_owned {
            let connection = listener.as_ref().expect("attempted mount listener");
            tracing::warn!(
                target: "trove::mount",
                operation = "unmount",
                "ordinary unmount remained busy; continuing non-destructive retries during close drain"
            );
            let retry_stop = CancellationToken::new();
            let stop_on_close = retry_stop.clone();
            let close = async {
                let close_result = mounted.close().await.map_err(Error::from);
                stop_on_close.cancel();
                close_result
            };
            let retry = (commands.retry_unmount)(&config.path, &connection.resource, retry_stop);
            let (close_result, ()) = tokio::join!(close, retry);
            close_result
        } else {
            mounted.close().await.map_err(Error::from)
        };
        result = Error::combine(result, close_result);
        retain_failure(&failure, &result);
    }
    if let Some(connection) = listener {
        result = Error::combine(result, connection.close().await);
    }
    retain_failure(&failure, &result);
    result
}

fn retain_failure(failure: &watch::Sender<Option<Error>>, result: &Result<()>) {
    if let Err(error) = result {
        failure.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(error.clone());
                true
            } else {
                false
            }
        });
    }
}
