//! macOS FSKit composition owned by the same Trove host, Owner and CAS.
//! Only a successful OS mount, a matching mount table entry and the shared
//! host's strict Attach can produce `Mounted`.

mod command;
pub mod derived;
mod filesystem;
mod observation;
use observation::file_error_kind;
mod recent;
mod reclamation;
mod trash;
pub use derived::recent::NAME as RECENTLY_DELETED_NAME;
pub use trash::RemoteVolume;
#[cfg(test)]
mod tests;
mod transport;

use crate::{Error, Result, TroveHost};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
pub use weft_file_cache::CacheLimits;
use weft_file_host::{FileHost, mount::MountHost};
pub use weft_writeback::Limits as WritebackLimits;

/// Wait for the exact mount root and selected `trove:view` Items on the local replica.
/// A warm reopen reads them immediately even when its metadata peer is offline.
pub async fn wait_for_inputs(
    host: &TroveHost,
    workspace: &str,
    root: &str,
    views: &[&str],
    deadline: std::time::Duration,
) -> Result<()> {
    use trove_core::library::views::VIEW_TYPE;
    use weft_core::items::{DIRECTORY_TYPE, GetItem, ItemContentKind, ItemSpaceKey};
    let owner = host.files().owner();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: workspace.into(),
    };
    let mut changes = owner.changes();
    let started = std::time::Instant::now();
    let mut ready = 0usize;
    let inputs = views.len() + 1;
    tracing::info!(target: "trove::sync", operation = "mount_inputs", outcome = "waiting", inputs);
    let result = tokio::time::timeout(deadline, async {
        let inputs =
            std::iter::once((root, DIRECTORY_TYPE)).chain(views.iter().map(|id| (*id, VIEW_TYPE)));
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
                        ready += 1;
                        break;
                    }
                    Ok(_) => {
                        return Err(Error::Invalid("unexpected mount root or view type"));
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
    .await;
    let outcome = match &result {
        Ok(Ok(())) => "ready",
        Ok(Err(_)) => "failed",
        Err(_) => "timeout",
    };
    tracing::info!(target: "trove::sync", operation = "mount_inputs", outcome, inputs, ready,
        elapsed_ms = started.elapsed().as_millis());
    result.map_err(|_| Error::Invalid("mount metadata did not arrive before the deadline"))?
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
        if self.max_realized_entries > derived::pacing::MAX_SAFE_REALIZED_ENTRIES {
            return Err(Error::Invalid(
                "max_realized_entries exceeds 8M safety guardrail",
            ));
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Exit {
    NativeDetach,
    Stopped,
}

async fn native_detach(mounted: &MountHost, stop: &CancellationToken) -> Exit {
    mounted.wait_native_detach().await;
    // Wake deferred view refreshes before joining the publisher. This token
    // belongs to the mount alone, never to the UDS or the library owner.
    stop.cancel();
    Exit::NativeDetach
}

/// The admission slot owns the completion, not an individual API observer.
#[derive(Clone)]
pub(crate) struct Lifetime {
    read_peer: Option<(String, weft_file_cache::ReadPeer)>,
    opening: Opening,
    done: weft_core::task::Owned<Result<Exit>>,
    replaced: CancellationToken,
    stop: CancellationToken,
    failure: watch::Receiver<Option<Error>>,
    mounted: watch::Receiver<Option<Arc<MountHost>>>,
    namespace: watch::Receiver<Option<Arc<derived::Namespace>>>,
    mount_id: Option<String>,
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
        derived_activity: Arc<crate::search_warmup::DerivedActivity>,
        file_http: Arc<std::sync::Mutex<Option<weft_core::file_http::FileHttp>>>,
        startup_views: watch::Receiver<bool>,
        config: Config,
        initialize: bool,
    ) -> Self {
        let mount_id = config.mount_id.clone();
        let read_peer = config
            .remote
            .as_ref()
            .map(|volume| (config.workspace_id.clone(), volume.read_peer().clone()));
        let mut lifetime = Self::spawn(move |signals| async move {
            run(
                &files,
                management,
                derived_activity,
                file_http,
                startup_views,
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
        });
        lifetime.mount_id = Some(mount_id);
        lifetime.read_peer = read_peer;
        lifetime
    }

    fn spawn<F: Future<Output = Result<Exit>> + Send + 'static>(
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
            read_peer: None,
            opening: weft_core::task::Owned::observe(
                async move {
                    opening
                        .await
                        .map_err(|_| Error::Invalid("mount startup worker stopped"))?
                },
                Error::task_lost,
            ),
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
            replaced: CancellationToken::new(),
            stop,
            failure: failed,
            mounted: attached,
            namespace: namespace_rx,
            mount_id: None,
        }
    }

    pub(crate) fn file_source(&self) -> Option<crate::transport::MountFileSource> {
        let (workspace, peer) = self.read_peer.as_ref()?;
        let cache = self.mounted.borrow().as_ref()?.read_cache();
        Some(crate::transport::MountFileSource {
            workspace: workspace.clone(),
            peer: peer.clone(),
            cache,
            stop: self.stop.clone(),
        })
    }

    pub(crate) fn request_close(&self) {
        self.stop.cancel();
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.request_close();
        self.done.clone().await.map(|_| ())
    }

    async fn wait_stopped(&self) -> Result<Exit> {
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

struct AttachedMount {
    host: Arc<MountHost>,
    namespace: Option<Arc<derived::Namespace>>,
    mount_id: Option<String>,
}

/// Guard that holds off background `rule_switch::maintain` initial
/// reconciliation and yields `SearchWarmupWorker` SQLite `Owner` priority
/// while CLI startup view publication (`views::publish`) runs, waking
/// `rule_switch::maintain` immediately on drop.
pub struct ViewPublicationWindow {
    startup_views: watch::Sender<bool>,
    notify_mount: Option<Arc<TroveHost>>,
    _derived_activity: crate::search_warmup::OwnedDerivedActivityGuard,
}

impl Drop for ViewPublicationWindow {
    fn drop(&mut self) {
        self.startup_views.send_replace(false);
        if let Some(host) = &self.notify_mount {
            host.notify_view_rule_change();
        }
    }
}

impl TroveHost {
    /// Hold off background rule reconciliation until startup view
    /// publication completes, then wake rule reconciliation on drop.
    pub fn begin_view_publication_window(self: &Arc<Self>) -> ViewPublicationWindow {
        self.startup_views.send_replace(true);
        ViewPublicationWindow {
            startup_views: self.startup_views.clone(),
            notify_mount: Some(self.clone()),
            _derived_activity: self.derived_activity.begin_owned(),
        }
    }

    /// Wake background rule reconciliation on the attached mount without
    /// blocking the caller.
    pub fn notify_view_rule_change(&self) {
        if let Ok(attached) = self.attached_mount_context()
            && let Some(namespace) = attached.namespace
        {
            namespace.notify_rule_change();
        }
    }

    /// Resume an existing startup replacement before considering a new build.
    /// A returned stamp authorizes only the observed current directory.
    pub async fn resume_startup_view(
        &self,
        previous: &weft_mount_catalog::DerivedGeneration,
        desired: &weft_mount_catalog::DerivedMount,
    ) -> Result<Option<weft_mount_catalog::EntryStamp>> {
        let attached = self.attached_mount_context()?;
        let mount = attached
            .mount_id
            .as_deref()
            .ok_or(Error::Invalid("mount identifier is unavailable"))?;
        let catalog = weft_mount_catalog::CatalogStore::open(&self.files.platform())
            .await
            .map_err(weft_file_host::Error::from)?;
        Ok(
            derived::startup::resume(&catalog, mount, previous, desired, async |switch| {
                attached.host.publish_generation(switch).await
            })
            .await?,
        )
    }

    /// Publish one derived `trove:view` boundary through the attached shared host.
    /// Expected stamps and retained-input lifetime are checked by that host.
    pub async fn publish_view(
        &self,
        request: derived::Publication,
    ) -> Result<weft_mount_catalog::GenerationPublication> {
        let attached = self.attached_mount_context()?;
        if let Some(namespace) = attached.namespace {
            namespace.notify_immediate_flush();
        }
        derived::publish(&attached.host, request)
            .await
            .map_err(Error::from)
    }

    /// Unpublish an active derived `trove:view` boundary from the attached mount host.
    pub async fn unpublish_view(&self, boundary_id: String) -> Result<bool> {
        let attached = self.attached_mount_context()?;
        attached
            .host
            .unpublish_derived(boundary_id)
            .await
            .map_err(Error::from)
    }

    pub async fn refresh_views(&self) -> Result<bool> {
        let attached = self.attached_mount_context()?;
        if let Some(namespace) = attached.namespace {
            namespace.notify_immediate_flush();
        }
        attached.host.refresh_derived().await.map_err(Error::from)
    }

    /// Reconcile mounted derived views against current runtime plugin manifests
    /// (`Management::provider_views`) with zero CRDT writes.
    pub async fn reconcile_view_rules(&self) -> Result<usize> {
        let attached = self.attached_mount_context()?;
        let namespace = attached
            .namespace
            .ok_or(Error::Invalid("derived namespace is not attached"))?;
        let mount_id = attached
            .mount_id
            .ok_or(Error::Invalid("mount identifier is unavailable"))?;
        namespace.notify_rule_change();
        derived::rule_switch::reconcile_mounted_rules(
            &self.files,
            self.management().as_ref(),
            &attached.host,
            &namespace,
            &mount_id,
            &CancellationToken::new(),
        )
        .await
    }

    /// Release and prune orphaned `phase='preparing'` derived generations strictly
    /// scoped to one `boundary_id` on the attached mount without disturbing any
    /// other boundary or active compilation.
    pub async fn cleanup_orphan_view_preparations(&self, boundary_id: &str) -> Result<usize> {
        let attached = self.attached_mount_context()?;
        attached
            .host
            .cleanup_orphan_derived_preparations(boundary_id.to_owned(), None)
            .await
            .map_err(Error::from)
    }

    /// Observe failed derived candidates while the last published generation
    /// remains readable. A refresh error does not close the ordinary mount.
    pub fn view_failure(&self) -> Result<watch::Receiver<Option<weft_file_host::Error>>> {
        Ok(self.attached_mount()?.derived_failure())
    }

    fn attached_mount(&self) -> Result<Arc<MountHost>> {
        self.attached_mount_context().map(|attached| attached.host)
    }

    fn attached_mount_context(&self) -> Result<AttachedMount> {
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
        let host = lifetime
            .mounted
            .borrow()
            .clone()
            .ok_or(Error::Invalid("mount is not attached"))?;
        let namespace = lifetime.namespace.borrow().clone();
        Ok(AttachedMount {
            host,
            namespace,
            mount_id: lifetime.mount_id.clone(),
        })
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
        let workspace_id = config.workspace_id.clone();
        let opening = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some()
                || admission.mount.as_ref().is_some_and(|previous| {
                    initialize
                        || previous.mount_id.as_ref() != Some(&config.mount_id)
                        || !matches!(previous.done.completed(), Some(Ok(Exit::NativeDetach)))
                })
            {
                return Err(Error::Invalid("mount already started or host closing"));
            }
            let mount = Lifetime::start(
                self.files.clone(),
                self.management(),
                self.derived_activity.clone(),
                self.file_http.clone(),
                self.startup_views.subscribe(),
                config,
                initialize,
            );
            let opening = mount.opening.clone();
            if let Some(previous) = admission.mount.replace(mount) {
                previous.replaced.cancel();
            }
            opening
        };
        let _ = self.ensure_search_warmup(Some(workspace_id));
        Ok(opening)
    }

    pub(crate) async fn wait_serving_mount(&self, keep_serving: bool) -> Result<()> {
        loop {
            let mount = self
                .admission
                .lock()
                .expect("Trove host admission")
                .mount
                .clone();
            let Some(mount) = mount else {
                return std::future::pending().await;
            };
            match mount.wait_stopped().await? {
                Exit::NativeDetach if keep_serving => mount.replaced.cancelled().await,
                _ => return Ok(()),
            }
        }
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
            result = mount.wait_stopped() => result.map(|_| ()),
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

#[allow(clippy::too_many_arguments)]
async fn run<M, U, R>(
    files: &FileHost,
    management: Arc<trove_management::Management>,
    derived_activity: Arc<crate::search_warmup::DerivedActivity>,
    file_http: Arc<std::sync::Mutex<Option<weft_core::file_http::FileHttp>>>,
    startup_views: watch::Receiver<bool>,
    config: Config,
    initialize: bool,
    signals: Signals,
    commands: MountCommands<M, U, R>,
    service_failure: impl Future<Output = Error>,
) -> Result<Exit>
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
        Some(files.root().join("library.sqlite-wal")),
        stop.clone(),
        derived::pacing::RefreshPolicy::default(),
    );
    let namespace = Arc::new(
        derived::Namespace::for_mount(files.owner(), management.clone(), config.remote.as_ref())
            .with_pacer(Arc::new(pacer))
            .with_derived_activity(derived_activity)
            .with_file_http(file_http),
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
    let mount_key = derived::observation_key(&config.mount_id);
    let session_key = result
        .as_ref()
        .ok()
        .map(|mounted| derived::observation_key(&mounted.info.session.session_id));
    if let Some(session_key) = session_key {
        tracing::info!(target: "trove::mount", operation = "attach", outcome = "ready", mount_key, session_key);
    }
    let _ = ready.send(result.clone());
    let mut exit = Exit::Stopped;
    let (mut result, trigger) = match result {
        Ok(_) => {
            let mounted = host.as_ref().expect("attached host");
            let connection = listener.as_ref().expect("attached listener");
            let mut derived = mounted.derived_failure();
            let private_directory =
                recent::maintain(files, &management, mounted, &config, &namespace);
            let rule_switcher = derived::rule_switch::maintain(
                files,
                &management,
                mounted,
                &namespace,
                &config.mount_id,
                startup_views,
                stop.clone(),
            );
            tokio::pin!(private_directory);
            tokio::pin!(rule_switcher);
            loop {
                let candidate_error = derived.borrow_and_update().clone();
                if let Some(error) = candidate_error {
                    // The typed failure remains available through view_failure.
                    // A rejected candidate leaves the published generation open;
                    // emit full structured diagnostics and reclaim orphaned
                    // `phase='preparing'` rows.
                    let _ = report_and_cleanup_derived_failure_inner(
                        files,
                        Some(mounted),
                        &config.mount_id,
                        &namespace,
                        &error,
                    )
                    .await;
                }
                tokio::select! { biased;
                    error = &mut service_failure => break (Err(error), "file_services"),
                    _ = stop.cancelled() => break (Ok(()), "requested"),
                    detached = native_detach(mounted, &stop) => {
                        exit = detached;
                        break (Ok(()), "native_detach");
                    }
                    result = &mut private_directory => break (result, "private_directory"),
                    result = &mut rule_switcher => break (result, "rule_switch"),
                    error = mounted.wait_failure() => break (Err(error.into()), "mount_host"),
                    result = connection.done.clone() => break (match result {
                        Err(error) => Err(error),
                        Ok(()) => Err(Error::Invalid("mount listener stopped unexpectedly")),
                    }, "listener"),
                    changed = derived.changed() => {
                        if changed.is_err() {
                            break (Err(Error::Invalid("derived failure stream closed")), "derived_stream");
                        }
                    },
                }
            }
        }
        Err(error) => (Err(error), "startup"),
    };
    let mut shutdown = observation::Shutdown::start(mount_key, session_key, trigger, &result);
    attached.send_replace(None);
    attached_namespace.send_replace(None);
    retain_failure(&failure, &result);
    if let Some(reclamation) = reclamation {
        result = Error::combine(
            result,
            shutdown.drain("reclamation", reclamation.close()).await,
        );
    }
    if let Some(mounted) = host.as_ref() {
        // Drain publisher syscalls and release its mounted root descriptor
        // before OS unmount. Ordinary sync and native reply RPCs remain served.
        result = Error::combine(
            result,
            shutdown
                .drain("publisher_drain", async {
                    mounted.prepare_unmount().await.map_err(Error::from)
                })
                .await,
        );
        retain_failure(&failure, &result);
    }
    let mut still_busy_owned = false;
    // FSKit is already executing unmount and awaiting the Detach reply.
    // Do not issue another unmount against that in-flight native callback.
    if attempted && exit != Exit::NativeDetach {
        let connection = listener.as_ref().expect("attempted mount listener");
        // A failed command can still have installed a volume. The exact private
        // resource in the actual table is the authority for our cleanup scope.
        let start = shutdown.begin("ordinary_unmount");
        let outcome = (commands.unmount)(&config.path, &connection.resource).await;
        shutdown.reply("ordinary_unmount", start, &outcome.result);
        still_busy_owned = outcome.still_busy_owned;
        result = Error::combine(result, outcome.result);
        retain_failure(&failure, &result);
    }
    if let Some(mounted) = host {
        // No timeout, socket event or failed command can discharge native reply
        // ownership. A probe-only session may await real Detach/NOTE_EXIT here.
        let start = shutdown.begin("native_close");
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
                tracing::info!(target: "trove::mount", operation = "shutdown", stage = "native_reply",
                    mount_key, session_key, stage_ms = start.elapsed().as_millis(),
                    error = close_result.as_ref().err().map(observation::error_kind));
                close_result
            };
            let retry = (commands.retry_unmount)(&config.path, &connection.resource, retry_stop);
            let (close_result, ()) = tokio::join!(close, retry);
            close_result
        } else {
            mounted.close().await.map_err(Error::from)
        };
        shutdown.reply("native_close", start, &close_result);
        result = Error::combine(result, close_result);
        retain_failure(&failure, &result);
    }
    if let Some(connection) = listener {
        result = Error::combine(result, shutdown.drain("listener", connection.close()).await);
    }
    retain_failure(&failure, &result);
    shutdown.finish(&result);
    result.map(|()| exit)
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

/// Emit structured diagnostics for a failed derived candidate (never dropping
/// the `weft_file_host::Error` payload) and reclaim orphaned `phase='preparing'`
/// rows strictly scoped to the specific failed boundary without ever touching
/// another boundary's live preparation.
#[cfg(test)]
pub(crate) async fn report_and_cleanup_derived_failure(
    files: &FileHost,
    mount_id: &str,
    namespace: &derived::Namespace,
    error: &weft_file_host::Error,
) -> usize {
    report_and_cleanup_derived_failure_inner(files, None, mount_id, namespace, error).await
}

async fn report_and_cleanup_derived_failure_inner(
    files: &FileHost,
    mounted: Option<&MountHost>,
    mount_id: &str,
    namespace: &derived::Namespace,
    error: &weft_file_host::Error,
) -> usize {
    let contexts = namespace.drain_failures();
    if contexts.is_empty() {
        tracing::warn!(
            target: "trove::views",
            category = "derived_candidate_failed",
            mount_id = %mount_id,
            view_name = "unknown",
            boundary_id = "unknown",
            generation = "none",
            stage = "refresh",
            error = file_error_kind(error),
            detail = file_error_kind(error),
            "derived candidate failed; active generation remains readable"
        );
        return 0;
    }

    let rows = match weft_mount_catalog::CatalogStore::open(&files.platform()).await {
        Ok(catalog) => catalog.derived_generations(mount_id).await.ok(),
        Err(_) => None,
    };

    let mut total_cleaned = 0usize;
    for context in contexts {
        let mut view_name = context.view_name.as_deref().map(derived::view_category);
        let mut generation = context.generation_id.clone();
        let mut boundary_id: Option<String> = None;
        let mut expected_preparing_gen: Option<String> = None;

        if let Some(rows) = &rows {
            let matched = context
                .generation_id
                .as_deref()
                .and_then(|gen_id| rows.iter().find(|row| row.binding.generation_id == gen_id))
                .or_else(|| {
                    if context.generation_id.is_some() {
                        return None;
                    }
                    let digest = context.plan_digest.as_deref()?;
                    let root_key = context.root_key.as_deref()?;
                    let mut matching_rows = rows.iter().filter(|row| {
                        row.binding.plan.digest == digest && row.binding.plan.root.key == root_key
                    });
                    let first = matching_rows.next()?;
                    if matching_rows.any(|row| row.boundary_id != first.boundary_id) {
                        return None;
                    }
                    Some(first)
                });
            if let Some(row) = matched {
                view_name = derived::plan_view_id(&row.binding.plan)
                    .as_deref()
                    .map(derived::view_category);
                boundary_id = Some(row.boundary_id.clone());
                if generation.is_none() {
                    generation = Some(row.binding.generation_id.clone());
                }
                if context.generation_id.as_deref() == Some(row.binding.generation_id.as_str())
                    && row.phase == weft_mount_catalog::DerivedPhase::Preparing
                {
                    expected_preparing_gen = Some(row.binding.generation_id.clone());
                }
            }
        }

        tracing::warn!(
            target: "trove::views",
            category = "derived_candidate_failed",
            mount_id = %mount_id,
            view_name = view_name.unwrap_or("unknown"),
            view_key = boundary_id.as_deref().map(derived::observation_key),
            boundary_id = %boundary_id.as_deref().unwrap_or("unknown"),
            generation = %generation.as_deref().unwrap_or("none"),
            stage = context.stage,
            error = file_error_kind(error),
            detail = context.error,
            "derived candidate failed; active generation remains readable"
        );

        let Some(failed_boundary_id) = boundary_id else {
            continue;
        };
        let cleanup_result = if let Some(mounted) = mounted {
            mounted
                .cleanup_orphan_derived_preparations(
                    failed_boundary_id.clone(),
                    expected_preparing_gen,
                )
                .await
                .map_err(Error::from)
        } else {
            derived::rule_switch::cleanup_orphan_preparing_for_boundary(
                files,
                mount_id,
                &failed_boundary_id,
                expected_preparing_gen.as_deref(),
                Some(namespace),
            )
            .await
        };
        match cleanup_result {
            Ok(cleaned) => total_cleaned += cleaned,
            Err(cleanup_error) => {
                tracing::warn!(
                    target: "trove::views",
                    category = "derived_candidate_failed",
                    mount_id = %mount_id,
                    boundary_id = %failed_boundary_id,
                    stage = "orphan_preparing_cleanup",
                    error = observation::error_kind(&cleanup_error),
                    "failed to clean up orphaned preparing derived generation"
                );
            }
        }
    }
    total_cleaned
}
