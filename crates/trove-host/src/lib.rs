//! Trove's native lifetime owner. Product policy stays in trove-management.
#![cfg(unix)]
#![forbid(unsafe_code)]
pub mod browser_capture;
mod error;
pub mod execution_placement;
pub mod image_preview;
#[cfg(target_os = "macos")]
pub mod mount;
#[cfg(feature = "nas")]
pub mod nas_rollout;
pub mod nofile;
#[cfg(not(target_os = "ios"))]
pub mod processing_worker;
pub mod product_runtime;
pub mod progress;
pub mod remote_remux;
#[cfg(all(unix, feature = "nas"))]
pub mod rolling;
pub mod search_warmup;
pub mod startup;
pub mod subscription_pull;
pub mod sync_init;
mod transport;
pub use error::{Error, Result};
pub use nofile::{
    DEFAULT_NOFILE_TARGET, NofileLimit, compute_nofile_target, ensure_default_nofile_soft_limit,
    raise_nofile_soft_limit,
};
pub use search_warmup::{
    SearchReadiness, SearchWarmupSnapshot, SearchWarmupStep, work_body_selection_policy,
};
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
pub use transport::{
    Endpoints, FILE_GRANT_HEADER, ISSUE_FILE_GRANT_PATH, LOCAL_CONTROL_SERVICE, PairingRoute,
    RESOLVE_PAIRED_ENDPOINT_PATH, ResolvedPairedEndpoint, WORKSPACE_HEADER,
    analyzer_platform_router, file_grant_headers, issue_local_file_grant, platform_router,
    platform_router_for_workspace, resolve_local_paired_endpoint,
};
use trove_management::{Management, ManagementStore};
use weft_file_host::FileHost;
pub use weft_ingest::jobs::JobBudget;

#[derive(Clone)]
pub struct Config {
    pub files: weft_file_host::Config,
    /// None enables the existing direct route runtime. Proxy routes require a verified engine.
    pub routes: Option<weft_route::RouteEngineConfig>,
}
type Completion = weft_core::task::Owned<Result<()>>;
#[derive(Default)]
struct Admission {
    close: Option<Completion>,
    transport: Option<Completion>,
    search_warmup: Option<Arc<search_warmup::SearchWarmupWorker>>,
    automatic: Option<Arc<trove_management::browser_credentials::AutomaticSession>>,
    capture: Option<Arc<browser_capture::BrowserCapture>>,
    native_bridges: browser_capture::NativeBridgeRegistry,
    preview: Option<Arc<image_preview::ImagePreview>>,
    remux: Option<Arc<remote_remux::RemoteRemux>>,
    #[cfg(target_os = "macos")]
    mount: Option<mount::Lifetime>,
}
pub struct TroveHost {
    files: Arc<FileHost>,
    management: Arc<Management>,
    cas_origin: execution_placement::CasOrigin,
    derived_activity: Arc<search_warmup::DerivedActivity>,
    file_http: Arc<Mutex<Option<weft_core::file_http::FileHttp>>>,
    file_grants: Arc<transport::FileWorkspaceGrants>,
    closing: Arc<AtomicBool>,
    #[cfg(target_os = "macos")]
    startup_views: tokio::sync::watch::Sender<bool>,
    local_stop: tokio_util::sync::CancellationToken,
    platform_stop: weft_core::CancellationToken,
    admission: Mutex<Admission>,
}
impl TroveHost {
    pub async fn initialize(config: Config) -> Result<Arc<Self>> {
        Box::pin(Self::launch(config, true, None, JobBudget::default())).await
    }
    pub async fn open(config: Config) -> Result<Arc<Self>> {
        Box::pin(Self::launch(config, false, None, JobBudget::default())).await
    }
    /// Use the explicitly bound CAS with the same FileHost, ingest and Owner.
    pub async fn initialize_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, true, Some(cas_root), JobBudget::default()).await
    }
    /// Strictly reopen a library using its explicitly bound external CAS.
    pub async fn open_with_cas(config: Config, cas_root: PathBuf) -> Result<Arc<Self>> {
        Self::launch(config, false, Some(cas_root), JobBudget::default()).await
    }
    /// Create with a trusted, bounded budget for retained full job receipts.
    /// Completed jobs still count. This is not an execution concurrency limit.
    /// None selects the standard library-local CAS, as in initialize.
    pub async fn initialize_with_job_budget(
        config: Config,
        cas_root: Option<PathBuf>,
        job_budget: JobBudget,
    ) -> Result<Arc<Self>> {
        Self::launch(config, true, cas_root, job_budget).await
    }
    /// Reopen with an explicit receipt budget without deleting or compacting jobs.
    /// Lower budgets restrict new admissions; existing commands remain replayable.
    /// Supply the policy on every open; it is not persisted as library metadata.
    pub async fn open_with_job_budget(
        config: Config,
        cas_root: Option<PathBuf>,
        job_budget: JobBudget,
    ) -> Result<Arc<Self>> {
        Self::launch(config, false, cas_root, job_budget).await
    }
    /// Open an existing library for mount preparation. The daemon starts its
    /// subscription scheduler in `listen` after the catalog and views are ready.
    #[cfg(target_os = "macos")]
    pub async fn open_for_mount(
        config: Config,
        cas_root: Option<PathBuf>,
        route: Option<weft_core::peer::RouteConfig>,
    ) -> Result<Arc<Self>> {
        let check: weft_file_host::StartupCheck =
            Box::new(move |platform, files| Box::pin(startup::check(platform, files, false)));
        Self::spawn_prepare(
            config,
            false,
            cas_root,
            JobBudget::default(),
            route,
            check,
            false,
        )
        .await?
    }

    /// Open an existing library for standalone initial sync against a single explicitly
    /// routed candidate peer. Refuses to start `Owner` if any other enabled pairing exists
    /// in the local pairing table, preventing accidental bidirectional sync with old peers.
    pub async fn open_for_sync(
        config: Config,
        cas_root: Option<PathBuf>,
        route: weft_core::peer::RouteConfig,
    ) -> Result<Arc<Self>> {
        route
            .validate()
            .map_err(|error| Error::from(sync_init::SyncError::Route(error)))?;
        let mut allowed = vec![format!(
            "{}/{}/{}",
            route.scope.app_id, route.scope.workspace_id, route.lan_pairing_id
        )];
        if let Some(cloud) = &route.cloud {
            allowed.push(format!(
                "{}/{}/{}",
                route.scope.app_id, route.scope.workspace_id, cloud.pairing_id
            ));
        }
        let check: weft_file_host::StartupCheck = Box::new(move |platform, files| {
            Box::pin(async move {
                let pairings = platform.pairing_restore().await.map_err(|_| {
                    weft_core::ConnectError::unavailable("failed to inspect persisted pairings")
                })?;
                if pairings.iter().any(|record| {
                    let key = format!("{}/{}/{}", record.app_id, record.workspace_id, record.id);
                    !allowed.contains(&key)
                }) {
                    return Err(weft_core::ConnectError::failed_precondition(
                        "sync-init requires isolation from other enabled peer pairings",
                    )
                    .with_source(sync_init::SyncError::PeerIsolationViolation));
                }
                startup::check(platform, files, false).await
            })
        });
        match Self::spawn_prepare(
            config,
            false,
            cas_root,
            JobBudget::default(),
            Some(route),
            check,
            false,
        )
        .await?
        {
            Ok(host) => Ok(host),
            Err(error) if has_peer_isolation_violation(&error) => {
                Err(Error::from(sync_init::SyncError::PeerIsolationViolation))
            }
            Err(error) => Err(error),
        }
    }

    async fn launch(
        config: Config,
        initialize: bool,
        cas_root: Option<PathBuf>,
        job_budget: JobBudget,
    ) -> Result<Arc<Self>> {
        let check: weft_file_host::StartupCheck =
            Box::new(move |platform, files| Box::pin(startup::check(platform, files, initialize)));
        Self::spawn_prepare(
            config,
            initialize,
            cas_root,
            job_budget,
            None,
            check,
            !initialize,
        )
        .await?
    }

    #[inline(never)]
    fn spawn_prepare(
        config: Config,
        initialize: bool,
        cas_root: Option<PathBuf>,
        job_budget: JobBudget,
        route: Option<weft_core::peer::RouteConfig>,
        check: weft_file_host::StartupCheck,
        start_search_warmup: bool,
    ) -> tokio::task::JoinHandle<Result<Arc<Self>>> {
        tokio::spawn(async move {
            // Preserve the selected startup branch, never infer it from paths.
            let cas_origin = if cas_root.is_none() {
                execution_placement::CasOrigin::Internal
            } else {
                execution_placement::CasOrigin::External
            };
            let fixed_route = route.as_ref().and_then(|cfg| {
                weft_account_private::TrustedFixedRoute::from_route_config(cfg).ok()
            });
            let files = if initialize {
                FileHost::initialize_checked(config.files, cas_root, check).await?
            } else {
                FileHost::open_checked(config.files, cas_root, check, route).await?
            };
            // FileHost opens without submitting jobs. Configure admission before
            // exposing Management or listeners, using the same policy at both gates.
            files.ingest().jobs().set_job_budget(job_budget);
            let opened = async {
                let platform = files.platform();
                let owner = files.owner();
                owner.set_auto_select_bodies(Some(work_body_selection_policy()))?;
                weft_account_private::PrivateSyncExtension::attach(&owner)?;
                let mut store =
                    ManagementStore::open_with_job_budget(&platform, job_budget).await?;
                store.attach_owner(&owner);
                if let Some(trusted_route) = fixed_route {
                    store.attach_fixed_route(trusted_route);
                }
                let scratch_location =
                    trove_management::scratch::resolve_scratch_location(files.root());
                store.attach_host_operations_with_volumes(
                    files.root().join("logs"),
                    files.cas_root().to_owned(),
                    Some(scratch_location.clone()),
                    trove_management::scratch::resolve_db_volume_shared_path(),
                );
                let scratch_admission =
                    std::env::var_os(trove_management::scratch::SCRATCH_DIR_ENV)
                        .filter(|value| !value.is_empty())
                        .map(|_| {
                            trove_management::scratch::ScratchAdmission::new(
                                scratch_location,
                                trove_management::scratch::ScratchPolicy::default(),
                            )
                        });
                let routes =
                    weft_route::attach_routes(&owner, config.routes, files.plugins().capacity())
                        .await?;
                let management = Management::new_with_admissions(
                    store,
                    platform,
                    files.ingest(),
                    files.plugins(),
                    Some(routes),
                    files.logging(),
                    None,
                    scratch_admission,
                );
                management.set_enrichment_data_root(files.root().to_owned());
                let prepared = async {
                    let reclaimed = management.reconcile_route_attempts().await?;
                    if reclaimed > 0 {
                        tracing::info!(
                            target: "trove::host",
                            reclaimed,
                            "reconciled stale route attempts at startup"
                        );
                    }
                    execution_placement::ExecutionPlacement::new(
                        management.clone(),
                        files.owner(),
                        files.ingest(),
                        None,
                        cas_origin,
                    )
                    .enable_recovery()
                    .await?;
                    Ok::<_, Error>(())
                }
                .await;
                if let Err(error) = prepared {
                    return Error::combine(
                        Err(error),
                        management.close().await.map_err(Error::from),
                    );
                }
                Ok::<_, Error>(management)
            }
            .await;
            match opened {
                Ok(management) => {
                    let derived_activity = Arc::new(search_warmup::DerivedActivity::default());
                    let search_warmup = start_search_warmup.then(|| {
                        Arc::new(search_warmup::SearchWarmupWorker::start(
                            files.owner(),
                            files.logging().dispatch(),
                            Vec::new(),
                            derived_activity.clone(),
                            Some(files.root().join("library.sqlite-wal")),
                        ))
                    });
                    Ok(Arc::new(Self {
                        files,
                        management,
                        cas_origin,
                        derived_activity,
                        file_http: Arc::new(Mutex::new(None)),
                        file_grants: Arc::new(transport::FileWorkspaceGrants::default()),
                        closing: Arc::new(AtomicBool::new(false)),
                        #[cfg(target_os = "macos")]
                        startup_views: tokio::sync::watch::channel(false).0,
                        local_stop: tokio_util::sync::CancellationToken::new(),
                        platform_stop: weft_core::CancellationToken::new(),
                        admission: Mutex::new(Admission {
                            search_warmup,
                            ..Admission::default()
                        }),
                    }))
                }
                Err(error) => Error::combine(Err(error), files.close().await.map_err(Error::from)),
            }
        })
    }
    pub fn files(&self) -> Arc<FileHost> {
        self.files.clone()
    }
    pub fn management(&self) -> Arc<Management> {
        self.management.clone()
    }

    /// Issue a 64-lowercase-hex local UDS file-read capability token bound strictly
    /// to `workspace_id`. Callers pass it in `x-trove-file-grant` (optionally with
    /// matching `x-trove-workspace`), e.g. via `file_grant_headers` and
    /// `weft_core::client::Client::unix_with_headers`.
    pub fn grant_file_workspace(&self, workspace_id: &str) -> Result<String> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        drop(admission);
        self.file_grants.issue(workspace_id)
    }

    /// Immediately revoke one previously issued UDS file workspace grant token and
    /// invalidate every `FileHttp` read ticket bound to that grant.
    pub fn revoke_file_grant(&self, token: &str) -> bool {
        let Some(scopes) = self.file_grants.revoke_token(token) else {
            return false;
        };
        if let Some(file_http) = self
            .file_http
            .lock()
            .expect("Trove host file_http")
            .as_ref()
        {
            for scope in &scopes {
                if let Err(error) = file_http.revoke_scope(scope) {
                    tracing::warn!(
                        target: "trove_host",
                        %error,
                        "failed to revoke local FileHttp scope"
                    );
                }
            }
        }
        true
    }

    /// Immediately revoke all UDS file grants for `workspace_id` and invalidate
    /// every `FileHttp` read ticket bound to those grants.
    pub fn revoke_file_workspace(&self, workspace_id: &str) -> usize {
        let (revoked_grants, scopes) = self.file_grants.revoke_workspace(workspace_id);
        if let Some(file_http) = self
            .file_http
            .lock()
            .expect("Trove host file_http")
            .as_ref()
        {
            for scope in &scopes {
                if let Err(error) = file_http.revoke_scope(scope) {
                    tracing::warn!(
                        target: "trove_host",
                        %error,
                        "failed to revoke local FileHttp grant scope"
                    );
                }
            }
            if let Err(error) = file_http.revoke_scope(workspace_id) {
                tracing::warn!(
                    target: "trove_host",
                    %error,
                    workspace_id,
                    "failed to revoke local FileHttp workspace scope"
                );
            }
        }
        revoked_grants
    }

    /// Immediately invalidate all issued UDS `FileHttp` read tickets for `hash`
    /// (for example after a file is trashed, deleted, replaced, or revoked).
    pub fn revoke_file_hash(&self, hash: &str) {
        if let Some(file_http) = self
            .file_http
            .lock()
            .expect("Trove host file_http")
            .as_ref()
            && let Err(error) = file_http.revoke_hash(hash)
        {
            tracing::warn!(
                target: "trove_host",
                %error,
                hash,
                "failed to revoke local FileHttp hash"
            );
        }
    }

    /// Borrow the active local UDS `FileHttp` instance once `listen()` has started.
    pub fn file_http(&self) -> Option<weft_core::file_http::FileHttp> {
        self.file_http.lock().expect("Trove host file_http").clone()
    }

    /// Ensure the non-blocking background search warmup worker is running and
    /// optionally prioritize a specific workspace.
    pub fn ensure_search_warmup(&self, workspace_id: Option<String>) -> Result<()> {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        if let Some(worker) = &admission.search_warmup {
            if let Some(ws) = workspace_id {
                worker.add_workspace(ws);
            }
            return Ok(());
        }
        let initial = workspace_id.into_iter().collect();
        admission.search_warmup = Some(Arc::new(search_warmup::SearchWarmupWorker::start(
            self.files.owner(),
            self.files.logging().dispatch(),
            initial,
            self.derived_activity.clone(),
            Some(self.files.root().join("library.sqlite-wal")),
        )));
        Ok(())
    }

    /// Observe the non-blocking background search warmup worker's state.
    pub fn search_warmup_status(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<SearchWarmupSnapshot>> {
        self.admission
            .lock()
            .expect("Trove host admission")
            .search_warmup
            .as_ref()
            .map(|worker| worker.status())
    }

    /// Observe collection, durable save/sync and authentication separately.
    /// The retained receiver remains readable after the host has closed.
    pub fn browser_credential_states(
        &self,
    ) -> Result<
        tokio::sync::watch::Receiver<trove_management::browser_credentials::AutomaticSnapshot>,
    > {
        self.admission
            .lock()
            .expect("Trove host admission")
            .automatic
            .as_ref()
            .map(|automatic| automatic.states())
            .ok_or(Error::Invalid("listeners have not started"))
    }

    /// Same-instance placement entry over this host's existing lifetime owners.
    pub fn execution_placement(&self) -> Result<execution_placement::ExecutionPlacement> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        Ok(execution_placement::ExecutionPlacement::new(
            self.management.clone(),
            self.files.owner(),
            self.files.ingest(),
            admission.remux.clone(),
            self.cas_origin,
        ))
    }

    /// Trusted Rust startup input only, before listeners or preview admission.
    /// Startup inspection remains owned even when this observer is dropped.
    pub async fn enable_image_preview(
        &self,
        tools: image_preview::TrustedImageTools,
    ) -> Result<()> {
        let preview = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some()
                || admission.transport.is_some()
                || admission.preview.is_some()
            {
                return Err(Error::Invalid(
                    "image preview must be enabled once before listen",
                ));
            }
            let preview = image_preview::ImagePreview::start(
                self.files.owner(),
                self.files.ingest(),
                self.files.cas_root().to_path_buf(),
                self.files.root().join("media-derive-scratch"),
                tools,
            )
            .map_err(image_preview::host_error)?;
            admission.preview = Some(preview.clone());
            preview
        };
        preview
            .initialized()
            .await
            .map_err(image_preview::host_error)
    }

    /// Register on an existing authenticated router, using this host's same slot.
    pub fn register_image_preview(&self, router: connectrpc::Router) -> Result<connectrpc::Router> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let preview = admission
            .preview
            .as_ref()
            .ok_or(Error::Invalid("image preview is not enabled"))?;
        preview
            .require_initialized()
            .map_err(image_preview::host_error)?;
        Ok(preview.register(router))
    }

    /// Trusted startup input; completion remains owned before listeners start.
    pub async fn enable_remote_remux(
        &self,
        tools: remote_remux::TrustedVideoTools,
    ) -> Result<Arc<remote_remux::RemoteRemux>> {
        let remux = {
            let mut admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some()
                || admission.transport.is_some()
                || admission.remux.is_some()
            {
                return Err(Error::Invalid(
                    "remote remux must be enabled once before listen",
                ));
            }
            let remux = remote_remux::RemoteRemux::start(
                self.files.owner(),
                self.files.ingest(),
                self.files.cas_root().to_path_buf(),
                self.files.root().join("media-derive-scratch"),
                tools,
            )
            .map_err(remote_remux::host_error)?;
            admission.remux = Some(remux.clone());
            remux
        };
        remux
            .initialized()
            .await
            .map_err(remote_remux::host_error)?;
        self.execution_placement()?.enable_recovery().await?;
        Ok(remux)
    }

    /// Register on the host's existing authenticated router after startup.
    pub fn register_remote_remux(&self, router: connectrpc::Router) -> Result<connectrpc::Router> {
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let remux = admission
            .remux
            .as_ref()
            .ok_or(Error::Invalid("remote remux is not enabled"))?;
        remux
            .require_initialized()
            .map_err(remote_remux::host_error)?;
        Ok(remux.register(router))
    }

    /// Same-instance request; no serialization, second Owner or caller tool paths.
    pub async fn image_thumbnail(
        &self,
        request: trove_core::library::preview::ThumbnailRequest,
        cancel: weft_core::CancellationToken,
    ) -> std::result::Result<
        weft_media_derive::ReadyDerivation,
        trove_core::library::preview::PreviewFailure,
    > {
        use trove_core::library::preview::{PreviewFailure, PreviewFailureCode};
        let preview = {
            let admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(PreviewFailure {
                    primary: PreviewFailureCode::Closed,
                    cleanup: Vec::new(),
                });
            }
            admission.preview.clone().ok_or(PreviewFailure {
                primary: PreviewFailureCode::Unsupported,
                cleanup: Vec::new(),
            })?
        };
        preview.image_thumbnail(request, cancel).await
    }

    /// One oriented Tile on the same preview capability and owned completion barrier.
    pub async fn image_tile(
        &self,
        request: trove_core::library::preview::TileRequest,
        cancel: weft_core::CancellationToken,
    ) -> std::result::Result<
        weft_media_derive::ReadyDerivation,
        trove_core::library::preview::PreviewFailure,
    > {
        use trove_core::library::preview::{PreviewFailure, PreviewFailureCode};
        let preview = {
            let admission = self.admission.lock().expect("Trove host admission");
            if admission.close.is_some() {
                return Err(PreviewFailure {
                    primary: PreviewFailureCode::Closed,
                    cleanup: Vec::new(),
                });
            }
            admission.preview.clone().ok_or(PreviewFailure {
                primary: PreviewFailureCode::Unsupported,
                cleanup: Vec::new(),
            })?
        };
        preview.image_tile(request, cancel).await
    }

    /// Add retention to a caller-owned, authenticated router. File read access
    /// alone is not control permission. Management owns all accepted work and
    /// its existing close barrier drains it before Owner/CAS shutdown.
    pub fn register_retention_control(
        &self,
        router: connectrpc::Router,
        access: execution_placement::replication::RetentionAccess,
        authorize: trove_management::rpc::Authorizer,
    ) -> Result<connectrpc::Router> {
        use execution_placement::replication::{RetentionReceiver, control::RetentionControl};
        let admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        let receiver =
            RetentionReceiver::new(self.management(), self.files.owner(), access.clone())?;
        Ok(RetentionControl::new(receiver, access, authorize)?.register(router))
    }

    /// Same-instance reads stay in Rust and enforce Trove's fixed Item namespace.
    pub async fn read_file(
        &self,
        workspace_id: String,
        item_id: String,
        offset: u64,
        length: u32,
    ) -> Result<weft_file_host::ReadChunk> {
        Ok(self
            .files
            .read_item(
                weft_core::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id,
                },
                item_id,
                offset,
                length,
            )
            .await?)
    }
    fn start_close(&self) -> Completion {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if let Some(done) = &admission.close {
            return done.clone();
        }
        self.closing.store(true, Ordering::Release);
        let preview = admission.preview.clone();
        if let Some(preview) = &preview {
            preview.begin_close();
        }
        let remux = admission.remux.clone();
        if let Some(remux) = &remux {
            remux.begin_close();
        }
        let automatic = admission.automatic.clone();
        if let Some(automatic) = &automatic {
            automatic.begin_close();
        }
        let capture = admission.capture.clone();
        if let Some(capture) = &capture {
            capture.begin_close();
        }
        let native_bridges = admission.native_bridges.take_for_close();
        let search_warmup = admission.search_warmup.clone();
        if let Some(warmup) = &search_warmup {
            warmup.begin_close();
        }
        let local_stop = self.local_stop.clone();
        let platform_stop = self.platform_stop.clone();
        let file_http = self.file_http.clone();
        let file_grants = self.file_grants.clone();
        let transport = admission.transport.clone();
        let management = self.management.clone();
        let files = self.files.clone();
        #[cfg(target_os = "macos")]
        let mount = admission.mount.clone();
        #[cfg(target_os = "macos")]
        if let Some(mount) = &mount {
            mount.request_close();
        }
        let task = tokio::spawn(async move {
            // Keep Management and its transport alive until accepted captures,
            // native bridges, credential writes and Chrome listener removal have joined.
            let native_bridges = {
                let results = futures::future::join_all(
                    native_bridges
                        .into_iter()
                        .map(std::future::IntoFuture::into_future),
                )
                .await;
                let mut combined = Ok(());
                for result in results {
                    combined = Error::combine(combined, result);
                }
                combined
            };
            let automatic = match automatic {
                Some(automatic) => automatic.close().await.map_err(Error::from),
                None => Ok(()),
            };
            // Drain accepted captures while their Management and borrowed
            // Library transports still belong to this open Host.
            let capture = match capture {
                Some(capture) => capture.close().await,
                None => Ok(()),
            };
            let search_warmup = match search_warmup {
                Some(warmup) => warmup.close().await,
                None => Ok(()),
            };
            local_stop.cancel();
            platform_stop.cancel();
            file_grants.clear();
            if let Some(http) = file_http.lock().expect("Trove host file_http").as_ref() {
                http.begin_close();
            }
            // Management.close also closes ingest. media derivation's withdrawal, provider
            // shutdown and process reap must settle before that boundary.
            let preview = match preview {
                Some(preview) => preview.close().await.map_err(image_preview::host_error),
                None => Ok(()),
            };
            let remux = match remux {
                Some(remux) => remux.close().await.map_err(remote_remux::host_error),
                None => Ok(()),
            };
            let preview = Error::combine(
                native_bridges,
                Error::combine(
                    automatic,
                    Error::combine(
                        search_warmup,
                        Error::combine(capture, Error::combine(preview, remux)),
                    ),
                ),
            );
            // Native Complete/Reclaim transport outlives unmount and every
            // accepted native reply. The shared Owner is still open here.
            #[cfg(target_os = "macos")]
            let mounted = match mount {
                Some(mount) => mount.close().await,
                None => Ok(()),
            };
            files.ingest().begin_close();
            // Stop Management admission while existing transport requests drain.
            // Both joins complete before the shared Owner/CAS can close.
            let (transport, management_close) = tokio::join!(
                async move {
                    match transport {
                        Some(done) => done.await,
                        None => Ok(()),
                    }
                },
                management.close(),
            );
            let result = Error::combine(
                preview,
                Error::combine(transport, management_close.map_err(Error::from)),
            );
            #[cfg(target_os = "macos")]
            let result = Error::combine(mounted, result);
            // The transport's diagnostic timer has joined. Export once more
            // through this host's dispatch before FileHost drains logging.
            management.log_status();
            Error::combine(result, files.close().await.map_err(Error::from))
        });
        let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        admission.close = Some(done.clone());
        done
    }
    /// The owned join survives a dropped observer and preserves the final failure.
    pub async fn close(&self) -> Result<()> {
        self.start_close().await
    }
}
impl Drop for TroveHost {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.start_close());
        } else {
            if let Some(automatic) = &self
                .admission
                .lock()
                .expect("Trove host admission")
                .automatic
            {
                automatic.begin_close();
            }
            if let Some(capture) = &self.admission.lock().expect("Trove host admission").capture {
                capture.begin_close();
            }
            self.admission
                .lock()
                .expect("Trove host admission")
                .native_bridges
                .begin_close();
            if let Some(warmup) = &self
                .admission
                .lock()
                .expect("Trove host admission")
                .search_warmup
            {
                warmup.begin_close();
            }
            if let Some(preview) = &self.admission.lock().expect("Trove host admission").preview {
                preview.begin_close();
            }
            if let Some(remux) = &self.admission.lock().expect("Trove host admission").remux {
                remux.begin_close();
            }
            self.local_stop.cancel();
            self.platform_stop.cancel();
            self.file_grants.clear();
            if let Some(http) = self
                .file_http
                .lock()
                .expect("Trove host file_http")
                .as_ref()
            {
                http.begin_close();
            }
            self.files.ingest().begin_close();
            #[cfg(target_os = "macos")]
            if let Some(mount) = &self.admission.lock().expect("Trove host admission").mount {
                mount.request_close();
            }
        }
    }
}

fn has_peer_isolation_violation(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(cause) = current {
        if matches!(
            cause.downcast_ref::<sync_init::SyncError>(),
            Some(sync_init::SyncError::PeerIsolationViolation)
        ) {
            return true;
        }
        current = cause.source();
    }
    false
}

#[cfg(unix)]
#[path = "cli/plugins.rs"]
pub mod startup_plugins;
