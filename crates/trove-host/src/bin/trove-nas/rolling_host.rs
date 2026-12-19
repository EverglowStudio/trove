//! Whole-host rolling upgrade lifecycle controller for `trove-nas`.
//!
//! Coordinates read-only standby warmup, strict single-writer handoff (`host.lock` +
//! PostgreSQL `weft_metadata.writer_epoch` + CAS `<cas_root>/writer.epoch`),
//! surviving detached `TransferWorker` adoption/settlement, and clean demote/resume.

use crate::{
    config::{Config, PullPeer, execution},
    host_support::{Error, Result},
    layout::Layout,
    schema,
    transport::{
        AttributionState, RollingTransportConfig, RollingTransportHandle, Transport,
        build_lan_router, health, issuer,
    },
};
use connectrpc::ConnectError;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::PathBuf,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex as AsyncMutex, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_host::{
    image_preview::{ImagePreview, TrustedImageTools, host_error},
    nas_rollout::{
        HostRolloutController, HostRolloutFuture, HostStatus, TransferStatusEntry,
        TransferStatusReport, WorkerSupervisorSwitchResult, compute_current_exe_build_digest,
        verify_sealed_releases_readonly,
    },
    remote_remux::{RemoteRemux, TrustedVideoTools},
    rolling::{
        TransferClient, TransferError, TransferPhase, TransferRegistry, TransferSpec,
        TransferState, TransferWorker, WorkerSupervisorClient,
    },
};
use trove_management::{AdoptedRunKind, Management, ManagementStore};
use weft_core::{
    files::{FileError, FileStore, FileWriterFence},
    managed_files::ManagedFiles,
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{
    IngestRuntime,
    jobs::{FailureKind, JobFailure, JobKey},
};
use weft_plugin_host::{Host, SharedCapacityLedger};
use weft_storage::{Store, StoreError, WriterFence};

const DEFAULT_SHARED_CAPACITY_LIMIT: usize = 64;
const ADOPTION_POLL_INTERVAL: Duration = Duration::from_millis(200);
const DEFAULT_LEASE_HEARTBEAT_DIVISOR: u64 = 3;

/// Configuration for running `NasHost` in whole-host rolling upgrade mode.
#[derive(Clone, Debug)]
pub struct RollingOptions {
    pub slot: String,
    pub standby: bool,
    pub slots_dir: PathBuf,
    pub build_digest: Option<String>,
    pub worker_supervisor_socket: Option<PathBuf>,
    pub drain_grace: Duration,
    pub shared_capacity_limit: Option<usize>,
}

impl RollingOptions {
    pub fn validate(&self) -> Result<()> {
        if !matches!(self.slot.as_str(), "blue" | "green" | "primary") {
            return Err(Error::Invalid("rolling slot must be blue, green, or primary"));
        }
        if !self.slots_dir.is_absolute() {
            return Err(Error::Invalid("rolling slots_dir must be absolute"));
        }
        if let Some(sock) = &self.worker_supervisor_socket
            && !sock.is_absolute()
        {
            return Err(Error::Invalid(
                "worker_supervisor_socket path must be absolute",
            ));
        }
        if let Some(limit) = self.shared_capacity_limit
            && limit == 0
        {
            return Err(Error::Invalid("shared_capacity_limit must be positive"));
        }
        Ok(())
    }
}

/// Current lifecycle role of a rolling NAS host slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostRole {
    Standby,
    Active,
    Demoted,
}

impl HostRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standby => "standby",
            Self::Active => "active",
            Self::Demoted => "demoted",
        }
    }
}

struct RoleState {
    role: HostRole,
    writer_epoch: u64,
    standby_ready: bool,
    drained_cleanly: bool,
    adopted_transfers: u64,
}

struct ActivationState {
    ever_activated: bool,
    standby_routes: Option<weft_route::StandbyRoutes>,
    pending_manifest: Option<(PathBuf, trove_host::startup_plugins::Manifest)>,
    pull_peer: Option<PullPeer>,
    transport_handle: Option<Arc<RollingTransportHandle>>,
    mac_pair: Option<crate::pair::Pair>,
    retention_pair: Option<crate::pair::Pair>,
    execution_pairs: Vec<crate::pair::Pair>,
    receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    execution: Option<Arc<trove_host::execution_placement::ExecutionPlacement>>,
    epoch_stop: Option<CancellationToken>,
    watchers: JoinSet<()>,
    watched_transfers: Arc<Mutex<BTreeSet<String>>>,
}

/// Owned rolling controller coordinating standby warmup, atomic promote,
/// handoff prepare, demote, resume, and detached transfer adoption.
pub(super) struct RollingController {
    self_weak: std::sync::OnceLock<std::sync::Weak<Self>>,
    slot: String,
    instance_id: String,
    build_digest: String,
    config: Config,
    layout: Arc<Layout>,
    logging: Arc<Logging>,
    platform: Arc<Store>,
    owner: Arc<Owner>,
    file_store: FileStore,
    plugins: Arc<Host>,
    ingest: Arc<IngestRuntime>,
    management_store: ManagementStore,
    admission: weft_ingest::DownloadAdmission,
    scratch_admission: Arc<trove_management::scratch::ScratchAdmission>,
    promotion_policy: trove_management::PromotionSourcePolicy,
    preview: Option<Arc<ImagePreview>>,
    remux: Option<Arc<RemoteRemux>>,
    account_private: weft_account_private::Authorizer,
    management_authorizer: Option<trove_management::rpc::Authorizer>,
    account_pull_issuer: Option<issuer::Endpoint>,
    shared_management: Arc<RwLock<Arc<Management>>>,
    attribution: Arc<AttributionState>,
    health_state: Arc<health::RollingHealthState>,
    worker_supervisor_socket: Arc<RwLock<Option<PathBuf>>>,
    promoted_tx: watch::Sender<bool>,
    process_stop: CancellationToken,
    lifecycle: AsyncMutex<()>,
    role_state: Mutex<RoleState>,
    activation: AsyncMutex<ActivationState>,
}

/// Resources assembled during standby warmup and returned to [`super::runtime::Services`].
pub(super) struct OpenedRolling {
    pub(super) layout: Arc<Layout>,
    pub(super) logging: Arc<Logging>,
    pub(super) platform: Arc<Store>,
    pub(super) owner: Arc<Owner>,
    pub(super) files: Arc<ManagedFiles>,
    pub(super) plugins: Arc<Host>,
    pub(super) ingest: Arc<IngestRuntime>,
    pub(super) shared_management: Arc<RwLock<Arc<Management>>>,
    pub(super) preview: Option<Arc<ImagePreview>>,
    pub(super) remux: Option<Arc<RemoteRemux>>,
    pub(super) transport: Transport,
    pub(super) controller: Arc<RollingController>,
    pub(super) promoted_rx: watch::Receiver<bool>,
}

impl RollingController {
    /// Open a NAS host in rolling mode. Always warms up strictly read-only first;
    /// when `options.standby == false`, immediately self-promotes to active ownership.
    pub(super) async fn open(
        config: Config,
        options: RollingOptions,
        tools: Option<TrustedImageTools>,
        video_tools: Option<TrustedVideoTools>,
        stop: CancellationToken,
    ) -> Result<OpenedRolling> {
        config.validate()?;
        options.validate()?;

        let instance_id = uuid::Uuid::now_v7().to_string();
        let build_digest = options
            .build_digest
            .clone()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(compute_current_exe_build_digest);

        let input = config.clone();
        let (url, (lan, control_authorizer)) = tokio::task::spawn_blocking(move || {
            Ok::<_, Error>((input.database_url()?, input.lan()?))
        })
        .await??;

        let root = config.data_root.clone();
        let volume = config.volume.clone();
        let layout = Arc::new(
            tokio::task::spawn_blocking(move || Layout::open_standby(root, &volume)).await??,
        );

        let logs = layout.root.join("logs");
        let filter = config.log_filter.clone();
        let lock_name = format!("host-{}.lock", options.slot);
        let file_prefix = format!("host-{}", options.slot);
        let logging = Arc::new(
            tokio::task::spawn_blocking(move || {
                Logging::open_named(logs, &filter, &lock_name, &file_prefix)
            })
            .await??,
        );

        // Pre-verify plugin manifest and sealed plugin releases strictly read-only.
        let pending_manifest = if let Some(path) = config.plugins_file.clone() {
            let versions_file = layout.root.join("plugin-versions.json");
            Some(
                tokio::task::spawn_blocking(move || {
                    let bytes = crate::host_support::private_file::read(
                        &path,
                        trove_management::rpc::MAX_CONTROL_BYTES as u64,
                        true,
                    )?;
                    let manifest =
                        trove_host::startup_plugins::Manifest::from_nas_bytes_at(&path, &bytes)?;
                    verify_sealed_releases_readonly(&path, &versions_file)?;
                    Ok::<_, Error>((path, manifest))
                })
                .await??,
            )
        } else {
            None
        };

        // Open platform pool and immediately fence read-only before any validation queries.
        let platform = Arc::new(Store::open_existing(&url).await?);
        platform.set_writer_fence(WriterFence::ReadOnly);
        let identity = platform.identity().await?;
        layout.verify_identity(&identity)?;
        schema::require_management(&platform).await?;
        trove_core::library::catalog::search::validate_search_index(&platform).await?;

        // Open CAS FileStore and immediately fence read-only (skip mutating startup::check).
        let cas = layout.root.join("cas");
        let file_store = tokio::task::spawn_blocking(move || FileStore::open(cas)).await??;
        file_store.set_writer_fence(FileWriterFence::ReadOnly);
        let checked = layout.root.clone();
        let volume = config.volume.clone();
        tokio::task::spawn_blocking(move || volume.check_layout(&checked)).await??;

        // Open Owner and immediately fence its internal Store read-only.
        // Do NOT call attach_files, set_auto_select_bodies, pair.save, writeback, retention, or execution yet.
        let owner = Owner::open_existing(&url).await?;
        owner
            .storage(|store| {
                Box::pin(async move {
                    store.set_writer_fence(WriterFence::ReadOnly);
                    Ok(())
                })
            })
            .await?;
        weft_account_private::PrivateSyncExtension::attach(&owner)?;
        if owner.identity() != identity {
            let _ = owner.close().await;
            return Err(Error::Invalid("NAS Owner and ingest identities differ"));
        }
        if let Some(execution) = &config.execution
            && let Err(error) = execution.validate_owner(&config.workspace_id, &owner)
        {
            let _ = owner.close().await;
            return Err(error);
        }

        let managed_files = Arc::new(ManagedFiles::new(file_store.clone()));

        // Shared cross-process capacity ledger coordinates Host A + Host B + detached TransferWorkers.
        let ledger_root = layout.root.clone();
        let ledger_limit = options
            .shared_capacity_limit
            .unwrap_or(DEFAULT_SHARED_CAPACITY_LIMIT);
        let ledger = tokio::task::spawn_blocking(move || {
            SharedCapacityLedger::open(&ledger_root, ledger_limit)
        })
        .await?
        .map_err(|e| Error::io("open shared capacity ledger", e))?;
        let plugins = Arc::new(Host::with_shared_capacity(
            config.provider_capacity,
            ledger,
            instance_id.clone(),
        ));

        let weak_owner = Arc::downgrade(&owner);
        let completion: weft_ingest::CompletionObserver = Arc::new(move || {
            let owner = weak_owner.clone();
            Box::pin(async move {
                owner
                    .upgrade()
                    .ok_or_else(|| {
                        weft_core::ConnectError::failed_precondition("NAS Owner closed")
                    })?
                    .storage_write(|_| Box::pin(async { Ok(()) }))
                    .await
            })
        });
        let download_root = layout.root.clone();
        let volume = config.volume.clone();
        let admission: weft_ingest::DownloadAdmission =
            Arc::new(move || volume.admit(&download_root));

        let ingest = Arc::new(
            IngestRuntime::open_standby(
                platform.clone(),
                managed_files.clone(),
                layout.root.join("staging"),
                config.ingest(),
                Some(completion),
                Some(admission.clone()),
            )
            .with_subscriber(logging.dispatch())
            .await?,
        );

        let route_engine = match &config.routes {
            Some(route) => Some(weft_route::RouteEngineConfig {
                artifact: weft_route::MihomoArtifact::verify(route.mihomo_archive.clone()).await?,
                directory: layout.root.join("routes"),
                controller: route.controller,
            }),
            None => None,
        };
        let standby_routes =
            weft_route::attach_routes_standby(&owner, route_engine, config.provider_capacity)
                .await?;

        let job_budget = trove_host::JobBudget::default().max_jobs() as usize;
        let mut store = ManagementStore::open_standby(platform.clone(), job_budget).await?;
        store.attach_owner(&owner);
        store.bind_private_pull_workspace(&config.workspace_id)?;
        for source in &config.private_pull_sources {
            source.attach(&store)?;
        }
        let volume_root = layout.root.parent().unwrap_or(&layout.root);
        let scratch_location = trove_management::scratch::resolve_scratch_location(volume_root);
        #[cfg(not(test))]
        let scratch_policy = trove_management::scratch::ScratchPolicy::default();
        #[cfg(test)]
        let scratch_policy = {
            let mut policy = trove_management::scratch::ScratchPolicy::default();
            if let Some(reserve) = config.volume.test_reserve {
                policy.min_headroom_bytes = policy.min_headroom_bytes.min(reserve);
                policy.safety_margin_bytes = 0;
            }
            policy
        };
        let scratch_admission = trove_management::scratch::ScratchAdmission::new(
            scratch_location.clone(),
            scratch_policy,
        );
        store.attach_host_operations_with_volumes(
            layout.root.join("logs"),
            layout.root.join("cas"),
            Some(scratch_location),
            trove_management::scratch::resolve_db_volume_shared_path(),
        );
        let promotion_policy = config.promotion_policy()?;

        let standby_management = Management::new_standby(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            plugins.clone(),
            None,
            logging.clone(),
            Some(admission.clone()),
            Some(scratch_admission.clone()),
        );
        standby_management.set_enrichment_data_root(layout.root.clone());
        standby_management.set_promotion_policy(promotion_policy.clone());

        // Media tool inspection is strictly read-only and admission is gated by Management.
        let preview = if let Some(tools) = tools {
            let adapter = ImagePreview::start_with_admission(
                owner.clone(),
                ingest.clone(),
                layout.root.join("cas"),
                layout.root.join("media-derive-scratch"),
                tools,
                Some(&standby_management),
            )
            .map_err(host_error)?;
            adapter.initialized().await.map_err(host_error)?;
            Some(adapter)
        } else {
            None
        };
        let remux = if let Some(tools) = video_tools {
            let adapter = RemoteRemux::start_with_admission(
                owner.clone(),
                ingest.clone(),
                layout.root.join("cas"),
                layout.root.join("media-derive-scratch"),
                tools,
                Some(&standby_management),
            )
            .map_err(trove_host::remote_remux::host_error)?;
            adapter
                .initialized()
                .await
                .map_err(trove_host::remote_remux::host_error)?;
            Some(adapter)
        } else {
            None
        };

        let shared_management = Arc::new(RwLock::new(standby_management.clone()));
        let writer_epoch_atomic = Arc::new(AtomicU64::new(0));
        let attribution = Arc::new(AttributionState {
            instance_id: instance_id.clone(),
            build_digest: build_digest.clone(),
            writer_epoch: writer_epoch_atomic,
            inflight_requests: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicU64::new(0)),
        });
        let health_state = Arc::new(health::RollingHealthState {
            management: shared_management.clone(),
            is_active: Arc::new(AtomicBool::new(false)),
            standby_ready: Arc::new(AtomicBool::new(false)),
        });
        let (promoted_tx, promoted_rx) = watch::channel(false);

        let initial_issuer = match &lan.account_pull_issuer {
            Some(endpoint) => Some((
                endpoint.build_router(owner.clone(), store.clone(), &config.workspace_id)?,
                endpoint.token(),
            )),
            None => None,
        };

        let initial_lan_router = build_lan_router(
            owner.clone(),
            standby_management.clone(),
            config.workspace_id.clone(),
            control_authorizer.clone(),
            lan.management_authorizer.clone(),
            None,
            None,
            None,
            preview.clone(),
            remux.clone(),
        )?;

        let controller = Arc::new(Self {
            self_weak: std::sync::OnceLock::new(),
            slot: options.slot.clone(),
            instance_id,
            build_digest,
            config: config.clone(),
            layout: layout.clone(),
            logging: logging.clone(),
            platform: platform.clone(),
            owner: owner.clone(),
            file_store: file_store.clone(),
            plugins: plugins.clone(),
            ingest: ingest.clone(),
            management_store: store,
            admission,
            scratch_admission,
            promotion_policy,
            preview: preview.clone(),
            remux: remux.clone(),
            account_private: control_authorizer,
            management_authorizer: lan.management_authorizer,
            account_pull_issuer: lan.account_pull_issuer,
            shared_management: shared_management.clone(),
            attribution: attribution.clone(),
            health_state: health_state.clone(),
            worker_supervisor_socket: Arc::new(RwLock::new(
                options.worker_supervisor_socket.clone(),
            )),
            promoted_tx,
            process_stop: stop.clone(),
            lifecycle: AsyncMutex::new(()),
            role_state: Mutex::new(RoleState {
                role: HostRole::Standby,
                writer_epoch: 0,
                standby_ready: false,
                drained_cleanly: false,
                adopted_transfers: 0,
            }),
            activation: AsyncMutex::new(ActivationState {
                ever_activated: false,
                standby_routes: Some(standby_routes),
                pending_manifest,
                pull_peer: lan.pull,
                transport_handle: None,
                mac_pair: None,
                retention_pair: None,
                execution_pairs: Vec::new(),
                receiver: None,
                execution: None,
                epoch_stop: None,
                watchers: JoinSet::new(),
                watched_transfers: Arc::new(Mutex::new(BTreeSet::new())),
            }),
        });

        let _ = controller.self_weak.set(Arc::downgrade(&controller));
        let (transport, transport_handle) = Transport::start_rolling(
            &layout,
            owner.clone(),
            shared_management.clone(),
            &logging,
            RollingTransportConfig {
                slot: options.slot,
                slots_dir: options.slots_dir,
                library_token: lan.library_token,
                file_store,
                health_listen: config.health_listen,
                volume: config.volume,
                plugins_file: config.plugins_file,
                drain_grace: options.drain_grace,
                attribution,
                health_state: health_state.clone(),
                host_controller: controller.clone(),
                account_pull_issuer: initial_issuer,
                lan_router: initial_lan_router,
                local_router_extra: None,
            },
            stop,
        )
        .await?;

        controller.activation.lock().await.transport_handle = Some(transport_handle);
        {
            let mut st = controller
                .role_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.role = HostRole::Standby;
            st.standby_ready = true;
        }
        health_state.standby_ready.store(true, Ordering::Release);

        if !options.standby {
            controller
                .promote_internal(None)
                .await
                .map_err(Error::from)?;
        }

        Ok(OpenedRolling {
            layout,
            logging,
            platform,
            owner,
            files: managed_files,
            plugins,
            ingest,
            shared_management,
            preview,
            remux,
            transport,
            controller,
            promoted_rx,
        })
    }

    pub(super) fn current_management(&self) -> Arc<Management> {
        self.shared_management
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn receiver(&self) -> Option<Arc<crate::writeback::receiver::Receiver>> {
        self.activation
            .try_lock()
            .ok()
            .and_then(|act| act.receiver.clone())
    }

    pub(super) async fn receiver_async(&self) -> Option<Arc<crate::writeback::receiver::Receiver>> {
        self.activation.lock().await.receiver.clone()
    }

    /// Snapshot current host rolling status (scanning live transfers without blocking the executor).
    pub(super) async fn status_snapshot(&self) -> HostStatus {
        let transfers_dir = self.layout.root.join("transfers");
        let active_transfers = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .map(|list| list.len() as u64)
            .unwrap_or(0);
        let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
        HostStatus {
            slot: self.slot.clone(),
            role: st.role.as_str().into(),
            holds_root_lock: self.layout.holds_exclusive(),
            writer_epoch: st.writer_epoch,
            instance_id: self.instance_id.clone(),
            build_digest: self.build_digest.clone(),
            pid: std::process::id(),
            standby_ready: st.standby_ready,
            active_transfers,
            adopted_transfers: st.adopted_transfers,
            drained_cleanly: st.drained_cleanly,
            inflight_requests: self.attribution.inflight_requests(),
            active_connections: self.attribution.active_connections(),
        }
    }

    /// Start a detached `TransferWorker` (via `WorkerSupervisor` when configured, else
    /// directly via `TransferWorker::spawn_detached`) and attach the active host's
    /// adoption/settlement watcher so the transfer survives Host A -> Host B cutover.
    pub(super) async fn start_detached_transfer(
        self: &Arc<Self>,
        mut spec: TransferSpec,
    ) -> Result<TransferState> {
        let (role, current_epoch) = {
            let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            (st.role, st.writer_epoch)
        };
        if role != HostRole::Active || !self.layout.holds_exclusive() || current_epoch == 0 {
            return Err(Error::Connect(Arc::new(ConnectError::failed_precondition(
                "host must be active before starting a detached transfer",
            ))));
        }
        if spec.data_root.as_os_str().is_empty() {
            spec.data_root = self.layout.root.clone();
        }
        if spec.cas_root.as_os_str().is_empty() {
            spec.cas_root = self.layout.root.join("cas");
        }
        if spec.owner_epoch == 0 {
            spec.owner_epoch = current_epoch;
        }
        spec.validate()
            .map_err(|e| Error::Connect(Arc::new(ConnectError::invalid_argument(e.to_string()))))?;

        let supervisor_socket = self
            .worker_supervisor_socket
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let socket_path = if let Some(sup_sock) = supervisor_socket {
            let mut client = WorkerSupervisorClient::connect(&sup_sock)
                .await
                .map_err(|e| Error::Connect(Arc::new(ConnectError::unavailable(e.to_string()))))?;
            let spawned = client
                .spawn_transfer(spec.clone())
                .await
                .map_err(|e| Error::Connect(Arc::new(ConnectError::failed_precondition(e.to_string()))))?;
            spawned.socket_path
        } else {
            TransferWorker::spawn_detached(&spec)
                .map_err(|e| Error::Connect(Arc::new(ConnectError::unavailable(e.to_string()))))?;
            spec.socket_path()
        };

        let deadline = Instant::now() + Duration::from_millis(spec.startup_timeout_ms.max(500));
        let attached = loop {
            if self.process_stop.is_cancelled() {
                return Err(Error::Invalid("host shutting down while starting transfer"));
            }
            match TransferClient::connect(&socket_path).await {
                Ok(mut client) => match client.attach(&self.instance_id, current_epoch).await {
                    Ok(state) => break state,
                    Err(TransferError::Fenced { message, .. }) => {
                        return Err(Error::Connect(Arc::new(ConnectError::failed_precondition(
                            message,
                        ))));
                    }
                    Err(err) => {
                        return Err(Error::Connect(Arc::new(ConnectError::unavailable(
                            err.to_string(),
                        ))));
                    }
                },
                Err(err) => {
                    if Instant::now() >= deadline {
                        return Err(Error::Connect(Arc::new(ConnectError::unavailable(format!(
                            "detached transfer worker failed to bind control socket: {err}"
                        )))));
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };

        let mut act = self.activation.lock().await;
        let epoch_stop = act
            .epoch_stop
            .clone()
            .unwrap_or_else(|| self.process_stop.child_token());
        let management = self.current_management();
        self.spawn_transfer_watcher(&mut act, attached.clone(), current_epoch, management, epoch_stop)
            .await;
        Ok(attached)
    }

    async fn stop_watchers(act: &mut ActivationState) {
        if let Some(token) = act.epoch_stop.take() {
            token.cancel();
        }
        while act.watchers.join_next().await.is_some() {}
        act.watched_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    async fn fence_all_readonly(&self) {
        self.platform.set_writer_fence(WriterFence::ReadOnly);
        self.file_store
            .set_writer_fence(FileWriterFence::ReadOnly);
        let _ = self
            .owner
            .storage(|store| {
                Box::pin(async move {
                    store.set_writer_fence(WriterFence::ReadOnly);
                    Ok(())
                })
            })
            .await;
    }

    async fn rollback_failed_promote(&self, act: &mut ActivationState, prev_role: HostRole) {
        Self::stop_watchers(act).await;
        if let Some(handle) = &act.transport_handle {
            handle.unbind_root_management().await;
        }
        let _ = self.ingest.deactivate_writer().await;
        self.fence_all_readonly().await;
        let _ = self.layout.release_exclusive();
        self.health_state.is_active.store(false, Ordering::Release);
        self.health_state
            .standby_ready
            .store(prev_role == HostRole::Standby, Ordering::Release);
        let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
        st.role = prev_role;
        st.standby_ready = prev_role == HostRole::Standby;
    }

    async fn promote_internal(
        self: &Arc<Self>,
        expected_prev_epoch: Option<u64>,
    ) -> std::result::Result<HostStatus, ConnectError> {
        let _guard = self.lifecycle.lock().await;
        let prev_role = {
            let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.role == HostRole::Active {
                return Err(ConnectError::failed_precondition("host is already active"));
            }
            st.role
        };

        // Step 1: Strict non-blocking old-writer proof via `<data_root>/host.lock`.
        let layout_for_lock = self.layout.clone();
        match tokio::task::spawn_blocking(move || layout_for_lock.acquire_exclusive())
            .await
            .map_err(|_| ConnectError::internal("root lock worker failed"))?
        {
            Ok(()) => {}
            Err(Error::Io {
                kind: io::ErrorKind::AddrInUse,
                ..
            }) => {
                return Err(ConnectError::failed_precondition(
                    "old writer still holds host lock",
                ));
            }
            Err(error) => {
                return Err(ConnectError::failed_precondition(format!(
                    "failed to acquire host lock: {error}"
                )));
            }
        }

        // Step 2: Atomically advance PostgreSQL writer epoch.
        let expected_i64 = expected_prev_epoch
            .map(|e| i64::try_from(e).map_err(|_| ConnectError::invalid_argument("epoch overflow")))
            .transpose()?;
        let new_epoch = match self
            .platform
            .promote_writer_epoch(expected_i64, &self.instance_id)
            .await
        {
            Ok(epoch) => epoch as u64,
            Err(StoreError::Fenced) => {
                let _ = self.layout.release_exclusive();
                return Err(ConnectError::failed_precondition(
                    "PostgreSQL writer epoch fenced",
                ));
            }
            Err(error) => {
                let _ = self.layout.release_exclusive();
                return Err(ConnectError::unavailable(format!(
                    "PostgreSQL writer epoch promotion failed: {error}"
                )));
            }
        };

        // Step 3: Mirror the exact Active fence onto Owner's Store.
        let owner_fence = WriterFence::Active {
            epoch: new_epoch as i64,
            holder_id: self.instance_id.clone(),
        };
        if let Err(error) = self
            .owner
            .storage(move |store| {
                Box::pin(async move {
                    store.set_writer_fence(owner_fence);
                    Ok(())
                })
            })
            .await
        {
            self.fence_all_readonly().await;
            let _ = self.layout.release_exclusive();
            return Err(error);
        }

        // Step 4: Atomically advance CAS `<cas_root>/writer.epoch`.
        let cas_store = self.file_store.clone();
        let holder = self.instance_id.clone();
        let cas_advance = tokio::task::spawn_blocking(move || match cas_store.read_writer_epoch() {
            Ok(None) => cas_store.advance_writer_epoch(None, new_epoch, &holder),
            Ok(Some((cas_epoch, _))) => {
                let cas_expected = expected_prev_epoch.map(|prev| prev.min(cas_epoch));
                cas_store.advance_writer_epoch(cas_expected, new_epoch, &holder)
            }
            Err(err) => Err(err),
        })
        .await
        .map_err(|_| ConnectError::internal("CAS epoch advance worker failed"))?;
        if let Err(error) = cas_advance {
            self.fence_all_readonly().await;
            let _ = self.layout.release_exclusive();
            return Err(match error {
                FileError::Fenced => ConnectError::failed_precondition("CAS writer epoch fenced"),
                other => ConnectError::failed_precondition(format!(
                    "CAS writer epoch advance failed: {other}"
                )),
            });
        }

        let mut act = self.activation.lock().await;
        let activate_result: std::result::Result<usize, ConnectError> = async {
            // Step 5: First-promotion one-time wiring (Owner files, StandbyRoutes, plugins,
            // writeback/retention/execution, and dynamic transport router swap).
            if !act.ever_activated {
                if self.owner.files().is_err() {
                    self.owner.attach_files(self.file_store.clone())?;
                }
                self.owner
                    .set_auto_select_bodies(Some(trove_host::work_body_selection_policy()))?;

                let active_routes = match act.standby_routes.take() {
                    Some(standby) => Some(standby.activate().await?),
                    None => None,
                };

                let active_management = if let Some(routes) = active_routes {
                    let old_mgmt = self.current_management();
                    let promoted_mgmt = Management::new_standby(
                        self.management_store.clone(),
                        self.platform.clone(),
                        self.ingest.clone(),
                        self.plugins.clone(),
                        Some(routes),
                        self.logging.clone(),
                        Some(self.admission.clone()),
                        Some(self.scratch_admission.clone()),
                    );
                    promoted_mgmt.set_enrichment_data_root(self.layout.root.clone());
                    promoted_mgmt.set_promotion_policy(self.promotion_policy.clone());
                    *self
                        .shared_management
                        .write()
                        .unwrap_or_else(|e| e.into_inner()) = promoted_mgmt.clone();
                    let _ = old_mgmt.close_for_shutdown().await;
                    promoted_mgmt
                } else {
                    self.current_management()
                };

                if let Some((plugins_file, manifest)) = act.pending_manifest.take() {
                    manifest
                        .restore_nas_versions(
                            &active_management,
                            self.layout.root.join("plugin-versions.json"),
                            plugins_file,
                        )
                        .await
                        .map_err(host_err_to_connect)?;
                }

                // Activate optional writeback, retention, and execution only upon active ownership.
                if let Some(writeback) = &self.config.writeback {
                    let path = writeback.mac_pair_file.clone();
                    let workspace = writeback.workspace_id.clone();
                    let pair = tokio::task::spawn_blocking(move || {
                        crate::pair::Pair::read(&path, &workspace)
                    })
                    .await
                    .map_err(|_| ConnectError::internal("pair read worker failed"))?
                    .map_err(nas_err_to_connect)?;
                    pair.save(&self.owner).await.map_err(nas_err_to_connect)?;
                    let receiver = crate::writeback::receiver::Receiver::start(
                        self.owner.clone(),
                        active_management.clone(),
                        writeback.clone(),
                        pair.pairing_id().to_owned(),
                    )
                    .map_err(nas_err_to_connect)?;
                    act.mac_pair = Some(pair);
                    act.receiver = Some(receiver);
                }

                let retention = if let Some(retention) = &self.config.retention {
                    retention
                        .validate_target(&self.config.workspace_id, self.owner.identity())
                        .map_err(nas_err_to_connect)?;
                    let path = retention.source_pair_file.clone();
                    let workspace = self.config.workspace_id.clone();
                    let pair = tokio::task::spawn_blocking(move || {
                        crate::pair::Pair::read(&path, &workspace)
                    })
                    .await
                    .map_err(|_| ConnectError::internal("retention pair read worker failed"))?
                    .map_err(nas_err_to_connect)?;
                    if act
                        .mac_pair
                        .as_ref()
                        .is_some_and(|mac| mac.pairing_id() == pair.pairing_id())
                    {
                        return Err(ConnectError::invalid_argument(
                            "retention and writeback Pair IDs must differ",
                        ));
                    }
                    pair.save(&self.owner).await.map_err(nas_err_to_connect)?;
                    let control = retention
                        .control(
                            &self.config.workspace_id,
                            active_management.clone(),
                            self.owner.clone(),
                            &pair,
                            self.account_private.clone(),
                        )
                        .map_err(nas_err_to_connect)?;
                    act.retention_pair = Some(pair);
                    Some(control)
                } else {
                    None
                };

                let execution_controls = if let Some(execution) = &self.config.execution {
                    let mut pairs = Vec::new();
                    execution
                        .open_pairs(
                            &self.owner,
                            &mut pairs,
                            [act.mac_pair.as_ref(), act.retention_pair.as_ref()],
                        )
                        .await
                        .map_err(nas_err_to_connect)?;
                    let assembled = execution
                        .assemble(
                            &self.config.workspace_id,
                            active_management.clone(),
                            self.owner.clone(),
                            self.ingest.clone(),
                            self.remux.clone(),
                            &pairs,
                        )
                        .map_err(nas_err_to_connect)?;
                    assembled
                        .enable_recovery()
                        .await
                        .map_err(|e| ConnectError::new(e.code(), e.to_string()))?;
                    let controls = execution
                        .controls(assembled.clone(), self.account_private.clone())
                        .map_err(nas_err_to_connect)?;
                    act.execution_pairs = pairs;
                    act.execution = Some(assembled);
                    Some(controls)
                } else {
                    None
                };

                let pull_receiver = match act.pull_peer.take() {
                    Some(peer) => Some(trove_host::subscription_pull::Receiver::new(
                        active_management.clone(),
                        self.owner.clone(),
                        self.config.workspace_id.clone(),
                        peer.node,
                        &peer.token,
                        peer.client,
                    )?),
                    None => None,
                };

                let active_lan_router = build_lan_router(
                    self.owner.clone(),
                    active_management.clone(),
                    self.config.workspace_id.clone(),
                    self.account_private.clone(),
                    self.management_authorizer.clone(),
                    pull_receiver,
                    act.receiver.clone(),
                    retention,
                    self.preview.clone(),
                    self.remux.clone(),
                )
                .map_err(nas_err_to_connect)?;

                let active_local_router =
                    trove_host::platform_router(self.owner.clone(), true, Arc::new(|_| Ok(())));
                let active_local_router = trove_host::nas_rollout::register_local_dynamic(
                    active_local_router,
                    self.shared_management.clone(),
                    self.config.plugins_file.clone(),
                    self.process_stop.clone(),
                    Some(self.clone()),
                );
                let (active_local_router, active_lan_router) =
                    execution::register(execution_controls, active_local_router, active_lan_router);

                if let Some(handle) = &act.transport_handle {
                    handle.swap_backend_router(active_lan_router);
                    handle.swap_local_router(active_local_router);
                    if let Some(issuer) = &self.account_pull_issuer {
                        let issuer_router = issuer
                            .build_router(
                                self.owner.clone(),
                                active_management.store.clone(),
                                &self.config.workspace_id,
                            )
                            .map_err(nas_err_to_connect)?;
                        handle.swap_issuer_router(issuer_router);
                    }
                    handle
                        .rebind_slot_management(active_management)
                        .await
                        .map_err(nas_err_to_connect)?;
                }

                act.ever_activated = true;
            }

            // Step 6: Scan and attach surviving detached TransferWorkers at `new_epoch`.
            let (protected_stages, adopted_commands, live_adopted) =
                self.scan_and_attach_transfers(new_epoch).await?;

            // Step 7: Activate IngestRuntime and Management under `new_epoch`.
            self.ingest
                .activate_writer(&protected_stages, &adopted_commands)
                .await
                .map_err(|e| {
                    ConnectError::failed_precondition(format!("ingest activate_writer failed: {e}"))
                })?;

            let management = self.current_management();
            management
                .activate_owner(&self.config.workspace_id, new_epoch, &adopted_commands)
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("activate_owner failed: {e}")))?;

            // Step 8: Bind `<data_root>/management.sock` strictly under `host.lock`.
            if let Some(handle) = &act.transport_handle {
                handle
                    .bind_root_management(management.clone())
                    .await
                    .map_err(nas_err_to_connect)?;
            }

            // Step 9: Start background adoption/settlement watchers for all surviving transfers.
            Self::stop_watchers(&mut act).await;
            let epoch_stop = self.process_stop.child_token();
            act.epoch_stop = Some(epoch_stop.clone());
            let adopted_count = live_adopted.len();
            for transfer in live_adopted {
                self.spawn_transfer_watcher(
                    &mut act,
                    transfer,
                    new_epoch,
                    management.clone(),
                    epoch_stop.clone(),
                )
                .await;
            }
            Ok(adopted_count)
        }
        .await;

        let adopted_count = match activate_result {
            Ok(count) => count,
            Err(error) => {
                self.rollback_failed_promote(&mut act, prev_role).await;
                return Err(error);
            }
        };

        self.attribution
            .writer_epoch
            .store(new_epoch, Ordering::Release);
        self.health_state.is_active.store(true, Ordering::Release);
        self.health_state
            .standby_ready
            .store(false, Ordering::Release);
        {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.role = HostRole::Active;
            st.writer_epoch = new_epoch;
            st.standby_ready = false;
            st.drained_cleanly = false;
            st.adopted_transfers = adopted_count as u64;
        }
        let _ = self.promoted_tx.send(true);
        drop(act);
        Ok(self.status_snapshot().await)
    }

    async fn scan_and_attach_transfers(
        &self,
        writer_epoch: u64,
    ) -> std::result::Result<(BTreeSet<String>, BTreeSet<String>, Vec<TransferState>), ConnectError>
    {
        let transfers_dir = self.layout.root.join("transfers");
        let live = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .map_err(|e| ConnectError::unavailable(format!("transfer scan failed: {e}")))?;

        let mut protected_stages = BTreeSet::new();
        let mut adopted_commands = BTreeSet::new();
        let mut attached_list = Vec::new();

        for transfer in live {
            if !matches!(
                transfer.state,
                TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
            ) {
                continue;
            }
            match TransferClient::connect(&transfer.socket_path).await {
                Ok(mut client) => match client.attach(&self.instance_id, writer_epoch).await {
                    Ok(state) => {
                        adopted_commands.insert(state.command_id.clone());
                        if let Some(name) = state.stage_path.file_name().and_then(|n| n.to_str()) {
                            protected_stages.insert(name.to_owned());
                        }
                        if let Some(name) = state.chunks_path.file_name().and_then(|n| n.to_str()) {
                            protected_stages.insert(name.to_owned());
                        }
                        attached_list.push(state);
                    }
                    Err(TransferError::Fenced { message, .. }) => {
                        return Err(ConnectError::failed_precondition(message));
                    }
                    Err(_) => {
                        // Worker exited or transitioned while probing; skip safely.
                    }
                },
                Err(_) => {
                    // Worker exited cleanly between scan and attach.
                }
            }
        }
        Ok((protected_stages, adopted_commands, attached_list))
    }

    async fn spawn_transfer_watcher(
        &self,
        act: &mut ActivationState,
        transfer: TransferState,
        writer_epoch: u64,
        management: Arc<Management>,
        epoch_stop: CancellationToken,
    ) {
        {
            let mut watched = act
                .watched_transfers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !watched.insert(transfer.transfer_id.clone()) {
                return;
            }
        }

        let lease_ms = self.config.ingest().lease_ms;
        let job_key = JobKey {
            namespace: "trove".into(),
            command_id: transfer.command_id.clone(),
        };
        let initial_claim = self
            .ingest
            .jobs()
            .adopt_lease_for_handoff(&job_key, &self.instance_id, u64::from(lease_ms))
            .await
            .ok();

        let account_guard = match (
            transfer.account_id.as_deref(),
            transfer.subscription_item_id.as_deref(),
            parse_adopted_run_kind(&transfer.run_kind),
        ) {
            (Some(account_id), Some(sub_item_id), Some(kind)) => Some(
                management.register_adopted_subscription_slot(
                    account_id,
                    sub_item_id,
                    kind,
                    &transfer.plugin_id,
                    &transfer.artifact,
                    &transfer.executor,
                ),
            ),
            _ => None,
        };

        let ingest = self.ingest.clone();
        let owner = self.owner.clone();
        let watched_transfers = act.watched_transfers.clone();
        let dispatch = self.logging.dispatch();
        let transfer_id = transfer.transfer_id.clone();
        let command_id = transfer.command_id.clone();
        let socket_path = transfer.socket_path.clone();

        act.watchers.spawn(
            async move {
                let mut claim = initial_claim;
                let _account_guard = account_guard;
                let heartbeat_interval =
                    Duration::from_millis((u64::from(lease_ms) / DEFAULT_LEASE_HEARTBEAT_DIVISOR).max(1_000));
                let mut last_heartbeat = Instant::now();
                let mut client: Option<TransferClient> = None;

                let mut settled = false;
                loop {
                    if epoch_stop.is_cancelled() {
                        // Host is handing off or demoting: leave detached worker running!
                        break;
                    }

                    if let Some(current_claim) = claim.as_ref()
                        && last_heartbeat.elapsed() >= heartbeat_interval
                    {
                        if let Ok(_snap) = ingest.jobs().heartbeat(current_claim, lease_ms).await {
                            last_heartbeat = Instant::now();
                        } else {
                            claim = None;
                        }
                    }

                    if client.is_none() {
                        match TransferClient::connect(&socket_path).await {
                            Ok(conn) => client = Some(conn),
                            Err(_) => {
                                // Worker already exited before our poll.
                                settled = true;
                                break;
                            }
                        }
                    }

                    let status_res = match client.as_mut() {
                        Some(conn) => conn.status().await,
                        None => continue,
                    };
                    let state = match status_res {
                        Ok(state) => state,
                        Err(_) => {
                            client = None;
                            tokio::select! {
                                biased;
                                _ = epoch_stop.cancelled() => break,
                                _ = tokio::time::sleep(ADOPTION_POLL_INTERVAL) => continue,
                            }
                        }
                    };

                    match state.state {
                        TransferPhase::Starting | TransferPhase::Running => {
                            tokio::select! {
                                biased;
                                _ = epoch_stop.cancelled() => break,
                                _ = tokio::time::sleep(ADOPTION_POLL_INTERVAL) => {}
                            }
                        }
                        TransferPhase::ReadyToPublish => {
                            let mut publish_ok = true;
                            if let Some(sha256) = state.sha256.as_deref()
                                && state.stage_path.exists()
                            {
                                match ingest
                                    .seal_staged_file(&state.stage_path, state.staged_bytes, sha256)
                                    .await
                                {
                                    Ok(_manifest) => {}
                                    Err(weft_ingest::Error::Fenced) => {
                                        // Higher-epoch host owns this transfer now; stop without acking.
                                        break;
                                    }
                                    Err(err) => {
                                        publish_ok = false;
                                        if let Some(current_claim) = claim.as_ref() {
                                            let _ = ingest
                                                .jobs()
                                                .fail(
                                                    current_claim,
                                                    JobFailure {
                                                        kind: FailureKind::SourceChanged,
                                                        operation: "seal_staged_file".into(),
                                                        detail: err.to_string(),
                                                    },
                                                )
                                                .await;
                                        }
                                        if let Some(conn) = client.as_mut() {
                                            let _ = conn.cancel(writer_epoch).await;
                                        }
                                    }
                                }
                            }
                            if publish_ok {
                                if let Some(current_claim) = claim.as_ref() {
                                    if let Err(err) = ingest.jobs().complete(current_claim).await {
                                        if matches!(err, weft_ingest::jobs::JobError::Fenced) {
                                            break;
                                        }
                                    }
                                }
                                let _ = owner.notify_storage_changed().await;
                                if let Some(conn) = client.as_mut() {
                                    let _ = conn.ack_published(writer_epoch).await;
                                }
                            }
                            settled = true;
                            break;
                        }
                        TransferPhase::Failed => {
                            if let Some(current_claim) = claim.as_ref() {
                                let _ = ingest
                                    .jobs()
                                    .fail(
                                        current_claim,
                                        JobFailure {
                                            kind: FailureKind::Provider,
                                            operation: "detached_transfer".into(),
                                            detail: state
                                                .error
                                                .unwrap_or_else(|| "detached transfer failed".into()),
                                        },
                                    )
                                    .await;
                            }
                            settled = true;
                            break;
                        }
                        TransferPhase::Cancelled | TransferPhase::Acknowledged => {
                            settled = true;
                            break;
                        }
                    }
                }

                if settled {
                    management.unregister_adopted_command(&command_id);
                }
                watched_transfers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&transfer_id);
            }
            .with_subscriber(dispatch),
        );
    }

    /// Graceful host shutdown cleanup of rolling-owned resources (never terminates
    /// detached `TransferWorker` processes).
    pub(super) async fn close_rolling(&self) -> Result<()> {
        let mut act = self.activation.lock().await;
        Self::stop_watchers(&mut act).await;
        if let Some(handle) = &act.transport_handle {
            handle.close_management_sockets().await;
        }
        if let Some(receiver) = &act.receiver {
            receiver.begin_close();
        }
        let receiver_res = match act.receiver.take() {
            Some(receiver) => receiver.close().await,
            None => Ok(()),
        };
        for pair in act.execution_pairs.drain(..) {
            pair.close().await;
        }
        if let Some(pair) = act.retention_pair.take() {
            pair.close().await;
        }
        if let Some(pair) = act.mac_pair.take() {
            pair.close().await;
        }
        act.execution = None;
        receiver_res
    }
}

impl HostRolloutController for RollingController {
    fn host_status(&self) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move { Ok(self.status_snapshot().await) })
    }

    fn handoff_prepare(&self, timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                if st.role != HostRole::Active {
                    return Err(ConnectError::failed_precondition(
                        "host must be active for handoff prepare",
                    ));
                }
            }

            let management = self.current_management();
            let quiesce = management
                .prepare_handoff(timeout_ms)
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("prepare_handoff failed: {e}")))?;

            {
                let mut act = self.activation.lock().await;
                Self::stop_watchers(&mut act).await;
                if let Some(handle) = &act.transport_handle {
                    handle.unbind_root_management().await;
                }
            }

            self.ingest.deactivate_writer().await.map_err(|e| {
                ConnectError::failed_precondition(format!("ingest deactivate_writer failed: {e}"))
            })?;

            self.fence_all_readonly().await;

            let layout = self.layout.clone();
            tokio::task::spawn_blocking(move || layout.release_exclusive())
                .await
                .map_err(|_| ConnectError::internal("root lock release worker failed"))?
                .map_err(nas_err_to_connect)?;

            self.health_state.is_active.store(false, Ordering::Release);
            self.health_state
                .standby_ready
                .store(false, Ordering::Release);
            {
                let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                st.role = HostRole::Demoted;
                st.standby_ready = false;
                st.drained_cleanly = quiesce.drained_cleanly;
                st.adopted_transfers = 0;
            }
            Ok(self.status_snapshot().await)
        })
    }

    fn promote(
        &self,
        expected_prev_epoch: u64,
        _previous_holder_id: String,
    ) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let this = self
                .self_weak
                .get()
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| ConnectError::failed_precondition("rolling controller closed"))?;
            this.promote_internal(Some(expected_prev_epoch)).await
        })
    }

    fn demote(&self, _timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            {
                let mut act = self.activation.lock().await;
                Self::stop_watchers(&mut act).await;
                if let Some(handle) = &act.transport_handle {
                    handle.unbind_root_management().await;
                }
            }
            let management = self.current_management();
            management
                .demote_owner()
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("demote_owner failed: {e}")))?;
            self.ingest.deactivate_writer().await.map_err(|e| {
                ConnectError::failed_precondition(format!("ingest deactivate_writer failed: {e}"))
            })?;
            self.fence_all_readonly().await;
            let layout = self.layout.clone();
            tokio::task::spawn_blocking(move || layout.release_exclusive())
                .await
                .map_err(|_| ConnectError::internal("root lock release worker failed"))?
                .map_err(nas_err_to_connect)?;

            self.health_state.is_active.store(false, Ordering::Release);
            self.health_state
                .standby_ready
                .store(false, Ordering::Release);
            {
                let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                st.role = HostRole::Demoted;
                st.standby_ready = false;
                st.drained_cleanly = true;
                st.adopted_transfers = 0;
            }
            Ok(self.status_snapshot().await)
        })
    }

    fn resume(&self) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            let (role, my_epoch) = {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                (st.role, st.writer_epoch)
            };
            if role == HostRole::Active {
                return Ok(self.status_snapshot().await);
            }
            if role != HostRole::Demoted || my_epoch == 0 {
                return Err(ConnectError::failed_precondition(
                    "only a demoted previously-active host can resume",
                ));
            }

            // Confirm PG writer_epoch has not advanced before re-acquiring host.lock.
            let (pg_epoch, pg_holder) = self.platform.writer_epoch().await.map_err(|e| {
                ConnectError::unavailable(format!("failed to read PostgreSQL writer epoch: {e}"))
            })?;
            if pg_epoch as u64 != my_epoch || pg_holder != self.instance_id {
                return Err(ConnectError::failed_precondition(
                    "writer epoch has already advanced to another host",
                ));
            }

            let layout = self.layout.clone();
            match tokio::task::spawn_blocking(move || layout.acquire_exclusive())
                .await
                .map_err(|_| ConnectError::internal("root lock worker failed"))?
            {
                Ok(()) => {}
                Err(Error::Io {
                    kind: io::ErrorKind::AddrInUse,
                    ..
                }) => {
                    return Err(ConnectError::failed_precondition(
                        "host lock is held by another writer",
                    ));
                }
                Err(err) => return Err(nas_err_to_connect(err)),
            }

            // Re-verify PG epoch under host.lock before re-enabling Active fences.
            let (pg_epoch_after, pg_holder_after) =
                self.platform.writer_epoch().await.map_err(|e| {
                    let _ = self.layout.release_exclusive();
                    ConnectError::unavailable(format!("failed to re-check writer epoch: {e}"))
                })?;
            if pg_epoch_after as u64 != my_epoch || pg_holder_after != self.instance_id {
                let _ = self.layout.release_exclusive();
                return Err(ConnectError::failed_precondition(
                    "writer epoch advanced while acquiring host lock",
                ));
            }

            let fence = WriterFence::Active {
                epoch: my_epoch as i64,
                holder_id: self.instance_id.clone(),
            };
            self.platform.set_writer_fence(fence.clone());
            self.owner
                .storage(move |store| {
                    Box::pin(async move {
                        store.set_writer_fence(fence);
                        Ok(())
                    })
                })
                .await
                .inspect_err(|_| {
                    let _ = self.layout.release_exclusive();
                })?;
            self.file_store.set_writer_fence(FileWriterFence::Active {
                epoch: my_epoch,
                holder_id: self.instance_id.clone(),
            });

            let mut act = self.activation.lock().await;
            let resume_result: std::result::Result<usize, ConnectError> = async {
                let (protected_stages, adopted_commands, live_adopted) =
                    self.scan_and_attach_transfers(my_epoch).await?;
                self.ingest
                    .activate_writer(&protected_stages, &adopted_commands)
                    .await
                    .map_err(|e| {
                        ConnectError::failed_precondition(format!(
                            "ingest activate_writer failed during resume: {e}"
                        ))
                    })?;
                let management = self.current_management();
                management
                    .resume_from_handoff(&self.config.workspace_id)
                    .await
                    .map_err(|e| {
                        ConnectError::new(e.code(), format!("resume_from_handoff failed: {e}"))
                    })?;
                if let Some(handle) = &act.transport_handle {
                    handle
                        .bind_root_management(management.clone())
                        .await
                        .map_err(nas_err_to_connect)?;
                }
                Self::stop_watchers(&mut act).await;
                let epoch_stop = self.process_stop.child_token();
                act.epoch_stop = Some(epoch_stop.clone());
                let count = live_adopted.len();
                for transfer in live_adopted {
                    self.spawn_transfer_watcher(
                        &mut act,
                        transfer,
                        my_epoch,
                        management.clone(),
                        epoch_stop.clone(),
                    )
                    .await;
                }
                Ok(count)
            }
            .await;

            let adopted_count = match resume_result {
                Ok(count) => count,
                Err(err) => {
                    self.rollback_failed_promote(&mut act, HostRole::Demoted)
                        .await;
                    return Err(err);
                }
            };

            self.health_state.is_active.store(true, Ordering::Release);
            {
                let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                st.role = HostRole::Active;
                st.drained_cleanly = false;
                st.adopted_transfers = adopted_count as u64;
            }
            drop(act);
            Ok(self.status_snapshot().await)
        })
    }

    fn transfer_status(&self) -> HostRolloutFuture<'_, TransferStatusReport> {
        Box::pin(async move {
            let transfers_dir = self.layout.root.join("transfers");
            let live = TransferRegistry::scan_live_async(transfers_dir)
                .await
                .map_err(|e| ConnectError::unavailable(format!("transfer scan failed: {e}")))?;
            let mut entries: BTreeMap<String, TransferStatusEntry> = live
                .into_iter()
                .map(|state| (state.transfer_id.clone(), TransferStatusEntry::from(state)))
                .collect();

            let sup_socket = self
                .worker_supervisor_socket
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(sock) = sup_socket
                && let Ok(mut client) = WorkerSupervisorClient::connect(&sock).await
                && let Ok(status) = client.status().await
            {
                for summary in status.transfers {
                    entries
                        .entry(summary.transfer_id.clone())
                        .or_insert_with(|| TransferStatusEntry {
                            transfer_id: summary.transfer_id,
                            command_id: summary.command_id,
                            plugin_id: String::new(),
                            artifact: String::new(),
                            executor: String::new(),
                            run_kind: String::new(),
                            worker_pid: summary.pid,
                            state: format!("{:?}", summary.state).to_ascii_lowercase(),
                            bytes_received: 0,
                            staged_bytes: 0,
                            expected_bytes: None,
                            owner_epoch: self.attribution.writer_epoch.load(Ordering::Acquire),
                            updated_at_ms: 0,
                        });
                }
            }

            let transfers: Vec<TransferStatusEntry> = entries.into_values().collect();
            Ok(TransferStatusReport {
                healthy: true,
                active_transfers: transfers.len() as u64,
                transfers,
            })
        })
    }

    fn switch_worker_supervisor(
        &self,
        socket: PathBuf,
    ) -> HostRolloutFuture<'_, WorkerSupervisorSwitchResult> {
        Box::pin(async move {
            let mut client = WorkerSupervisorClient::connect(&socket)
                .await
                .map_err(|e| {
                    ConnectError::unavailable(format!(
                        "cannot connect to target worker supervisor {}: {e}",
                        socket.display()
                    ))
                })?;
            let status = client.status().await.map_err(|e| {
                ConnectError::failed_precondition(format!(
                    "target worker supervisor status probe failed: {e}"
                ))
            })?;
            if !status.healthy || status.draining {
                return Err(ConnectError::failed_precondition(
                    "target worker supervisor is unhealthy or draining",
                ));
            }
            drop(client);

            let previous = {
                let mut guard = self
                    .worker_supervisor_socket
                    .write()
                    .unwrap_or_else(|e| e.into_inner());
                guard.replace(socket.clone())
            };
            if let Some(old_sock) = previous
                && old_sock != socket
                && let Ok(mut old_client) = WorkerSupervisorClient::connect(&old_sock).await
            {
                let _ = old_client.begin_drain().await;
            }
            Ok(WorkerSupervisorSwitchResult {
                socket: socket.to_string_lossy().into_owned(),
                switched: true,
            })
        })
    }
}

fn parse_adopted_run_kind(value: &str) -> Option<AdoptedRunKind> {
    match value {
        "ordinary" => Some(AdoptedRunKind::Ordinary),
        "history" => Some(AdoptedRunKind::History),
        "exclusive" => Some(AdoptedRunKind::Exclusive),
        _ => None,
    }
}

fn host_err_to_connect(error: trove_host::Error) -> ConnectError {
    ConnectError::failed_precondition(format!("host activation error: {error}"))
}

fn nas_err_to_connect(error: Error) -> ConnectError {
    match error {
        Error::Connect(connect) => (*connect).clone(),
        Error::Management(mgmt) => ConnectError::new(mgmt.code(), mgmt.to_string()),
        other => ConnectError::failed_precondition(other.to_string()),
    }
}
