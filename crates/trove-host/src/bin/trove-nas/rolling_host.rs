//! Whole-host rolling upgrade lifecycle controller for `trove-nas`.
//!
//! Coordinates read-only standby warmup, strict single-writer handoff (`host.lock` +
//! PostgreSQL `weft_metadata.writer_epoch` + CAS `<cas_root>/writer.epoch`),
//! surviving detached `TransferWorker` execution/adoption/durable publication,
//! crash/reboot self-promotion via `committed-slot.json`, and clean demote/resume.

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
use connectrpc::{ConnectError, ErrorCode};
use futures::future::BoxFuture;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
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
        HostEpochReport, HostRolloutController, HostRolloutFuture, HostStatus, TransferStatusEntry,
        TransferStatusReport, WorkerSupervisorSwitchResult, compute_current_exe_build_digest,
        verify_sealed_releases_readonly,
    },
    remote_remux::{RemoteRemux, TrustedVideoTools},
    rolling::{
        TransferClient, TransferError, TransferOperation, TransferPhase, TransferPluginEndpoint,
        TransferRegistry, TransferSpec, TransferState, TransferWorker, WorkerSupervisorClient,
    },
};
use trove_management::{
    AdoptedRunKind, DetachedTransferExecutor, DetachedTransferOutcome, DetachedTransferRequest,
    Management, ManagementStore,
};
use weft_core::{
    files::{FileError, FileStore, FileWriterFence},
    items::ItemFile,
    managed_files::ManagedFiles,
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{
    IngestRuntime,
    jobs::{
        DiscoveryPage, FailureKind, HandoffClaimExpectation, IncrementalDiscovery, JobClaim,
        JobError, JobFailure, JobKey, JobLeaseProof, JobState, JobStore, SourceTarget,
        TransferCheckpoint, publish_job_placement, publish_job_target, publish_sealed_job_targets,
    },
};
use weft_plugin_host::{Host, SharedCapacityLedger};
use weft_storage::{Store, StoreError, WriterFence};

const DEFAULT_SHARED_CAPACITY_LIMIT: usize = 64;
const ADOPTION_POLL_INTERVAL: Duration = Duration::from_millis(200);
const SETTLEMENT_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const DEFAULT_LEASE_HEARTBEAT_DIVISOR: u64 = 3;
const COMMITTED_SLOT_FILE: &str = "committed-slot.json";
const WORKER_BINARY_ENV: &str = "TROVE_NAS_WORKER_BINARY";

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
    last_observed_pg_epoch: u64,
    last_observed_pg_holder_id: String,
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

#[derive(serde::Deserialize)]
struct CommittedSlotFile {
    active_slot: String,
}

/// Check `<slots_dir>/committed-slot.json` and probe `<data_root>/host.lock` to determine
/// whether a `--standby` slot should automatically self-promote after a host crash/reboot.
pub(super) async fn should_self_promote_from_committed_slot(
    slots_dir: &Path,
    slot: &str,
    data_root: &Path,
) -> Result<bool> {
    let committed_path = slots_dir.join(COMMITTED_SLOT_FILE);
    let slot_owned = slot.to_owned();
    let root_owned = data_root.to_path_buf();
    tokio::task::spawn_blocking(move || -> Result<bool> {
        let meta = match fs::symlink_metadata(&committed_path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(err) => return Err(Error::io("inspect committed-slot.json", err)),
        };
        if !meta.is_file() || meta.file_type().is_symlink() {
            return Ok(false);
        }
        let bytes = fs::read(&committed_path)
            .map_err(|err| Error::io("read committed-slot.json", err))?;
        let Ok(committed) = serde_json::from_slice::<CommittedSlotFile>(&bytes) else {
            return Ok(false);
        };
        if committed.active_slot != slot_owned {
            return Ok(false);
        }
        let held = weft_host::RootLease::try_probe_exclusive_held(&root_owned)
            .map_err(|err| Error::io("probe host.lock during reboot recovery", err))?;
        Ok(!held)
    })
    .await?
}

/// Owned rolling controller coordinating standby warmup, atomic promote,
/// handoff prepare, demote, resume, and detached transfer execution/adoption.
pub(super) struct RollingController {
    self_weak: std::sync::OnceLock<std::sync::Weak<Self>>,
    slot: String,
    instance_id: String,
    build_digest: String,
    worker_binary: PathBuf,
    shared_capacity_limit: usize,
    config: Config,
    layout: Arc<Layout>,
    logging: Arc<Logging>,
    platform: Arc<Store>,
    owner: Arc<Owner>,
    file_store: FileStore,
    ingest: Arc<IngestRuntime>,
    preview: Option<Arc<ImagePreview>>,
    remux: Option<Arc<RemoteRemux>>,
    account_private: weft_account_private::Authorizer,
    management_authorizer: Option<trove_management::rpc::Authorizer>,
    account_pull_issuer: Option<issuer::Endpoint>,
    shared_management: Arc<RwLock<Arc<Management>>>,
    plugin_endpoints: RwLock<BTreeMap<(String, String), TransferPluginEndpoint>>,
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

/// RAII guard acquired immediately after taking `<data_root>/host.lock` during promotion
/// or resume. Unless explicitly committed via [`Self::commit`], dropping releases
/// `host.lock`, resets PG/CAS/Owner fences to `ReadOnly`, and restores `prev_role` so
/// neither early `?` errors nor future cancellation can ever leak exclusive ownership.
struct PromoteGuard {
    controller: Arc<RollingController>,
    prev_role: HostRole,
    committed: bool,
}

impl PromoteGuard {
    fn new(controller: Arc<RollingController>, prev_role: HostRole) -> Self {
        Self {
            controller,
            prev_role,
            committed: false,
        }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

/// Run `IngestRuntime::deactivate_writer` on a blocking thread via the current
/// Tokio handle so the future's `!Send` internal mutex-guard drop-flag does not
/// infect `Send` `BoxFuture` / `tokio::spawn` call sites.
async fn deactivate_ingest_writer(ingest: Arc<IngestRuntime>) -> weft_ingest::Result<()> {
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || handle.block_on(ingest.deactivate_writer()))
        .await
        .map_err(|_| weft_ingest::Error::Closed)?
}

impl Drop for PromoteGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        // Synchronously fence platform & CAS and release host.lock immediately so
        // cancellation or early `?` returns never leak the exclusive file lock.
        self.controller.platform.set_writer_fence(WriterFence::ReadOnly);
        self.controller
            .file_store
            .set_writer_fence(FileWriterFence::ReadOnly);
        let _ = self.controller.layout.release_exclusive();
        self.controller
            .health_state
            .is_active
            .store(false, Ordering::Release);
        self.controller
            .health_state
            .standby_ready
            .store(self.prev_role == HostRole::Standby, Ordering::Release);
        {
            let mut st = self
                .controller
                .role_state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            st.role = self.prev_role;
            st.standby_ready = self.prev_role == HostRole::Standby;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let controller = self.controller.clone();
            handle.spawn(async move {
                controller.fence_all_readonly().await;
                let _ = deactivate_ingest_writer(controller.ingest.clone()).await;
                if let Ok(mut act) = controller.activation.try_lock() {
                    RollingController::stop_watchers(&mut act).await;
                    if let Some(th) = &act.transport_handle {
                        th.unbind_root_management().await;
                    }
                }
            });
        }
    }
}

impl RollingController {
    /// Open a NAS host in rolling mode. Always warms up strictly read-only first;
    /// callers self-promote separately when `options.standby == false` or on reboot recovery.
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
        let worker_binary = resolve_worker_binary()?;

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
        let mut initial_endpoints = BTreeMap::new();
        let pending_manifest = if let Some(path) = config.plugins_file.clone() {
            let versions_file = layout.root.join("plugin-versions.json");
            let (path, manifest) = tokio::task::spawn_blocking(move || {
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
            .await??;
            for (plugin_id, artifact, endpoint) in manifest.transfer_endpoints() {
                initial_endpoints.insert((plugin_id, artifact), endpoint);
            }
            Some((path, manifest))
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
        let (initial_pg_epoch, initial_pg_holder) =
            platform.writer_epoch().await.unwrap_or((0, String::new()));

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
            worker_binary,
            shared_capacity_limit: ledger_limit,
            config: config.clone(),
            layout: layout.clone(),
            logging: logging.clone(),
            platform: platform.clone(),
            owner: owner.clone(),
            file_store: file_store.clone(),
            ingest: ingest.clone(),
            preview: preview.clone(),
            remux: remux.clone(),
            account_private: control_authorizer,
            management_authorizer: lan.management_authorizer,
            account_pull_issuer: lan.account_pull_issuer,
            shared_management: shared_management.clone(),
            plugin_endpoints: RwLock::new(initial_endpoints),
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
                last_observed_pg_epoch: u64::try_from(initial_pg_epoch).unwrap_or(0),
                last_observed_pg_holder_id: initial_pg_holder,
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
        // Wire DetachedTransferExecutor (P1 #13) so Management routes eligible rolling
        // downloads & subscriptions through WorkerSupervisor / TransferWorker.
        standby_management.set_detached_transfer_executor(controller.clone());

        let (transport, transport_handle) = Transport::start_rolling(
            &layout,
            owner.clone(),
            shared_management.clone(),
            &logging,
            RollingTransportConfig {
                slot: options.slot,
                slots_dir: options.slots_dir,
                library_token: lan.library_token,
                file_http_signing_key: lan.file_http_signing_key,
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

    /// Query authoritative `(writer_epoch, writer_holder_id)` directly from PostgreSQL
    /// `weft_metadata` and refresh our cached observation.
    pub(super) async fn authoritative_pg_epoch(
        &self,
    ) -> std::result::Result<(u64, String), ConnectError> {
        let (epoch, holder) = self.platform.writer_epoch().await.map_err(|e| {
            ConnectError::unavailable(format!("failed to read PostgreSQL writer epoch: {e}"))
        })?;
        let epoch_u64 = u64::try_from(epoch).unwrap_or(0);
        {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.last_observed_pg_epoch = epoch_u64;
            st.last_observed_pg_holder_id = holder.clone();
        }
        Ok((epoch_u64, holder))
    }

    /// Snapshot current host rolling status including live PostgreSQL epoch/holder.
    pub(super) async fn status_snapshot(&self) -> HostStatus {
        let transfers_dir = self.layout.root.join("transfers");
        let active_transfers = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .map(|list| list.len() as u64)
            .unwrap_or(0);
        if let Ok((pg_epoch, pg_holder)) = self.platform.writer_epoch().await {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.last_observed_pg_epoch = u64::try_from(pg_epoch).unwrap_or(0);
            st.last_observed_pg_holder_id = pg_holder;
        }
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
            db_writer_epoch: st.last_observed_pg_epoch,
            db_writer_holder_id: st.last_observed_pg_holder_id.clone(),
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

        let socket_path = self.spawn_worker_process(&spec).await?;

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

    async fn spawn_worker_process(&self, spec: &TransferSpec) -> Result<PathBuf> {
        let supervisor_socket = self
            .worker_supervisor_socket
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(sup_sock) = supervisor_socket {
            let mut client = WorkerSupervisorClient::connect(&sup_sock)
                .await
                .map_err(|e| Error::Connect(Arc::new(ConnectError::unavailable(e.to_string()))))?;
            let spawned = client
                .spawn_transfer(spec.clone())
                .await
                .map_err(|e| {
                    Error::Connect(Arc::new(ConnectError::failed_precondition(e.to_string())))
                })?;
            Ok(spawned.socket_path)
        } else {
            TransferWorker::spawn_detached(spec)
                .map_err(|e| Error::Connect(Arc::new(ConnectError::unavailable(e.to_string()))))?;
            Ok(spec.socket_path())
        }
    }

    async fn resolve_plugin_endpoint(
        &self,
        plugin_id: &str,
        artifact: &str,
    ) -> std::result::Result<TransferPluginEndpoint, trove_management::Error> {
        let key = (plugin_id.to_owned(), artifact.to_owned());
        if let Some(endpoint) = self
            .plugin_endpoints
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            .cloned()
        {
            return Ok(endpoint);
        }

        // Dynamic fallback: inspect `plugin-versions.json` for runtime-activated releases.
        let Some(plugins_file) = self.config.plugins_file.clone() else {
            return Err(trove_management::Error::NotFound);
        };
        let versions_file = self.layout.root.join("plugin-versions.json");
        let target_plugin = plugin_id.to_owned();
        let target_artifact = artifact.to_owned();
        let loaded = tokio::task::spawn_blocking(move || {
            #[derive(serde::Deserialize)]
            struct Entry {
                plugin_id: String,
                artifact: String,
                release: String,
            }
            #[derive(serde::Deserialize)]
            struct Index {
                #[serde(default)]
                entries: Vec<Entry>,
            }
            let bytes = fs::read(&versions_file).ok()?;
            let index: Index = serde_json::from_slice(&bytes).ok()?;
            let entry = index
                .entries
                .into_iter()
                .find(|e| e.plugin_id == target_plugin && e.artifact == target_artifact)?;
            if entry.release.is_empty() {
                return None;
            }
            trove_host::startup_plugins::load_nas_release_transfer_endpoint(
                &plugins_file,
                &entry.release,
            )
            .ok()
        })
        .await
        .map_err(|_| trove_management::Error::Invalid("plugin endpoint resolver failed"))?;

        if let Some((pid, art, endpoint)) = loaded {
            self.plugin_endpoints
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert((pid, art), endpoint.clone());
            return Ok(endpoint);
        }
        Err(trove_management::Error::NotFound)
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
        let _ = deactivate_ingest_writer(self.ingest.clone()).await;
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

    pub(super) async fn promote_internal(
        self: &Arc<Self>,
        expected_prev_epoch: Option<u64>,
        previous_holder_id: Option<String>,
    ) -> std::result::Result<HostStatus, ConnectError> {
        let _guard = self.lifecycle.lock().await;
        let prev_role = {
            let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.role == HostRole::Active {
                return Err(ConnectError::failed_precondition("host is already active"));
            }
            st.role
        };

        // P1 #10: Validate epoch bounds & previous_holder_id BEFORE acquiring host.lock!
        let expected_i64 = expected_prev_epoch
            .map(|e| {
                i64::try_from(e)
                    .map_err(|_| ConnectError::invalid_argument("expected_prev_epoch overflow"))
            })
            .transpose()?;
        if let Some(holder) = previous_holder_id.as_deref() {
            if holder.len() > 256 || holder.chars().any(char::is_control) {
                return Err(ConnectError::invalid_argument(
                    "previous_holder_id contains invalid characters",
                ));
            }
            if holder.is_empty() && expected_i64.is_some_and(|e| e > 0) {
                return Err(ConnectError::invalid_argument(
                    "previous_holder_id must be non-empty when expected_prev_epoch > 0",
                ));
            }
        }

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

        // P1 #10: RAII guard ensures host.lock + fences are ALWAYS released/reset on any
        // early `?` error or future cancellation unless `promote_guard.commit()` runs!
        let mut promote_guard = PromoteGuard::new(self.clone(), prev_role);

        // Step 2: Atomically advance PostgreSQL writer epoch verifying BOTH expected_prev_epoch
        // AND previous_holder_id in PG (P1 #11)!
        let new_epoch = match self
            .platform
            .promote_writer_epoch_from(
                expected_i64,
                previous_holder_id.as_deref(),
                &self.instance_id,
            )
            .await
        {
            Ok(epoch) => epoch as u64,
            Err(StoreError::Fenced) => {
                return Err(ConnectError::failed_precondition(
                    "PostgreSQL writer epoch or previous holder fenced",
                ));
            }
            Err(error) => {
                return Err(ConnectError::unavailable(format!(
                    "PostgreSQL writer epoch promotion failed: {error}"
                )));
            }
        };

        // P1 #8: Record the committed PG epoch & holder IMMEDIATELY so even if any later
        // step fails, `host-epoch` and `host-status` report the authoritative PG state!
        {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.last_observed_pg_epoch = new_epoch;
            st.last_observed_pg_holder_id = self.instance_id.clone();
        }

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

                let active_management = self.current_management();
                if let Some(routes) = active_routes {
                    active_management
                        .attach_routes(routes)
                        .map_err(|e| ConnectError::new(e.code(), format!("attach_routes failed: {e}")))?;
                }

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
                }

                act.ever_activated = true;
            }

            // Step 6: Scan and attach surviving detached TransferWorkers at `new_epoch`.
            let (protected_stages, adopted_job_keys, adopted_commands, live_adopted) =
                self.scan_and_attach_transfers(new_epoch).await?;

            // Step 7: Activate IngestRuntime and Management under `new_epoch`.
            self.ingest
                .activate_writer(&protected_stages, &adopted_job_keys)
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
        promote_guard.commit();
        let _ = self.promoted_tx.send(true);
        drop(act);
        Ok(self.status_snapshot().await)
    }

    async fn scan_and_attach_transfers(
        &self,
        writer_epoch: u64,
    ) -> std::result::Result<
        (
            BTreeSet<String>,
            BTreeSet<JobKey>,
            BTreeSet<String>,
            Vec<TransferState>,
        ),
        ConnectError,
    > {
        let transfers_dir = self.layout.root.join("transfers");
        let live = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .map_err(|e| ConnectError::unavailable(format!("transfer scan failed: {e}")))?;

        let mut protected_stages = BTreeSet::new();
        let mut adopted_job_keys = BTreeSet::new();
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
                        adopted_job_keys.insert(JobKey {
                            namespace: state.namespace.clone(),
                            command_id: state.command_id.clone(),
                        });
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
        Ok((
            protected_stages,
            adopted_job_keys,
            adopted_commands,
            attached_list,
        ))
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
            namespace: transfer.namespace.clone(),
            command_id: transfer.command_id.clone(),
        };

        // Adopt the running PG job lease using the exact recorded HandoffClaimExpectation,
        // and immediately persist the rotated (worker_id, claim_token) onto the worker so
        // any subsequent chained handoff (B -> C / rollback) also has the exact lease token.
        let initial_claim = if !transfer.claim_worker_id.is_empty() {
            let expectation = HandoffClaimExpectation {
                attempt: transfer.attempt,
                worker_id: transfer.claim_worker_id.clone(),
                claim_token: transfer.claim_token.clone(),
            };
            match self
                .ingest
                .jobs()
                .adopt_lease_for_handoff(&job_key, &expectation, &self.instance_id, u64::from(lease_ms))
                .await
            {
                Ok(claim) => {
                    if let Ok(mut conn) = TransferClient::connect(&transfer.socket_path).await {
                        let _ = conn
                            .update_lease(
                                writer_epoch,
                                &self.instance_id,
                                &claim.lease_proof().token,
                            )
                            .await;
                    }
                    Some(claim)
                }
                Err(_) => None,
            }
        } else {
            None
        };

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

        let ctx = SettlementContext {
            platform: self.platform.clone(),
            ingest: self.ingest.clone(),
            owner: self.owner.clone(),
            instance_id: self.instance_id.clone(),
            lease_ms,
        };
        let watched_transfers = act.watched_transfers.clone();
        let dispatch = self.logging.dispatch();
        let transfer_id = transfer.transfer_id.clone();
        let command_id = transfer.command_id.clone();
        let socket_path = transfer.socket_path.clone();

        act.watchers.spawn(
            async move {
                let mut claim = initial_claim;
                let _account_guard = account_guard;
                let heartbeat_interval = Duration::from_millis(
                    (u64::from(lease_ms) / DEFAULT_LEASE_HEARTBEAT_DIVISOR).max(1_000),
                );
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
                        match ctx.ingest.jobs().heartbeat(current_claim, lease_ms).await {
                            Ok(_) => last_heartbeat = Instant::now(),
                            Err(JobError::Fenced) => break,
                            Err(_) => claim = None,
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
                            // P0 #1: NEVER acknowledge the TransferWorker unless target, CAS,
                            // checkpoint, and job completion durably succeed (or a verified
                            // already-completed receipt exists for this exact command_id).
                            match publish_and_settle_transfer(
                                &ctx,
                                &state,
                                &mut claim,
                                client.as_mut(),
                                writer_epoch,
                            )
                            .await
                            {
                                Ok(()) => {
                                    settled = true;
                                    break;
                                }
                                Err(SettlementError::Fenced) => {
                                    // Higher-epoch host owns this transfer now; stop without acking.
                                    break;
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        target: "trove::nas::rolling",
                                        transfer_id = %transfer_id,
                                        command_id = %command_id,
                                        error = %err,
                                        "detached transfer settlement failed; preserving worker and staged data without acknowledgement"
                                    );
                                    tokio::select! {
                                        biased;
                                        _ = epoch_stop.cancelled() => break,
                                        _ = tokio::time::sleep(SETTLEMENT_RETRY_INTERVAL) => {}
                                    }
                                }
                            }
                        }
                        TransferPhase::Failed => {
                            if let Some(current_claim) = claim.as_ref() {
                                let _ = ctx
                                    .ingest
                                    .jobs()
                                    .fail(
                                        current_claim,
                                        JobFailure {
                                            kind: FailureKind::Provider,
                                            operation: "detached_transfer".into(),
                                            detail: state.error.unwrap_or_else(|| {
                                                "detached transfer failed".into()
                                            }),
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

    /// Restore Active ownership after an intermediate error inside `handoff_prepare` (P1 #12).
    async fn unwind_failed_handoff_prepare(&self, my_epoch: u64, management: &Arc<Management>) {
        let fence = WriterFence::Active {
            epoch: my_epoch as i64,
            holder_id: self.instance_id.clone(),
        };
        self.platform.set_writer_fence(fence.clone());
        let _ = self
            .owner
            .storage(move |store| {
                Box::pin(async move {
                    store.set_writer_fence(fence);
                    Ok(())
                })
            })
            .await;
        self.file_store.set_writer_fence(FileWriterFence::Active {
            epoch: my_epoch,
            holder_id: self.instance_id.clone(),
        });

        let mut act = self.activation.lock().await;
        let (protected_stages, adopted_job_keys, live_adopted) =
            match self.scan_and_attach_transfers(my_epoch).await {
                Ok((stages, keys, _, live)) => (stages, keys, live),
                Err(_) => (BTreeSet::new(), BTreeSet::new(), Vec::new()),
            };
        let _ = self
            .ingest
            .activate_writer(&protected_stages, &adopted_job_keys)
            .await;
        let _ = management.resume_from_handoff(&self.config.workspace_id).await;
        if let Some(handle) = &act.transport_handle {
            let _ = handle.bind_root_management(management.clone()).await;
        }
        Self::stop_watchers(&mut act).await;
        let epoch_stop = self.process_stop.child_token();
        act.epoch_stop = Some(epoch_stop.clone());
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
        self.health_state.is_active.store(true, Ordering::Release);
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

impl DetachedTransferExecutor for RollingController {
    fn run_detached(
        &self,
        req: DetachedTransferRequest,
    ) -> BoxFuture<'_, trove_management::Result<DetachedTransferOutcome>> {
        Box::pin(async move {
            let management = self.current_management();
            let epoch_token = management.owner_epoch_token();
            if epoch_token.is_cancelled() || self.process_stop.is_cancelled() {
                return Ok(DetachedTransferOutcome::HandedOff);
            }

            let (role, current_epoch) = {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                (st.role, st.writer_epoch)
            };
            if role != HostRole::Active || current_epoch == 0 || !self.layout.holds_exclusive() {
                return Err(trove_management::Error::Fenced);
            }

            let endpoint = self
                .resolve_plugin_endpoint(&req.plugin_id, &req.artifact)
                .await?;

            let job_key = JobKey {
                namespace: req.namespace.clone(),
                command_id: req.command_id.clone(),
            };
            let attempt_u64 = u64::try_from(req.attempt)
                .map_err(|_| trove_management::Error::Invalid("negative transfer attempt"))?;
            let mut claim = Some(
                self.ingest
                    .jobs()
                    .bind_lease(&JobLeaseProof {
                        key: job_key.clone(),
                        attempt: attempt_u64,
                        token: req.claim_token.clone(),
                    })
                    .await
                    .map_err(|e| match e {
                        JobError::Fenced => trove_management::Error::Fenced,
                        other => trove_management::Error::Ingest(weft_ingest::Error::Job(other)),
                    })?,
            );

            let (checkpoint_b64, backfill_through_b64, initial_discovery) = match claim
                .as_ref()
                .expect("bound claim")
                .snapshot()
                .request
                .incremental
                .as_ref()
            {
                Some(IncrementalDiscovery::Backfill { after, through }) => (
                    Some(encode_base64(after)),
                    Some(encode_base64(through)),
                    false,
                ),
                Some(IncrementalDiscovery::Checkpoint(cp)) => {
                    (Some(encode_base64(cp)), None, false)
                }
                Some(IncrementalDiscovery::Initial) => (None, None, true),
                None => match req.checkpoint.as_deref() {
                    Some(cp) if !cp.is_empty() => (Some(encode_base64(cp)), None, false),
                    _ => (None, None, false),
                },
            };

            let transfer_id = format!("xfer-{}", uuid::Uuid::now_v7());
            let call_timeout_ms =
                u64::try_from(self.config.ingest().call_timeout.as_millis()).unwrap_or(600_000);
            let spec = TransferSpec {
                transfer_id: transfer_id.clone(),
                namespace: req.namespace.clone(),
                command_id: req.command_id.clone(),
                attempt: req.attempt,
                claim_worker_id: req.worker_id.clone(),
                claim_token: Some(req.claim_token.clone()),
                plugin_id: req.plugin_id.clone(),
                artifact: req.artifact.clone(),
                executor: req.executor.clone(),
                account_id: req.account_id.clone(),
                subscription_item_id: req.subscription_item_id.clone(),
                run_kind: req.run_kind.clone(),
                data_root: self.layout.root.clone(),
                cas_root: self.layout.root.join("cas"),
                capacity_ledger_dir: Some(self.layout.root.clone()),
                capacity_limit: self.shared_capacity_limit,
                slot_count: 1,
                worker_binary: self.worker_binary.clone(),
                plugin: endpoint,
                operation: TransferOperation::Discover {
                    target: req.source.clone(),
                    context_b64: (!req.context_json.is_empty())
                        .then(|| encode_base64(req.context_json.as_bytes())),
                    checkpoint_b64,
                    backfill_through_b64,
                    initial_discovery,
                    page_size: 64,
                    describe_only: false,
                    read_discovered_file: true,
                },
                owner_epoch: current_epoch,
                call_timeout_ms: call_timeout_ms.max(1_000),
                startup_timeout_ms: 15_000,
                shutdown_timeout_ms: 5_000,
                detach_session: true,
            };

            let manifest_path = spec.manifest_path();
            let socket_path = self.spawn_worker_process(&spec).await.map_err(|e| match e {
                Error::Management(mgmt) => mgmt.as_ref().clone(),
                Error::Connect(conn) => {
                    trove_management::Error::Plugin(weft_plugin_host::Error::Rpc(conn))
                }
                other => trove_management::Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(
                    ConnectError::unavailable(other.to_string()),
                ))),
            })?;

            // Connect & attach to the detached worker, also checking for fast terminal
            // failure persisted to `<transfer_id>.json` (e.g. immediate 429 Retry-After).
            let startup_deadline = Instant::now() + Duration::from_millis(spec.startup_timeout_ms);
            let mut client = loop {
                if epoch_token.is_cancelled() || self.process_stop.is_cancelled() {
                    return Ok(DetachedTransferOutcome::HandedOff);
                }
                match TransferClient::connect(&socket_path).await {
                    Ok(mut conn) => match conn.attach(&self.instance_id, current_epoch).await {
                        Ok(_) => break conn,
                        Err(TransferError::Fenced { .. }) => {
                            return if epoch_token.is_cancelled() {
                                Ok(DetachedTransferOutcome::HandedOff)
                            } else {
                                Err(trove_management::Error::Fenced)
                            };
                        }
                        Err(_) => {
                            if let Some(outcome) =
                                check_terminal_manifest(&manifest_path)?
                            {
                                return Ok(outcome);
                            }
                            if Instant::now() >= startup_deadline {
                                return Err(trove_management::Error::Plugin(
                                    weft_plugin_host::Error::Rpc(Arc::new(
                                        ConnectError::unavailable(
                                            "detached transfer worker closed before attach",
                                        ),
                                    )),
                                ));
                            }
                        }
                    },
                    Err(_) => {
                        if let Some(outcome) = check_terminal_manifest(&manifest_path)? {
                            return Ok(outcome);
                        }
                        if Instant::now() >= startup_deadline {
                            return Err(trove_management::Error::Plugin(
                                weft_plugin_host::Error::Rpc(Arc::new(ConnectError::unavailable(
                                    "detached transfer worker failed to bind control socket",
                                ))),
                            ));
                        }
                    }
                }
                tokio::select! {
                    biased;
                    _ = epoch_token.cancelled() => return Ok(DetachedTransferOutcome::HandedOff),
                    _ = self.process_stop.cancelled() => return Ok(DetachedTransferOutcome::HandedOff),
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
            };

            let lease_ms = self.config.ingest().lease_ms;
            let heartbeat_interval = Duration::from_millis(
                (u64::from(lease_ms) / DEFAULT_LEASE_HEARTBEAT_DIVISOR).max(1_000),
            );
            let mut last_heartbeat = Instant::now();
            let ctx = SettlementContext {
                platform: self.platform.clone(),
                ingest: self.ingest.clone(),
                owner: self.owner.clone(),
                instance_id: self.instance_id.clone(),
                lease_ms,
            };

            loop {
                if epoch_token.is_cancelled() || self.process_stop.is_cancelled() {
                    // Handoff/demote/shutdown: return HandedOff WITHOUT cancelling worker!
                    return Ok(DetachedTransferOutcome::HandedOff);
                }

                if let Some(current_claim) = claim.as_ref()
                    && last_heartbeat.elapsed() >= heartbeat_interval
                {
                    match self.ingest.jobs().heartbeat(current_claim, lease_ms).await {
                        Ok(_) => last_heartbeat = Instant::now(),
                        Err(JobError::Fenced) => {
                            return if epoch_token.is_cancelled() {
                                Ok(DetachedTransferOutcome::HandedOff)
                            } else {
                                Err(trove_management::Error::Fenced)
                            };
                        }
                        Err(JobError::LeaseLost) => {
                            return if epoch_token.is_cancelled() {
                                Ok(DetachedTransferOutcome::HandedOff)
                            } else {
                                Err(trove_management::Error::Ingest(
                                    weft_ingest::Error::Job(JobError::LeaseLost),
                                ))
                            };
                        }
                        Err(_) => {}
                    }
                }

                let state = match client.status().await {
                    Ok(state) => state,
                    Err(_) => {
                        if epoch_token.is_cancelled() || self.process_stop.is_cancelled() {
                            return Ok(DetachedTransferOutcome::HandedOff);
                        }
                        if let Some(outcome) = check_terminal_manifest(&manifest_path)? {
                            return Ok(outcome);
                        }
                        match TransferClient::connect(&socket_path).await {
                            Ok(conn) => {
                                client = conn;
                                continue;
                            }
                            Err(_) => {
                                if let Some(outcome) = check_terminal_manifest(&manifest_path)? {
                                    return Ok(outcome);
                                }
                                return Err(trove_management::Error::Ingest(
                                    weft_ingest::Error::ProviderLost,
                                ));
                            }
                        }
                    }
                };

                match state.state {
                    TransferPhase::Starting | TransferPhase::Running => {
                        tokio::select! {
                            biased;
                            _ = epoch_token.cancelled() => {
                                return Ok(DetachedTransferOutcome::HandedOff);
                            }
                            _ = self.process_stop.cancelled() => {
                                return Ok(DetachedTransferOutcome::HandedOff);
                            }
                            _ = tokio::time::sleep(ADOPTION_POLL_INTERVAL) => {}
                        }
                    }
                    TransferPhase::ReadyToPublish => {
                        match publish_and_settle_transfer(
                            &ctx,
                            &state,
                            &mut claim,
                            Some(&mut client),
                            current_epoch,
                        )
                        .await
                        {
                            Ok(()) => return Ok(DetachedTransferOutcome::Completed),
                            Err(SettlementError::Fenced) => {
                                return if epoch_token.is_cancelled() {
                                    Ok(DetachedTransferOutcome::HandedOff)
                                } else {
                                    Err(trove_management::Error::Fenced)
                                };
                            }
                            Err(err) => {
                                return Err(trove_management::Error::Plugin(
                                    weft_plugin_host::Error::Rpc(Arc::new(
                                        ConnectError::unavailable(err.to_string()),
                                    )),
                                ));
                            }
                        }
                    }
                    TransferPhase::Failed => {
                        let _ = fs::remove_file(&manifest_path);
                        return Err(reconstruct_transfer_failure(&state));
                    }
                    TransferPhase::Cancelled => {
                        let _ = fs::remove_file(&manifest_path);
                        return Err(trove_management::Error::Plugin(
                            weft_plugin_host::Error::Rpc(Arc::new(ConnectError::new(
                                ErrorCode::Canceled,
                                "detached transfer cancelled",
                            ))),
                        ));
                    }
                    TransferPhase::Acknowledged => {
                        return Ok(DetachedTransferOutcome::Completed);
                    }
                }
            }
        })
    }
}

struct SettlementContext {
    platform: Arc<Store>,
    ingest: Arc<IngestRuntime>,
    owner: Arc<Owner>,
    instance_id: String,
    lease_ms: u32,
}

#[derive(Debug, thiserror::Error)]
enum SettlementError {
    #[error("writer fenced during settlement")]
    Fenced,
    #[error("detached transfer missing job lease claim: {0}")]
    Lease(String),
    #[error("staged file missing or unreadable: {0}")]
    MissingStage(String),
    #[error("CAS seal failed: {0}")]
    Seal(String),
    #[error("durable publication failed: {0}")]
    Publish(String),
}

/// P0 #1: Durably seal staged bytes into CAS, record & publish target metadata + Item/Edge
/// + checkpoint in PG, complete the job, notify storage, and ONLY AFTER ALL SUCCEED
/// acknowledge the detached `TransferWorker`.
///
/// On ANY error (missing claim, missing stage, lease lost, seal failure, DB error, fenced),
/// NEVER calls `ack_published` and NEVER calls `cancel`, preserving worker & staged bytes!
async fn publish_and_settle_transfer(
    ctx: &SettlementContext,
    state: &TransferState,
    claim_slot: &mut Option<JobClaim>,
    mut client: Option<&mut TransferClient>,
    writer_epoch: u64,
) -> std::result::Result<(), SettlementError> {
    let jobs = ctx.ingest.jobs();
    let job_key = JobKey {
        namespace: state.namespace.clone(),
        command_id: state.command_id.clone(),
    };

    // Step 1: Ensure we hold a valid PG JobClaim (or verify durable idempotent completion).
    if claim_slot.is_none() {
        if state.claim_worker_id.is_empty() {
            return Err(SettlementError::Lease(
                "transfer state has empty claim_worker_id".into(),
            ));
        }
        let expectation = HandoffClaimExpectation {
            attempt: state.attempt,
            worker_id: state.claim_worker_id.clone(),
            claim_token: state.claim_token.clone(),
        };
        match jobs
            .adopt_lease_for_handoff(
                &job_key,
                &expectation,
                &ctx.instance_id,
                u64::from(ctx.lease_ms),
            )
            .await
        {
            Ok(adopted) => {
                if let Some(conn) = client.as_deref_mut() {
                    let _ = conn
                        .update_lease(
                            writer_epoch,
                            &ctx.instance_id,
                            &adopted.lease_proof().token,
                        )
                        .await;
                }
                *claim_slot = Some(adopted);
            }
            Err(JobError::Fenced) => return Err(SettlementError::Fenced),
            Err(JobError::LeaseLost) => {
                // Verify whether this exact command_id is ALREADY durably Completed (idempotent receipt).
                match jobs.query(&job_key).await {
                    Ok(record) if record.state() == JobState::Completed => {
                        ctx.owner.notify_storage_changed().await.map_err(|e| {
                            if e.code == ErrorCode::FailedPrecondition {
                                SettlementError::Fenced
                            } else {
                                SettlementError::Publish(e.to_string())
                            }
                        })?;
                        if let Some(conn) = client.as_deref_mut() {
                            conn.ack_published(writer_epoch).await.map_err(|e| {
                                if e.is_fenced() {
                                    SettlementError::Fenced
                                } else {
                                    SettlementError::Publish(e.to_string())
                                }
                            })?;
                        }
                        return Ok(());
                    }
                    Ok(other) => {
                        return Err(SettlementError::Lease(format!(
                            "lease lost while job state is {:?}",
                            other.state()
                        )));
                    }
                    Err(JobError::Fenced) => return Err(SettlementError::Fenced),
                    Err(err) => return Err(SettlementError::Lease(err.to_string())),
                }
            }
            Err(err) => return Err(SettlementError::Lease(err.to_string())),
        }
    }

    let claim = claim_slot
        .as_ref()
        .ok_or_else(|| SettlementError::Lease("missing adopted job claim".into()))?;
    let request = &claim.snapshot().request;

    // Determine whether this transfer produced a staged file to seal & publish.
    let has_file = state.file_target.is_some()
        || state.staged_bytes > 0
        || state.sha256.is_some()
        || state.run_kind == "file";

    // Step 2: If a file was produced, verify stage_path exists and seal it into CAS
    // (single open FD, zero TOCTOU) while keeping the PG job lease alive!
    let sealed_file = if has_file {
        let expected_sha256 = state.sha256.as_deref().ok_or_else(|| {
            SettlementError::MissingStage("ready transfer is missing sha256 digest".into())
        })?;
        if !state.stage_path.is_file() {
            return Err(SettlementError::MissingStage(format!(
                "stage file missing at {}",
                state.stage_path.display()
            )));
        }
        let heartbeat_interval = Duration::from_millis(
            (u64::from(ctx.lease_ms) / DEFAULT_LEASE_HEARTBEAT_DIVISOR).max(1_000),
        );
        let seal_fut =
            ctx.ingest
                .seal_staged_file(&state.stage_path, state.staged_bytes, expected_sha256);
        tokio::pin!(seal_fut);
        let manifest = loop {
            tokio::select! {
                biased;
                res = &mut seal_fut => break res,
                _ = tokio::time::sleep(heartbeat_interval) => {
                    if let Err(JobError::Fenced) = jobs.heartbeat(claim, ctx.lease_ms).await {
                        return Err(SettlementError::Fenced);
                    }
                }
            }
        }
        .map_err(|err| match err {
            weft_ingest::Error::Fenced => SettlementError::Fenced,
            other => SettlementError::Seal(other.to_string()),
        })?;
        if manifest.size != state.staged_bytes {
            return Err(SettlementError::Seal(format!(
                "sealed manifest size {} != staged_bytes {}",
                manifest.size, state.staged_bytes
            )));
        }
        let file_source = build_file_source_target(state, request, manifest.size)?;
        Some((manifest, file_source))
    } else {
        None
    };

    // Step 3: Durably record root/page, prepare PublishIntent, mark sealed, and publish
    // Item/Edge + CAS object placement in PostgreSQL!
    let stage_name = sanitize_stage_name(&state.transfer_id);
    let existing_targets = jobs
        .targets(&job_key, "", 16)
        .await
        .map_err(map_job_publish_err)?;
    let existing_dir_root = existing_targets.iter().find(|t| t.source.directory);
    let use_directory_root = request.incremental.is_some()
        || state.root_target.is_some()
        || existing_dir_root.is_some();

    if use_directory_root {
        let root_snap = if let Some(existing) = existing_dir_root {
            existing.clone()
        } else {
            let dir_source = build_dir_source_target(state, request)?;
            jobs.record_root(claim, dir_source)
                .await
                .map_err(map_job_publish_err)?
        };
        if root_snap.item_id.is_none() {
            jobs.pin_publication(claim, &root_snap.key)
                .await
                .map_err(map_job_publish_err)?;
            jobs.prepare(claim, &root_snap.key, None)
                .await
                .map_err(map_job_publish_err)?;
            publish_job_target(&ctx.platform, claim, &root_snap.key)
                .await
                .map_err(map_job_publish_err)?;
        }
        if !root_snap.enumerated {
            let candidate_checkpoint = if request.incremental.is_some() {
                match state.checkpoint_b64.as_deref() {
                    Some(b64) if !b64.is_empty() => decode_base64(b64)
                        .map_err(|e| SettlementError::Publish(format!("bad checkpoint: {e}")))?,
                    _ => Vec::new(),
                }
            } else {
                Vec::new()
            };
            let targets_vec: Vec<SourceTarget> = sealed_file
                .as_ref()
                .map(|(_, src)| vec![src.clone()])
                .unwrap_or_default();
            jobs.record_page(
                claim,
                &root_snap.key,
                &[],
                DiscoveryPage {
                    next_cursor: &[],
                    targets: &targets_vec,
                    checkpoints: &[],
                    candidate_checkpoint: &candidate_checkpoint,
                    confirmed_skips: 0,
                    skip_counts: &[],
                },
            )
            .await
            .map_err(map_job_publish_err)?;
        }
        if let Some((manifest, file_source)) = sealed_file {
            let file_key = file_source.key();
            publish_one_file_target(
                ctx,
                claim,
                &job_key,
                &file_key,
                &stage_name,
                &manifest.hash,
                manifest.size,
            )
            .await?;
        }
    } else if let Some((manifest, file_source)) = sealed_file {
        let file_snap = jobs
            .record_root(claim, file_source)
            .await
            .map_err(map_job_publish_err)?;
        publish_one_file_target(
            ctx,
            claim,
            &job_key,
            &file_snap.key,
            &stage_name,
            &manifest.hash,
            manifest.size,
        )
        .await?;
    } else {
        return Err(SettlementError::Publish(
            "transfer had neither a directory root nor a staged file to publish".into(),
        ));
    }

    // Step 3b: Settle any additional target placements before completing the job.
    while let Some(placement) = jobs
        .next_placement(&job_key)
        .await
        .map_err(map_job_publish_err)?
    {
        publish_job_placement(
            &ctx.platform,
            claim,
            &placement.parent_item_id,
            &placement.target_key,
        )
        .await
        .map_err(map_job_publish_err)?;
    }

    // Step 4: Mark PG job Completed (verifies all targets published & dirs enumerated).
    jobs.complete(claim).await.map_err(map_job_publish_err)?;

    // Step 5: Notify Owner/Catalog observers before acknowledging the detached worker.
    ctx.owner.notify_storage_changed().await.map_err(|e| {
        if e.code == ErrorCode::FailedPrecondition {
            SettlementError::Fenced
        } else {
            SettlementError::Publish(e.to_string())
        }
    })?;

    // Step 6: ONLY AFTER durable publication + completion succeeded, acknowledge the worker!
    if let Some(conn) = client.as_deref_mut() {
        conn.ack_published(writer_epoch).await.map_err(|e| {
            if e.is_fenced() {
                SettlementError::Fenced
            } else {
                SettlementError::Publish(e.to_string())
            }
        })?;
    }
    Ok(())
}

async fn publish_one_file_target(
    ctx: &SettlementContext,
    claim: &JobClaim,
    job_key: &JobKey,
    file_key: &str,
    default_stage_name: &str,
    hash: &str,
    size: u64,
) -> std::result::Result<(), SettlementError> {
    let jobs = ctx.ingest.jobs();
    let snap = JobStore::target_connection(ctx.platform.connection(), job_key, file_key)
        .await
        .map_err(map_job_publish_err)?;
    if snap.item_id.is_some() {
        return Ok(());
    }
    jobs.pin_publication(claim, file_key)
        .await
        .map_err(map_job_publish_err)?;
    let pinned = JobStore::target_connection(ctx.platform.connection(), job_key, file_key)
        .await
        .map_err(map_job_publish_err)?;
    let stage = pinned
        .stage_name
        .clone()
        .unwrap_or_else(|| default_stage_name.to_owned());
    if pinned.stage_name.is_none() {
        jobs.start_staging(claim, file_key, &stage)
            .await
            .map_err(map_job_publish_err)?;
    }
    let item_file = ItemFile {
        hash: hash.to_owned(),
        size,
        media_type: "application/octet-stream".into(),
    };
    let prepared = if pinned.intent.is_none() {
        jobs.prepare_with_progress(
            claim,
            file_key,
            item_file,
            &[TransferCheckpoint {
                target: file_key.to_owned(),
                stage,
                bytes: size,
            }],
            ctx.lease_ms,
        )
        .await
        .map_err(map_job_publish_err)?
        .0
    } else {
        pinned
    };
    if !prepared.sealed {
        jobs.sealed(claim, file_key, hash, size)
            .await
            .map_err(map_job_publish_err)?;
    }
    publish_sealed_job_targets(&ctx.platform, claim, &[prepared])
        .await
        .map_err(map_job_publish_err)?;
    Ok(())
}

fn build_file_source_target(
    state: &TransferState,
    request: &weft_ingest::jobs::SubmitJob,
    size: u64,
) -> std::result::Result<SourceTarget, SettlementError> {
    if let Some(meta) = &state.file_target {
        let public_metadata = meta
            .public_metadata_bytes()
            .map_err(|e| SettlementError::Publish(format!("invalid file public_metadata: {e}")))?;
        let version = if meta.version.is_empty() {
            "v1".to_owned()
        } else {
            meta.version.clone()
        };
        let name = if meta.name.is_empty() {
            meta.id.clone()
        } else {
            meta.name.clone()
        };
        return Ok(SourceTarget {
            id: meta.id.clone(),
            name,
            directory: false,
            size: Some(size),
            version,
            public_metadata,
        });
    }
    let id = state
        .target_id
        .clone()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| request.source.clone());
    let name = if request.name.is_empty() {
        id.clone()
    } else {
        request.name.clone()
    };
    Ok(SourceTarget {
        id,
        name,
        directory: false,
        size: Some(size),
        version: "v1".into(),
        public_metadata: Vec::new(),
    })
}

fn build_dir_source_target(
    state: &TransferState,
    request: &weft_ingest::jobs::SubmitJob,
) -> std::result::Result<SourceTarget, SettlementError> {
    if let Some(meta) = &state.root_target {
        let public_metadata = meta
            .public_metadata_bytes()
            .map_err(|e| SettlementError::Publish(format!("invalid root public_metadata: {e}")))?;
        let name = if meta.name.is_empty() {
            meta.id.clone()
        } else {
            meta.name.clone()
        };
        return Ok(SourceTarget {
            id: meta.id.clone(),
            name,
            directory: true,
            size: None,
            version: meta.version.clone(),
            public_metadata,
        });
    }
    let id = if !request.source.is_empty() {
        request.source.clone()
    } else {
        format!("root-{}", state.command_id)
    };
    let name = if request.name.is_empty() {
        id.clone()
    } else {
        request.name.clone()
    };
    Ok(SourceTarget {
        id,
        name,
        directory: true,
        size: None,
        version: "v1".into(),
        public_metadata: Vec::new(),
    })
}

fn sanitize_stage_name(transfer_id: &str) -> String {
    let candidate = transfer_id.strip_prefix("xfer-").unwrap_or(transfer_id);
    if let Ok(parsed) = uuid::Uuid::parse_str(candidate) {
        return format!("{parsed}.part");
    }
    let hash = blake3::hash(transfer_id.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash.as_bytes()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let derived = uuid::Uuid::from_bytes(bytes);
    format!("{derived}.part")
}

fn map_job_publish_err(err: JobError) -> SettlementError {
    match err {
        JobError::Fenced => SettlementError::Fenced,
        JobError::LeaseLost => SettlementError::Lease("job lease lost during publication".into()),
        other => SettlementError::Publish(other.to_string()),
    }
}

fn check_terminal_manifest(
    manifest_path: &Path,
) -> trove_management::Result<Option<DetachedTransferOutcome>> {
    let Ok(bytes) = fs::read(manifest_path) else {
        return Ok(None);
    };
    let Ok(state) = serde_json::from_slice::<TransferState>(&bytes) else {
        return Ok(None);
    };
    match state.state {
        TransferPhase::Failed => {
            let _ = fs::remove_file(manifest_path);
            Err(reconstruct_transfer_failure(&state))
        }
        TransferPhase::Cancelled => {
            let _ = fs::remove_file(manifest_path);
            Err(trove_management::Error::Plugin(
                weft_plugin_host::Error::Rpc(Arc::new(ConnectError::new(
                    ErrorCode::Canceled,
                    "detached transfer cancelled",
                ))),
            ))
        }
        TransferPhase::Acknowledged => Ok(Some(DetachedTransferOutcome::Completed)),
        TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish => {
            Ok(None)
        }
    }
}

fn reconstruct_transfer_failure(state: &TransferState) -> trove_management::Error {
    let message = state
        .error
        .clone()
        .unwrap_or_else(|| "detached transfer failed".into());
    let code = state
        .error_code
        .as_deref()
        .map(parse_connect_error_code)
        .unwrap_or(ErrorCode::Unavailable);
    let mut rpc = ConnectError::new(code, message);
    if let Some(retry_after) = state.retry_after.as_deref()
        && let Ok(value) = retry_after.parse()
    {
        rpc.trailers_mut().append("retry-after", value);
    }
    for type_url in &state.error_details {
        rpc = rpc.with_detail(connectrpc::ErrorDetail {
            type_url: type_url.clone(),
            value: None,
            debug: None,
        });
    }
    trove_management::Error::Ingest(weft_ingest::Error::Provider(
        weft_plugin_host::Error::Rpc(Arc::new(rpc)),
    ))
}

fn parse_connect_error_code(code: &str) -> ErrorCode {
    match code {
        "canceled" => ErrorCode::Canceled,
        "unknown" => ErrorCode::Unknown,
        "invalid_argument" => ErrorCode::InvalidArgument,
        "deadline_exceeded" => ErrorCode::DeadlineExceeded,
        "not_found" => ErrorCode::NotFound,
        "already_exists" => ErrorCode::AlreadyExists,
        "permission_denied" => ErrorCode::PermissionDenied,
        "resource_exhausted" => ErrorCode::ResourceExhausted,
        "failed_precondition" => ErrorCode::FailedPrecondition,
        "aborted" => ErrorCode::Aborted,
        "out_of_range" => ErrorCode::OutOfRange,
        "unimplemented" => ErrorCode::Unimplemented,
        "internal" => ErrorCode::Internal,
        "unavailable" => ErrorCode::Unavailable,
        "data_loss" => ErrorCode::DataLoss,
        "unauthenticated" => ErrorCode::Unauthenticated,
        _ => ErrorCode::Unavailable,
    }
}

fn resolve_worker_binary() -> Result<PathBuf> {
    if let Some(env_bin) = std::env::var_os(WORKER_BINARY_ENV).filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(env_bin));
    }
    std::env::current_exe().map_err(|e| Error::io("resolve current executable", e))
}

impl HostRolloutController for RollingController {
    fn host_status(&self) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move { Ok(self.status_snapshot().await) })
    }

    fn host_epoch(&self) -> HostRolloutFuture<'_, HostEpochReport> {
        Box::pin(async move {
            let (writer_epoch, writer_holder_id) = self.authoritative_pg_epoch().await?;
            Ok(HostEpochReport {
                writer_epoch,
                writer_holder_id,
            })
        })
    }

    fn handoff_prepare(&self, timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            let my_epoch = {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                if st.role != HostRole::Active {
                    return Err(ConnectError::failed_precondition(
                        "host must be active for handoff prepare",
                    ));
                }
                st.writer_epoch
            };

            let management = self.current_management();
            let quiesce = management
                .prepare_handoff(timeout_ms)
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("prepare_handoff failed: {e}")))?;

            // P1 #12: If any intermediate step below fails after management paused/quiesced,
            // unwind cleanly so the old host is NEVER left stranded in Active with closed admission!
            let prepare_tail: std::result::Result<(), ConnectError> = async {
                {
                    let mut act = self.activation.lock().await;
                    Self::stop_watchers(&mut act).await;
                    if let Some(handle) = &act.transport_handle {
                        handle.unbind_root_management().await;
                    }
                }

                deactivate_ingest_writer(self.ingest.clone())
                    .await
                    .map_err(|e| {
                        ConnectError::failed_precondition(format!(
                            "ingest deactivate_writer failed: {e}"
                        ))
                    })?;

                self.fence_all_readonly().await;

                let layout = self.layout.clone();
                tokio::task::spawn_blocking(move || layout.release_exclusive())
                    .await
                    .map_err(|_| ConnectError::internal("root lock release worker failed"))?
                    .map_err(nas_err_to_connect)?;
                Ok(())
            }
            .await;

            if let Err(err) = prepare_tail {
                self.unwind_failed_handoff_prepare(my_epoch, &management)
                    .await;
                return Err(err);
            }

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
        previous_holder_id: String,
    ) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let this = self
                .self_weak
                .get()
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| ConnectError::failed_precondition("rolling controller closed"))?;
            this.promote_internal(Some(expected_prev_epoch), Some(previous_holder_id))
                .await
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
            deactivate_ingest_writer(self.ingest.clone())
                .await
                .map_err(|e| {
                    ConnectError::failed_precondition(format!(
                        "ingest deactivate_writer failed: {e}"
                    ))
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
            let this = self
                .self_weak
                .get()
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| ConnectError::failed_precondition("rolling controller closed"))?;

            // Confirm PG writer_epoch has not advanced before re-acquiring host.lock.
            let (pg_epoch, pg_holder) = self.authoritative_pg_epoch().await?;
            if pg_epoch != my_epoch || pg_holder != self.instance_id {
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

            let mut resume_guard = PromoteGuard::new(this, HostRole::Demoted);

            // Re-verify PG epoch under host.lock before re-enabling Active fences.
            let (pg_epoch_after, pg_holder_after) = self.authoritative_pg_epoch().await?;
            if pg_epoch_after != my_epoch || pg_holder_after != self.instance_id {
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
                .await?;
            self.file_store.set_writer_fence(FileWriterFence::Active {
                epoch: my_epoch,
                holder_id: self.instance_id.clone(),
            });

            let mut act = self.activation.lock().await;
            let resume_result: std::result::Result<usize, ConnectError> = async {
                let (protected_stages, adopted_job_keys, _adopted_commands, live_adopted) =
                    self.scan_and_attach_transfers(my_epoch).await?;
                self.ingest
                    .activate_writer(&protected_stages, &adopted_job_keys)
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
            resume_guard.commit();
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

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn decode_base64(input: &str) -> io::Result<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.len() % 4 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid base64 length",
        ));
    }
    let decode_char = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = decode_char(chunk[0])
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?;
        let b = decode_char(chunk[1])
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?;
        let pad_c = chunk[2] == b'=';
        let pad_d = chunk[3] == b'=';
        if (pad_c || pad_d) && !is_last {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unexpected base64 padding",
            ));
        }
        if pad_c && !pad_d {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "malformed base64 padding",
            ));
        }
        let c = if pad_c {
            0
        } else {
            decode_char(chunk[2])
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?
        };
        let d = if pad_d {
            0
        } else {
            decode_char(chunk[3])
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?
        };
        out.push((a << 2) | (b >> 4));
        if !pad_c {
            out.push((b << 4) | (c >> 2));
        }
        if !pad_d {
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}
