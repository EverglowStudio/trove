//! Whole-host rolling upgrade lifecycle controller for `trove-nas`.
//!
//! Coordinates read-only standby warmup, strict single-writer handoff (`host.lock` +
//! PostgreSQL `weft_metadata.writer_epoch` + CAS `<cas_root>/writer.epoch`),
//! file-level detached reads (`weft_ingest::DetachedFileReader`) backed by surviving
//! `TransferWorker` processes, proxy route lease continuity (`DetachedRouteLease`),
//! secondary lease takeover on interrupted handoffs, route catalog reload on
//! re-promotion, crash/reboot self-promotion via `committed-slot.json`, and clean
//! demote/resume.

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
use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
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
use tokio::sync::{Mutex as AsyncMutex, watch};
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
use trove_management::{HandoffRouteSink, Management, ManagementStore};
use weft_core::{
    files::{FileError, FileStore, FileWriterFence},
    managed_files::ManagedFiles,
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{
    DetachedFileReader, DetachedProgressSink, DetachedReadRequest, DetachedReadResult,
    IngestRuntime,
    jobs::{
        HandoffClaimExpectation, IncrementalDiscovery, JobClaim, JobError, JobKey, JobRecord,
        JobState, JobStore,
    },
};
use weft_plugin_host::{Host, SharedCapacityLedger};
use weft_route::DetachedRouteLease;
use weft_storage::{Store, StoreError, WriterFence};

const DEFAULT_SHARED_CAPACITY_LIMIT: usize = 64;
const TRANSFER_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ATTACH_STARTING_TIMEOUT: Duration = Duration::from_millis(500);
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
    pub volume_reserve_bytes: Option<u64>,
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
        if let Some(reserve) = self.volume_reserve_bytes
            && reserve == 0
        {
            return Err(Error::Invalid("volume_reserve_bytes must be positive"));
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

#[derive(Clone, Debug)]
struct TrackedTransfer {
    transfer_id: String,
    job_key: JobKey,
    target_key: String,
    stage_name: String,
    attempt: u64,
    socket_path: PathBuf,
    manifest_path: PathBuf,
    owner_epoch: u64,
    phase: TransferPhase,
    expected_bytes: Option<u64>,
    bytes_received: u64,
}

impl TrackedTransfer {
    fn from_state(data_root: &Path, state: &TransferState) -> Self {
        let stage_name = if !state.stage_name.is_empty() {
            state.stage_name.clone()
        } else {
            state
                .stage_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_owned()
        };
        Self {
            transfer_id: state.transfer_id.clone(),
            job_key: JobKey {
                namespace: state.namespace.clone(),
                command_id: state.command_id.clone(),
            },
            target_key: state.target_key.clone(),
            stage_name,
            attempt: state.attempt,
            socket_path: state.socket_path.clone(),
            manifest_path: data_root
                .join("transfers")
                .join(format!("{}.json", state.transfer_id)),
            owner_epoch: state.owner_epoch,
            phase: state.state,
            expected_bytes: state.expected_bytes,
            bytes_received: state.bytes_received,
        }
    }

    fn is_live(&self) -> bool {
        matches!(
            self.phase,
            TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
        )
    }

    fn remaining_bytes(&self) -> u64 {
        self.expected_bytes
            .map(|expected| expected.saturating_sub(self.bytes_received))
            .unwrap_or(u64::MAX)
    }
}

struct ActivationState {
    ever_activated: bool,
    standby_routes: Option<weft_route::StandbyRoutes>,
    active_routes: Option<Arc<weft_route::RouteRuntime>>,
    pending_manifest: Option<(PathBuf, trove_host::startup_plugins::Manifest)>,
    pull_peer: Option<PullPeer>,
    transport_handle: Option<Arc<RollingTransportHandle>>,
    mac_pair: Option<crate::pair::Pair>,
    retention_pair: Option<crate::pair::Pair>,
    execution_pairs: Vec<crate::pair::Pair>,
    receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    execution: Option<Arc<trove_host::execution_placement::ExecutionPlacement>>,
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
/// handoff prepare, demote, resume, and file-level detached transfer execution/adoption.
pub(super) struct RollingController {
    self_weak: std::sync::OnceLock<std::sync::Weak<Self>>,
    slot: String,
    instance_id: String,
    build_digest: String,
    binary_sha256: String,
    worker_binary: PathBuf,
    shared_capacity_limit: usize,
    config: Config,
    layout: Arc<Layout>,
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
    active_transfers: Mutex<BTreeMap<String, TrackedTransfer>>,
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

/// Run `IngestRuntime::deactivate_writer_for_handoff` on a blocking thread via the
/// current Tokio handle so any `!Send` internal mutex-guard drop-flag does not
/// infect `Send` `BoxFuture` / `tokio::spawn` call sites.
async fn deactivate_ingest_writer_for_handoff(
    ingest: Arc<IngestRuntime>,
) -> weft_ingest::Result<()> {
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || handle.block_on(ingest.deactivate_writer_for_handoff()))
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
        self.controller.clear_tracked_transfers();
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
                let _ = deactivate_ingest_writer_for_handoff(controller.ingest.clone()).await;
                if let Ok(act) = controller.activation.try_lock()
                    && let Some(th) = &act.transport_handle
                {
                    th.unbind_root_management().await;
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
        let binary_sha256 = compute_current_exe_build_digest();
        let build_digest = options
            .build_digest
            .clone()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| binary_sha256.clone());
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
        let volume_reserve_override = options.volume_reserve_bytes;
        let admission: weft_ingest::DownloadAdmission = Arc::new(move || {
            if let Some(reserve) = volume_reserve_override {
                volume.check_layout(&download_root).map_err(|_| {
                    weft_core::ConnectError::failed_precondition("NAS storage volume mismatch")
                })?;
                let stat = nix::sys::statvfs::statvfs(&download_root).map_err(|_| {
                    weft_core::ConnectError::unavailable("NAS volume capacity unavailable")
                })?;
                let available =
                    u128::from(stat.blocks_available()) * u128::from(stat.fragment_size());
                if available < u128::from(reserve) {
                    return Err(weft_core::ConnectError::resource_exhausted(
                        "NAS volume is below its free space reserve",
                    ));
                }
                Ok(())
            } else {
                volume.admit(&download_root)
            }
        });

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
        let mut scratch_policy = trove_management::scratch::ScratchPolicy::default();
        if let Some(reserve) = options.volume_reserve_bytes {
            scratch_policy.min_headroom_bytes = scratch_policy.min_headroom_bytes.min(reserve);
            scratch_policy.safety_margin_bytes = 0;
        }
        #[cfg(test)]
        if let Some(reserve) = config.volume.test_reserve {
            scratch_policy.min_headroom_bytes = scratch_policy.min_headroom_bytes.min(reserve);
            scratch_policy.safety_margin_bytes = 0;
        }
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
            binary_sha256,
            worker_binary,
            shared_capacity_limit: ledger_limit,
            config: config.clone(),
            layout: layout.clone(),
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
            active_transfers: Mutex::new(BTreeMap::new()),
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
                active_routes: None,
                pending_manifest,
                pull_peer: lan.pull,
                transport_handle: None,
                mac_pair: None,
                retention_pair: None,
                execution_pairs: Vec::new(),
                receiver: None,
                execution: None,
            }),
        });

        let _ = controller.self_weak.set(Arc::downgrade(&controller));

        // Install the file-level DetachedFileReader seam on IngestRuntime so full
        // discovery, exclusion, dedup, publication, and checkpoint semantics remain
        // strictly inside weft-ingest while bytes stream in surviving TransferWorkers.
        ingest.set_detached_file_reader(Some(controller.clone()));

        // Install HandoffRouteSink on Management so detached proxy route leases
        // transfer cleanly to the surviving TransferWorker on Error::HandedOff.
        let weak_ctrl = Arc::downgrade(&controller);
        let route_sink: HandoffRouteSink = Arc::new(move |job_key, detached_route| {
            let weak_ctrl = weak_ctrl.clone();
            Box::pin(async move {
                if let Some(ctrl) = weak_ctrl.upgrade() {
                    ctrl.handle_handoff_route(job_key, detached_route).await;
                } else {
                    detached_route.cleanup().await;
                }
            })
        });
        standby_management.set_handoff_route_sink(Some(route_sink));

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

    fn current_writer_epoch(&self) -> u64 {
        self.role_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .writer_epoch
    }

    fn register_tracked_transfer(&self, state: &TransferState) {
        let tracked = TrackedTransfer::from_state(&self.layout.root, state);
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(tracked.transfer_id.clone(), tracked);
    }

    fn register_spawning_transfer(&self, spec: &TransferSpec, target_key: &str, socket_path: &Path) {
        let tracked = TrackedTransfer {
            transfer_id: spec.transfer_id.clone(),
            job_key: JobKey {
                namespace: spec.namespace.clone(),
                command_id: spec.command_id.clone(),
            },
            target_key: target_key.to_owned(),
            stage_name: spec.stage_name(),
            attempt: spec.attempt,
            socket_path: socket_path.to_path_buf(),
            manifest_path: spec.manifest_path(),
            owner_epoch: spec.owner_epoch,
            phase: TransferPhase::Starting,
            expected_bytes: match &spec.operation {
                TransferOperation::DetachedRead { expected_size, .. } => *expected_size,
            },
            bytes_received: match &spec.operation {
                TransferOperation::DetachedRead { read_start, .. } => *read_start,
            },
        };
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(tracked.transfer_id.clone(), tracked);
    }

    fn remove_tracked_transfer(&self, transfer_id: &str) -> Option<TrackedTransfer> {
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(transfer_id)
    }

    fn clear_tracked_transfers(&self) {
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn find_tracked_transfer_for_read(
        &self,
        job_key: &JobKey,
        target_key: &str,
        stage_name: &str,
        attempt: u64,
    ) -> Option<TrackedTransfer> {
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .find(|t| {
                t.is_live()
                    && t.job_key == *job_key
                    && t.target_key == target_key
                    && (t.stage_name == stage_name
                        || t.attempt == attempt
                        || t.phase == TransferPhase::ReadyToPublish)
            })
            .cloned()
    }

    async fn handle_handoff_route(&self, job_key: JobKey, route: DetachedRouteLease) {
        let mut candidates: Vec<TrackedTransfer> = self
            .active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|t| t.is_live() && t.job_key == job_key)
            .cloned()
            .collect();

        if candidates.is_empty() {
            let transfers_dir = self.layout.root.join("transfers");
            if let Ok(scanned) = TransferRegistry::scan_live_async(transfers_dir).await {
                for state in scanned {
                    if state.namespace == job_key.namespace && state.command_id == job_key.command_id
                    {
                        candidates.push(TrackedTransfer::from_state(&self.layout.root, &state));
                    }
                }
            }
        }

        // Prefer actively streaming workers with the most remaining bytes over already-ready workers.
        candidates.sort_by(|a, b| {
            let rank = |phase: TransferPhase| match phase {
                TransferPhase::Running => 0u8,
                TransferPhase::Starting => 1u8,
                TransferPhase::ReadyToPublish => 2u8,
                _ => 3u8,
            };
            rank(a.phase)
                .cmp(&rank(b.phase))
                .then_with(|| b.remaining_bytes().cmp(&a.remaining_bytes()))
        });

        let current_epoch = self.current_writer_epoch();
        for cand in candidates {
            let epoch = current_epoch.max(cand.owner_epoch);
            if let Ok(mut client) = TransferClient::connect(&cand.socket_path).await
                && let Ok(updated) = client.attach_detached_route(epoch, route.clone()).await
            {
                self.register_tracked_transfer(&updated);
                return;
            }
        }

        // No live transfer worker accepted ownership; clean up the detached proxy route immediately.
        route.cleanup().await;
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
            binary_sha256: self.binary_sha256.clone(),
        }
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
    ) -> weft_ingest::Result<TransferPluginEndpoint> {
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
            return Err(weft_ingest::Error::Invalid(
                "detached transfer plugin endpoint not configured",
            ));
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
        .map_err(|_| weft_ingest::Error::Invalid("plugin endpoint resolver failed"))?;

        if let Some((pid, art, endpoint)) = loaded {
            self.plugin_endpoints
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert((pid, art), endpoint.clone());
            return Ok(endpoint);
        }
        Err(weft_ingest::Error::Invalid(
            "detached transfer plugin endpoint not found",
        ))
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
        self.clear_tracked_transfers();
        if let Some(handle) = &act.transport_handle {
            handle.unbind_root_management().await;
        }
        let _ = deactivate_ingest_writer_for_handoff(self.ingest.clone()).await;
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

        // Validate epoch bounds & previous_holder_id BEFORE acquiring host.lock.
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

        // RAII guard ensures host.lock + fences are ALWAYS released/reset on any
        // early `?` error or future cancellation unless `promote_guard.commit()` runs.
        let mut promote_guard = PromoteGuard::new(self.clone(), prev_role);

        // Step 2: Atomically advance PostgreSQL writer epoch verifying BOTH
        // expected_prev_epoch AND previous_holder_id in PG.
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

        // Record the committed PG epoch & holder immediately so even if a later step
        // fails, host-epoch and host-status report the authoritative PG state.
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
            let mut activated_fresh_routes = false;
            if !act.ever_activated {
                if self.owner.files().is_err() {
                    self.owner.attach_files(self.file_store.clone())?;
                }
                self.owner
                    .set_auto_select_bodies(Some(trove_host::work_body_selection_policy()))?;

                let active_management = self.current_management();
                if let Some(standby) = act.standby_routes.take() {
                    let routes = standby.activate().await?;
                    act.active_routes = Some(routes.clone());
                    activated_fresh_routes = true;
                    active_management.attach_routes(routes).map_err(|e| {
                        ConnectError::new(e.code(), format!("attach_routes failed: {e}"))
                    })?;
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

            // P1 #9b: Always reload committed route catalog from PostgreSQL on re-promotion
            // (including when `act.ever_activated == true`) BEFORE activating Management so
            // stale in-memory route state can never overwrite another host's committed edits.
            if !activated_fresh_routes
                && let Some(routes) = &act.active_routes
            {
                routes.reload_from_store().await.map_err(|e| {
                    ConnectError::failed_precondition(format!(
                        "route reload_from_store failed: {e}"
                    ))
                })?;
            }

            // Step 6: Scan and attach surviving detached TransferWorkers at `new_epoch`.
            let (protected_stages, adopted_job_keys, attached_transfers) =
                self.scan_and_attach_transfers(new_epoch).await?;

            // Step 7: Activate IngestRuntime under `new_epoch` (preserving protected stage
            // files and skipping worker recovery for adopted job keys).
            self.ingest
                .activate_writer(&protected_stages, &adopted_job_keys)
                .await
                .map_err(|e| {
                    ConnectError::failed_precondition(format!("ingest activate_writer failed: {e}"))
                })?;

            // Step 8: Adopt PG job leases (including P1 #6 secondary takeover reclaim),
            // propagate rotated claim credentials to every surviving worker with strict
            // error checking, and register live/ready workers in `self.active_transfers`
            // BEFORE activating Management so `DetachedFileReader` re-attaches immediately.
            let (adopted_claims, adopted_transfers) = self
                .adopt_job_leases_for_transfers(attached_transfers, new_epoch)
                .await?;
            let adopted_count = adopted_transfers.len();
            self.replace_tracked_transfers(&adopted_transfers);

            // Step 9: Activate Management with all adopted live JobClaims (Management
            // applies `SUBSCRIBED_MEMBER_EXCLUSION` on every resumed execution via
            // `start_adopted_resumable`).
            let management = self.current_management();
            management
                .activate_owner_with_adopted(&self.config.workspace_id, new_epoch, adopted_claims)
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("activate_owner failed: {e}")))?;

            // Step 10: Bind `<data_root>/management.sock` strictly under `host.lock`.
            if let Some(handle) = &act.transport_handle {
                handle
                    .bind_root_management(management.clone())
                    .await
                    .map_err(nas_err_to_connect)?;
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

    fn replace_tracked_transfers(&self, states: &[TransferState]) {
        let mut map = self
            .active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.clear();
        for state in states {
            let tracked = TrackedTransfer::from_state(&self.layout.root, state);
            map.insert(tracked.transfer_id.clone(), tracked);
        }
    }

    async fn scan_and_attach_transfers(
        &self,
        writer_epoch: u64,
    ) -> std::result::Result<(BTreeSet<String>, BTreeSet<JobKey>, Vec<TransferState>), ConnectError>
    {
        let transfers_dir = self.layout.root.join("transfers");
        let scanned = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .map_err(|e| ConnectError::unavailable(format!("transfer scan failed: {e}")))?;

        let mut candidates: BTreeMap<String, (PathBuf, Option<TransferState>)> = BTreeMap::new();
        for state in scanned {
            if matches!(
                state.state,
                TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
            ) {
                candidates.insert(
                    state.transfer_id.clone(),
                    (state.socket_path.clone(), Some(state)),
                );
            }
        }

        // Also query WorkerSupervisor (when configured) so any just-spawned live worker
        // whose socket became ready concurrently with the directory scan is discovered.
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
                if matches!(
                    summary.state,
                    TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
                ) {
                    candidates
                        .entry(summary.transfer_id)
                        .or_insert_with(|| (summary.socket_path, None));
                }
            }
        }

        let mut protected_stages = BTreeSet::new();
        let mut adopted_job_keys = BTreeSet::new();
        let mut attached_list = Vec::new();

        for (_transfer_id, (socket_path, hint)) in candidates {
            let deadline = Instant::now() + ATTACH_STARTING_TIMEOUT;
            let attached = loop {
                match TransferClient::connect(&socket_path).await {
                    Ok(mut client) => match client.attach(&self.instance_id, writer_epoch).await {
                        Ok(state) => break Some(state),
                        Err(TransferError::Fenced { message, .. }) => {
                            return Err(ConnectError::failed_precondition(message));
                        }
                        Err(_) => break None,
                    },
                    Err(_) => {
                        let still_starting = hint.as_ref().is_none_or(|s| {
                            s.state == TransferPhase::Starting && is_worker_pid_alive(s.worker_pid)
                        });
                        if still_starting && Instant::now() < deadline {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        }
                        break None;
                    }
                }
            };

            if let Some(state) = attached
                && matches!(
                    state.state,
                    TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
                )
            {
                adopted_job_keys.insert(JobKey {
                    namespace: state.namespace.clone(),
                    command_id: state.command_id.clone(),
                });
                if !state.stage_name.is_empty() {
                    protected_stages.insert(state.stage_name.clone());
                }
                if let Some(name) = state.stage_path.file_name().and_then(|n| n.to_str()) {
                    protected_stages.insert(name.to_owned());
                }
                if let Some(name) = state.chunks_path.file_name().and_then(|n| n.to_str()) {
                    protected_stages.insert(name.to_owned());
                }
                attached_list.push(state);
            }
        }

        Ok((protected_stages, adopted_job_keys, attached_list))
    }

    /// Group surviving transfers by `JobKey`, adopt or reclaim (P1 #6 secondary takeover)
    /// each job's PostgreSQL lease, verify every live worker accepts `update_lease`
    /// without ignoring failures, and acknowledge redundant workers for already-completed jobs.
    async fn adopt_job_leases_for_transfers(
        &self,
        attached_list: Vec<TransferState>,
        writer_epoch: u64,
    ) -> std::result::Result<(Vec<JobClaim>, Vec<TransferState>), ConnectError> {
        let mut grouped: BTreeMap<JobKey, Vec<TransferState>> = BTreeMap::new();
        for transfer in attached_list {
            let key = JobKey {
                namespace: transfer.namespace.clone(),
                command_id: transfer.command_id.clone(),
            };
            grouped.entry(key).or_default().push(transfer);
        }

        let lease_ms = u64::from(self.config.ingest().lease_ms);
        let jobs = self.ingest.jobs();
        let mut adopted_claims = Vec::new();
        let mut tracked_states = Vec::new();

        for (job_key, transfers) in grouped {
            let Some(primary) = transfers.first() else {
                continue;
            };
            let attempt_i64 = i64::try_from(primary.attempt).map_err(|_| {
                ConnectError::invalid_argument("detached transfer attempt overflow")
            })?;

            let adopt_attempt = if !primary.claim_worker_id.is_empty() {
                let expectation = HandoffClaimExpectation {
                    attempt: attempt_i64,
                    worker_id: primary.claim_worker_id.clone(),
                    claim_token: primary.claim_token.clone(),
                };
                jobs.adopt_lease_for_handoff(&job_key, &expectation, &self.instance_id, lease_ms)
                    .await
            } else {
                Err(JobError::LeaseLost)
            };

            let claim_opt = match adopt_attempt {
                Ok(claim) => Some(claim),
                Err(JobError::Fenced) => {
                    return Err(ConnectError::failed_precondition(
                        "job lease adoption fenced",
                    ));
                }
                Err(JobError::NotFound) => None,
                Err(JobError::LeaseLost) => match jobs.query(&job_key).await {
                    Ok(record) if record.state() == JobState::Completed => {
                        for transfer in &transfers {
                            let target_published =
                                self.is_target_durably_published(&job_key, &record, transfer).await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                                if let Ok(mut conn) =
                                    TransferClient::connect(&transfer.socket_path).await
                                {
                                    let res = if transfer.state == TransferPhase::ReadyToPublish {
                                        conn.ack_published(writer_epoch).await
                                    } else {
                                        conn.cancel(writer_epoch).await
                                    };
                                    if let Err(TransferError::Fenced { message, .. }) = res {
                                        return Err(ConnectError::failed_precondition(message));
                                    }
                                }
                            } else if transfer.state == TransferPhase::ReadyToPublish {
                                tracked_states.push(transfer.clone());
                            }
                        }
                        None
                    }
                    Ok(JobRecord::Full(snapshot))
                        if snapshot.state == JobState::Running
                            && !snapshot.paused_by_user
                            && snapshot.attempt == primary.attempt =>
                    {
                        // P1 #6: An intermediate host crashed between PostgreSQL lease
                        // rotation and `TransferClient::update_lease`. Reclaim the
                        // interrupted handoff lease under our authoritative writer epoch.
                        match jobs
                            .reclaim_interrupted_handoff_lease(
                                &job_key,
                                primary.attempt,
                                &self.instance_id,
                                lease_ms,
                            )
                            .await
                        {
                            Ok(reclaimed) => Some(reclaimed),
                            Err(JobError::Fenced) => {
                                return Err(ConnectError::failed_precondition(
                                    "interrupted handoff lease reclaim fenced",
                                ));
                            }
                            Err(JobError::LeaseLost) => None,
                            Err(err) => {
                                return Err(ConnectError::unavailable(format!(
                                    "reclaim interrupted handoff lease failed: {err}"
                                )));
                            }
                        }
                    }
                    Ok(JobRecord::Full(snapshot)) if snapshot.state == JobState::Cancelled => {
                        for transfer in &transfers {
                            if let Ok(mut conn) =
                                TransferClient::connect(&transfer.socket_path).await
                                && let Err(TransferError::Fenced { message, .. }) =
                                    conn.cancel(writer_epoch).await
                            {
                                return Err(ConnectError::failed_precondition(message));
                            }
                        }
                        None
                    }
                    Ok(_) => {
                        // P1 #7: Keep any unacknowledged `ReadyToPublish` worker tracked
                        // so a paused/failed job retry can seal/publish and acknowledge it.
                        for transfer in &transfers {
                            if transfer.state == TransferPhase::ReadyToPublish {
                                tracked_states.push(transfer.clone());
                            }
                        }
                        None
                    }
                    Err(JobError::Fenced) => {
                        return Err(ConnectError::failed_precondition(
                            "job query fenced during transfer adoption",
                        ));
                    }
                    Err(JobError::NotFound) => None,
                    Err(err) => {
                        return Err(ConnectError::unavailable(format!(
                            "job query failed during transfer adoption: {err}"
                        )));
                    }
                },
                Err(err) => {
                    return Err(ConnectError::unavailable(format!(
                        "job lease adoption failed: {err}"
                    )));
                }
            };

            if let Some(adopted_claim) = claim_opt {
                let claim_token = adopted_claim.lease_proof().token;
                for transfer in transfers {
                    let manifest_path = self
                        .layout
                        .root
                        .join("transfers")
                        .join(format!("{}.json", transfer.transfer_id));
                    match TransferClient::connect(&transfer.socket_path).await {
                        Ok(mut conn) => {
                            match conn
                                .update_lease(writer_epoch, &self.instance_id, &claim_token)
                                .await
                            {
                                Ok(updated) => {
                                    if matches!(
                                        updated.state,
                                        TransferPhase::Starting
                                            | TransferPhase::Running
                                            | TransferPhase::ReadyToPublish
                                    ) {
                                        tracked_states.push(updated);
                                    }
                                }
                                Err(TransferError::Fenced { message, .. }) => {
                                    return Err(ConnectError::failed_precondition(message));
                                }
                                Err(err) => {
                                    if is_manifest_terminal_or_exited(
                                        &manifest_path,
                                        transfer.worker_pid,
                                    ) {
                                        continue;
                                    }
                                    return Err(ConnectError::unavailable(format!(
                                        "failed to update lease on live transfer {}: {err}",
                                        transfer.transfer_id
                                    )));
                                }
                            }
                        }
                        Err(err) => {
                            if is_manifest_terminal_or_exited(&manifest_path, transfer.worker_pid) {
                                continue;
                            }
                            return Err(ConnectError::unavailable(format!(
                                "lost connection to live transfer {} before update_lease: {err}",
                                transfer.transfer_id
                            )));
                        }
                    }
                }
                adopted_claims.push(adopted_claim);
            }
        }

        Ok((adopted_claims, tracked_states))
    }

    async fn is_target_durably_published(
        &self,
        job_key: &JobKey,
        record: &JobRecord,
        transfer: &TransferState,
    ) -> std::result::Result<bool, ConnectError> {
        if matches!(record, JobRecord::Compacting(_) | JobRecord::Compacted(_)) {
            return Ok(true);
        }
        if transfer.target_key.is_empty() {
            return Ok(record.state() == JobState::Completed);
        }
        match JobStore::target_connection(
            self.platform.connection(),
            job_key,
            &transfer.target_key,
        )
        .await
        {
            Ok(target) => Ok(target.item_id.is_some() || target.excluded),
            Err(JobError::Fenced) => Err(ConnectError::failed_precondition(
                "target verification fenced",
            )),
            Err(JobError::NotFound) => Ok(false),
            Err(err) => Err(ConnectError::unavailable(format!(
                "failed to verify target publication for {}: {err}",
                transfer.target_key
            ))),
        }
    }

    /// Restore Active ownership after an intermediate error inside `handoff_prepare`.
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

        let act = self.activation.lock().await;
        if let Some(routes) = &act.active_routes {
            let _ = routes.reload_from_store().await;
        }
        let (protected_stages, adopted_job_keys, attached_transfers) =
            match self.scan_and_attach_transfers(my_epoch).await {
                Ok(tuple) => tuple,
                Err(_) => (BTreeSet::new(), BTreeSet::new(), Vec::new()),
            };
        let _ = self
            .ingest
            .activate_writer(&protected_stages, &adopted_job_keys)
            .await;
        if let Ok((claims, tracked)) = self
            .adopt_job_leases_for_transfers(attached_transfers, my_epoch)
            .await
        {
            self.replace_tracked_transfers(&tracked);
            management.install_adopted_claims(claims);
        }
        let _ = management.resume_from_handoff(&self.config.workspace_id).await;
        if let Some(handle) = &act.transport_handle {
            let _ = handle.bind_root_management(management.clone()).await;
        }
        self.health_state.is_active.store(true, Ordering::Release);
    }

    /// Graceful host shutdown cleanup of rolling-owned resources (never terminates
    /// detached `TransferWorker` processes).
    pub(super) async fn close_rolling(&self) -> Result<()> {
        let mut act = self.activation.lock().await;
        self.clear_tracked_transfers();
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

impl DetachedFileReader for RollingController {
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, weft_ingest::Result<DetachedReadResult>> {
        Box::pin(async move {
            if handoff_stop.is_cancelled() {
                return Err(weft_ingest::Error::HandedOff);
            }
            if cancel_stop.is_cancelled() {
                return Err(weft_ingest::Error::Cancelled);
            }
            if self.process_stop.is_cancelled() {
                return Err(weft_ingest::Error::HandedOff);
            }

            let (role, current_epoch) = {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                (st.role, st.writer_epoch)
            };
            if role != HostRole::Active || current_epoch == 0 || !self.layout.holds_exclusive() {
                return Err(weft_ingest::Error::Fenced);
            }

            let invocation = req.attempt.invocation();
            let attempt_num = invocation.attempt;
            let request_id = invocation.request_id;
            let account_id = invocation.account_ref;

            // Step 1: Check for an already-adopted / surviving TransferWorker matching
            // `(req.job_key, req.target_key)` and `(stage_name | attempt)`.
            let mut existing = self.find_tracked_transfer_for_read(
                &req.job_key,
                &req.target_key,
                &req.stage_name,
                attempt_num,
            );
            if existing.is_none() {
                let transfers_dir = self.layout.root.join("transfers");
                if let Ok(scanned) = TransferRegistry::scan_live_async(transfers_dir).await
                    && let Some(found) = scanned.into_iter().find(|st| {
                        st.namespace == req.job_key.namespace
                            && st.command_id == req.job_key.command_id
                            && st.target_key == req.target_key
                            && (st.stage_name == req.stage_name
                                || st.attempt == attempt_num
                                || st.state == TransferPhase::ReadyToPublish)
                    })
                {
                    self.register_tracked_transfer(&found);
                    existing = Some(TrackedTransfer::from_state(&self.layout.root, &found));
                }
            }

            let mut attached_worker: Option<(String, PathBuf, PathBuf, TransferClient)> = None;
            if let Some(tracked) = existing {
                match TransferClient::connect(&tracked.socket_path).await {
                    Ok(mut conn) => match conn.attach(&self.instance_id, current_epoch).await {
                        Ok(state) => {
                            self.register_tracked_transfer(&state);
                            attached_worker = Some((
                                tracked.transfer_id,
                                tracked.socket_path,
                                tracked.manifest_path,
                                conn,
                            ));
                        }
                        Err(TransferError::Fenced { .. }) => {
                            return Err(if handoff_stop.is_cancelled() {
                                weft_ingest::Error::HandedOff
                            } else {
                                weft_ingest::Error::Fenced
                            });
                        }
                        Err(_) => {
                            if let Some(err) = check_terminal_read_manifest(
                                &tracked.manifest_path,
                                req.max_file_bytes,
                            ) {
                                self.remove_tracked_transfer(&tracked.transfer_id);
                                return Err(err);
                            }
                            self.remove_tracked_transfer(&tracked.transfer_id);
                        }
                    },
                    Err(_) => {
                        if let Some(err) = check_terminal_read_manifest(
                            &tracked.manifest_path,
                            req.max_file_bytes,
                        ) {
                            self.remove_tracked_transfer(&tracked.transfer_id);
                            return Err(err);
                        }
                        self.remove_tracked_transfer(&tracked.transfer_id);
                    }
                }
            }

            // Step 2: If no surviving worker exists, resolve the pinned plugin endpoint
            // and spawn a constrained single-target `TransferWorker` via WorkerSupervisor.
            let (transfer_id, socket_path, manifest_path, mut client) =
                if let Some(attached) = attached_worker {
                    attached
                } else {
                    let endpoint = self
                        .resolve_plugin_endpoint(&req.plugin_id, &req.artifact)
                        .await?;
                    let (child_target_key, run_kind) = match self.ingest.jobs().query(&req.job_key).await {
                        Ok(JobRecord::Full(snapshot)) => {
                            let is_root = snapshot.root_target.as_deref()
                                == Some(req.target_key.as_str());
                            let child = (!is_root && is_hex64(&req.target_key))
                                .then(|| req.target_key.clone());
                            let kind = match snapshot.request.incremental {
                                Some(IncrementalDiscovery::Backfill { .. }) => "history",
                                Some(_) => "ordinary",
                                None => "file",
                            };
                            (child, kind.to_owned())
                        }
                        _ => (None, "file".to_owned()),
                    };

                    let transfer_id = format!("xfer-{}", uuid::Uuid::now_v7());
                    let call_timeout_ms =
                        u64::try_from(self.config.ingest().call_timeout.as_millis())
                            .unwrap_or(600_000)
                            .max(1_000);
                    let spec = TransferSpec {
                        transfer_id: transfer_id.clone(),
                        namespace: req.job_key.namespace.clone(),
                        command_id: req.job_key.command_id.clone(),
                        attempt: attempt_num,
                        claim_worker_id: req.claim_worker_id.clone(),
                        claim_token: (!req.claim_token.is_empty()).then_some(req.claim_token.clone()),
                        plugin_id: req.plugin_id.clone(),
                        artifact: req.artifact.clone(),
                        executor: "builtin".into(),
                        account_id,
                        subscription_item_id: None,
                        run_kind,
                        data_root: self.layout.root.clone(),
                        cas_root: self.layout.root.join("cas"),
                        capacity_ledger_dir: Some(self.layout.root.clone()),
                        capacity_limit: self.shared_capacity_limit,
                        slot_count: 1,
                        worker_binary: self.worker_binary.clone(),
                        plugin: endpoint,
                        operation: TransferOperation::DetachedRead {
                            target_key: req.target_key.clone(),
                            request_id,
                            child_target_key,
                            stage_dir: req.stage_dir.clone(),
                            stage_name: req.stage_name.clone(),
                            target_proto_b64: TransferSpec::encode_target(&req.target),
                            read_start: req.read_start,
                            expected_size: req.expected_size,
                            max_file_bytes: req.max_file_bytes,
                            context_b64: (!req.context.is_empty())
                                .then(|| encode_base64(&req.context)),
                        },
                        owner_epoch: current_epoch,
                        call_timeout_ms,
                        startup_timeout_ms: 15_000,
                        shutdown_timeout_ms: 5_000,
                        detach_session: true,
                    };

                    let manifest_path = spec.manifest_path();
                    let socket_path = self.spawn_worker_process(&spec).await.map_err(|err| {
                        weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(Arc::new(
                            nas_err_to_connect(err),
                        )))
                    })?;
                    self.register_spawning_transfer(&spec, &req.target_key, &socket_path);

                    let startup_deadline =
                        Instant::now() + Duration::from_millis(spec.startup_timeout_ms);
                    let conn = loop {
                        if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                            return Err(weft_ingest::Error::HandedOff);
                        }
                        if cancel_stop.is_cancelled() {
                            self.abort_transfer(&transfer_id).await;
                            return Err(weft_ingest::Error::Cancelled);
                        }
                        match TransferClient::connect(&socket_path).await {
                            Ok(mut conn) => match conn.attach(&self.instance_id, current_epoch).await
                            {
                                Ok(state) => {
                                    self.register_tracked_transfer(&state);
                                    break conn;
                                }
                                Err(TransferError::Fenced { .. }) => {
                                    return Err(if handoff_stop.is_cancelled() {
                                        weft_ingest::Error::HandedOff
                                    } else {
                                        weft_ingest::Error::Fenced
                                    });
                                }
                                Err(_) => {
                                    if let Some(err) = check_terminal_read_manifest(
                                        &manifest_path,
                                        req.max_file_bytes,
                                    ) {
                                        self.remove_tracked_transfer(&transfer_id);
                                        return Err(err);
                                    }
                                    if Instant::now() >= startup_deadline {
                                        self.remove_tracked_transfer(&transfer_id);
                                        return Err(weft_ingest::Error::Provider(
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
                                if let Some(err) = check_terminal_read_manifest(
                                    &manifest_path,
                                    req.max_file_bytes,
                                ) {
                                    self.remove_tracked_transfer(&transfer_id);
                                    return Err(err);
                                }
                                if Instant::now() >= startup_deadline {
                                    self.remove_tracked_transfer(&transfer_id);
                                    return Err(weft_ingest::Error::Provider(
                                        weft_plugin_host::Error::Rpc(Arc::new(
                                            ConnectError::unavailable(
                                                "detached transfer worker failed to bind control socket",
                                            ),
                                        )),
                                    ));
                                }
                            }
                        }
                        tokio::select! {
                            biased;
                            _ = handoff_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                            _ = cancel_stop.cancelled() => {
                                self.abort_transfer(&transfer_id).await;
                                return Err(weft_ingest::Error::Cancelled);
                            }
                            _ = self.process_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                        }
                    };
                    (transfer_id, socket_path, manifest_path, conn)
                };

            // Step 3: Poll worker progress cleanly, forwarding live bytes to `on_bytes`
            // and honoring `handoff_stop` (detach without cancel) vs `cancel_stop` (cancel).
            loop {
                if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                    return Err(weft_ingest::Error::HandedOff);
                }
                if cancel_stop.is_cancelled() {
                    let epoch = self.current_writer_epoch().max(current_epoch);
                    let _ = client.cancel(epoch).await;
                    self.remove_tracked_transfer(&transfer_id);
                    let _ = fs::remove_file(&manifest_path);
                    return Err(weft_ingest::Error::Cancelled);
                }

                let status_res = tokio::select! {
                    biased;
                    _ = handoff_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                    _ = cancel_stop.cancelled() => {
                        self.abort_transfer(&transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    _ = self.process_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                    res = client.status() => res,
                };

                let state = match status_res {
                    Ok(state) => state,
                    Err(_) => {
                        if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                            return Err(weft_ingest::Error::HandedOff);
                        }
                        if cancel_stop.is_cancelled() {
                            self.abort_transfer(&transfer_id).await;
                            return Err(weft_ingest::Error::Cancelled);
                        }
                        if let Some(err) =
                            check_terminal_read_manifest(&manifest_path, req.max_file_bytes)
                        {
                            self.remove_tracked_transfer(&transfer_id);
                            return Err(err);
                        }
                        match TransferClient::connect(&socket_path).await {
                            Ok(conn) => {
                                client = conn;
                                continue;
                            }
                            Err(_) => {
                                if let Some(err) = check_terminal_read_manifest(
                                    &manifest_path,
                                    req.max_file_bytes,
                                ) {
                                    self.remove_tracked_transfer(&transfer_id);
                                    return Err(err);
                                }
                                self.remove_tracked_transfer(&transfer_id);
                                return Err(weft_ingest::Error::ProviderLost);
                            }
                        }
                    }
                };

                self.register_tracked_transfer(&state);
                on_bytes(state.bytes_received.max(state.staged_bytes));

                match state.state {
                    TransferPhase::Starting | TransferPhase::Running => {
                        tokio::select! {
                            biased;
                            _ = handoff_stop.cancelled() => {
                                return Err(weft_ingest::Error::HandedOff);
                            }
                            _ = cancel_stop.cancelled() => {
                                let epoch = self.current_writer_epoch().max(current_epoch);
                                let _ = client.cancel(epoch).await;
                                self.remove_tracked_transfer(&transfer_id);
                                let _ = fs::remove_file(&manifest_path);
                                return Err(weft_ingest::Error::Cancelled);
                            }
                            _ = self.process_stop.cancelled() => {
                                return Err(weft_ingest::Error::HandedOff);
                            }
                            _ = tokio::time::sleep(TRANSFER_POLL_INTERVAL) => {}
                        }
                    }
                    TransferPhase::ReadyToPublish => {
                        let sha256 = state
                            .sha256
                            .clone()
                            .ok_or(weft_ingest::Error::SourceChanged)?;
                        // Keep the worker alive and registered in `self.active_transfers`
                        // until `weft-ingest` commits publication and calls `ack_published`.
                        return Ok(DetachedReadResult {
                            transfer_id: state.transfer_id,
                            stage_path: state.stage_path,
                            size: state.staged_bytes,
                            sha256,
                        });
                    }
                    TransferPhase::Failed => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        return Err(reconstruct_ingest_failure(&state, req.max_file_bytes));
                    }
                    TransferPhase::Cancelled => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    TransferPhase::Acknowledged => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        return Err(weft_ingest::Error::Cancelled);
                    }
                }
            }
        })
    }

    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            let current_epoch = self.current_writer_epoch();
            let tracked = self
                .active_transfers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&transfer_id)
                .cloned();
            let socket_path = tracked
                .as_ref()
                .map(|t| t.socket_path.clone())
                .unwrap_or_else(|| {
                    self.layout
                        .root
                        .join("transfers")
                        .join(format!("{transfer_id}.sock"))
                });
            let manifest_path = tracked
                .as_ref()
                .map(|t| t.manifest_path.clone())
                .unwrap_or_else(|| {
                    self.layout
                        .root
                        .join("transfers")
                        .join(format!("{transfer_id}.json"))
                });

            match TransferClient::connect(&socket_path).await {
                Ok(mut conn) => match conn.ack_published(current_epoch).await {
                    Ok(_) => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        Ok(())
                    }
                    Err(TransferError::Fenced { .. }) => Err(weft_ingest::Error::Fenced),
                    Err(TransferError::Remote { code, .. })
                        if code == "already_terminating" || code == "closed" =>
                    {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        Ok(())
                    }
                    Err(err) => Err(weft_ingest::Error::Io(Arc::new(io::Error::other(
                        err.to_string(),
                    )))),
                },
                Err(err) => {
                    // If the worker already acknowledged and exited cleanly, treat idempotently.
                    match read_manifest_state(&manifest_path) {
                        None => {
                            self.remove_tracked_transfer(&transfer_id);
                            Ok(())
                        }
                        Some(st)
                            if matches!(
                                st.state,
                                TransferPhase::Acknowledged | TransferPhase::Cancelled
                            ) || !is_worker_pid_alive(st.worker_pid) =>
                        {
                            self.remove_tracked_transfer(&transfer_id);
                            let _ = fs::remove_file(&manifest_path);
                            Ok(())
                        }
                        Some(_) => Err(weft_ingest::Error::Io(Arc::new(io::Error::other(
                            err.to_string(),
                        )))),
                    }
                }
            }
        })
    }

    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, ()> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            let current_epoch = self.current_writer_epoch();
            let tracked = self.remove_tracked_transfer(&transfer_id);
            let socket_path = tracked
                .as_ref()
                .map(|t| t.socket_path.clone())
                .unwrap_or_else(|| {
                    self.layout
                        .root
                        .join("transfers")
                        .join(format!("{transfer_id}.sock"))
                });
            let manifest_path = tracked
                .as_ref()
                .map(|t| t.manifest_path.clone())
                .unwrap_or_else(|| {
                    self.layout
                        .root
                        .join("transfers")
                        .join(format!("{transfer_id}.json"))
                });
            let epoch = tracked
                .as_ref()
                .map(|t| current_epoch.max(t.owner_epoch))
                .unwrap_or(current_epoch);
            if let Ok(mut conn) = TransferClient::connect(&socket_path).await {
                let _ = conn.cancel(epoch).await;
            }
            let _ = fs::remove_file(&manifest_path);
        })
    }

    fn has_live_transfer(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let job_key = job_key.clone();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .any(|t| t.is_live() && t.job_key == job_key)
        })
    }

    fn active_transfer_id(&self, job_key: &JobKey, target_key: &str) -> BoxFuture<'_, Option<String>> {
        let job_key = job_key.clone();
        let target_key = target_key.to_owned();
        Box::pin(async move {
            self.active_transfers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .find(|t| t.is_live() && t.job_key == job_key && t.target_key == target_key)
                .map(|t| t.transfer_id.clone())
        })
    }
}

fn read_manifest_state(manifest_path: &Path) -> Option<TransferState> {
    let bytes = fs::read(manifest_path).ok()?;
    serde_json::from_slice::<TransferState>(&bytes).ok()
}

fn is_worker_pid_alive(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    matches!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None),
        Ok(()) | Err(nix::errno::Errno::EPERM)
    )
}

fn is_manifest_terminal_or_exited(manifest_path: &Path, worker_pid: u32) -> bool {
    match read_manifest_state(manifest_path) {
        Some(st) => matches!(
            st.state,
            TransferPhase::Failed | TransferPhase::Cancelled | TransferPhase::Acknowledged
        ),
        None => !is_worker_pid_alive(worker_pid),
    }
}

fn check_terminal_read_manifest(
    manifest_path: &Path,
    max_file_bytes: u64,
) -> Option<weft_ingest::Error> {
    let state = read_manifest_state(manifest_path)?;
    match state.state {
        TransferPhase::Failed => {
            let _ = fs::remove_file(manifest_path);
            Some(reconstruct_ingest_failure(&state, max_file_bytes))
        }
        TransferPhase::Cancelled => {
            let _ = fs::remove_file(manifest_path);
            Some(weft_ingest::Error::Cancelled)
        }
        TransferPhase::Acknowledged => {
            let _ = fs::remove_file(manifest_path);
            Some(weft_ingest::Error::Cancelled)
        }
        TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish => None,
    }
}

fn reconstruct_ingest_failure(state: &TransferState, max_file_bytes: u64) -> weft_ingest::Error {
    match state.error_code.as_deref() {
        Some("source_changed") => return weft_ingest::Error::SourceChanged,
        Some("file_size_limit") => {
            return weft_ingest::Error::Job(JobError::FileSizeLimit {
                observed: state.bytes_received,
                limit: max_file_bytes,
            });
        }
        Some("capacity") => return weft_ingest::Error::Capacity,
        _ => {}
    }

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
        rpc = rpc.with_detail(ErrorDetail {
            type_url: type_url.clone(),
            value: None,
            debug: None,
        });
    }
    weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(Arc::new(rpc)))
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

fn is_hex64(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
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

            // If any intermediate step below fails after management paused/quiesced,
            // unwind cleanly so the old host is never left stranded in Active with closed admission.
            let prepare_tail: std::result::Result<(), ConnectError> = async {
                {
                    let act = self.activation.lock().await;
                    if let Some(handle) = &act.transport_handle {
                        handle.unbind_root_management().await;
                    }
                }

                deactivate_ingest_writer_for_handoff(self.ingest.clone())
                    .await
                    .map_err(|e| {
                        ConnectError::failed_precondition(format!(
                            "ingest deactivate_writer_for_handoff failed: {e}"
                        ))
                    })?;

                self.clear_tracked_transfers();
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
            // Detach any live detached transfers first so their proxy route leases
            // transfer cleanly before clearing `active_transfers` and demoting.
            deactivate_ingest_writer_for_handoff(self.ingest.clone())
                .await
                .map_err(|e| {
                    ConnectError::failed_precondition(format!(
                        "ingest deactivate_writer_for_handoff failed: {e}"
                    ))
                })?;
            {
                let act = self.activation.lock().await;
                if let Some(handle) = &act.transport_handle {
                    handle.unbind_root_management().await;
                }
            }
            let management = self.current_management();
            management
                .demote_owner()
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("demote_owner failed: {e}")))?;
            self.clear_tracked_transfers();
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
                // P1 #9b: Always reload committed route catalog from PostgreSQL before
                // resuming Management.
                if let Some(routes) = &act.active_routes {
                    routes.reload_from_store().await.map_err(|e| {
                        ConnectError::failed_precondition(format!(
                            "route reload_from_store failed during resume: {e}"
                        ))
                    })?;
                }

                let (protected_stages, adopted_job_keys, attached_transfers) =
                    self.scan_and_attach_transfers(my_epoch).await?;
                self.ingest
                    .activate_writer(&protected_stages, &adopted_job_keys)
                    .await
                    .map_err(|e| {
                        ConnectError::failed_precondition(format!(
                            "ingest activate_writer failed during resume: {e}"
                        ))
                    })?;

                let (adopted_claims, adopted_transfers) = self
                    .adopt_job_leases_for_transfers(attached_transfers, my_epoch)
                    .await?;
                let count = adopted_transfers.len();
                self.replace_tracked_transfers(&adopted_transfers);

                let management = self.current_management();
                management.install_adopted_claims(adopted_claims);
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
