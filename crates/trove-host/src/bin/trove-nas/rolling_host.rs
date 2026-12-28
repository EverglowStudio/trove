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
        JobRouteOwnerRegistry, PolicyBridgeHandler, PolicyBridgeRequest, PolicyBridgeResponse,
        PolicyBridgeServer, SerializedConnectError, SupervisorRouteEngineLauncher, TransferClient,
        TransferError, TransferOperation, TransferPhase, TransferPluginEndpoint, TransferRegistry,
        TransferSpec, TransferState, TransferWorker, WorkerSupervisorClient, acquire_stage_lock,
        cleanup_detached_route, is_stage_lock_free, parse_error_code, stage_lock_path,
    },
};
use trove_management::{HandoffRouteSink, Management, ManagementStore, PluginVersionIndex};
use weft_core::{
    files::{CHECKPOINT_BYTES, CHUNK_SIZE, FileError, FileStore, FileWriterFence},
    managed_files::ManagedFiles,
    service::Owner,
};
use weft_host_logging::Logging;
use weft_ingest::{
    DetachedFileReader, DetachedProgressSink, DetachedReadRequest, DetachedReadResult,
    IngestRuntime,
    disk::DetachedStageWriter,
    jobs::{
        ExpectedClaimPrecondition, HandoffClaimExpectation, IncrementalDiscovery, JobClaim,
        JobError, JobKey, JobRecord, JobState, JobStore,
    },
};
use weft_plugin_host::{Host, SharedCapacityLedger};
use weft_plugin_sdk::ReadRequest;
use weft_route::DetachedRouteLease;
use weft_storage::{Store, StoreError, WriterFence};

const DEFAULT_SHARED_CAPACITY_LIMIT: usize = 64;
const TRANSFER_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ATTACH_STARTING_TIMEOUT: Duration = Duration::from_millis(500);
const ABORT_SETTLE_TIMEOUT: Duration = Duration::from_secs(5);
const DIRECT_CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const COMMITTED_SLOT_FILE: &str = "committed-slot.json";
const HANDOFF_JOURNAL_FILE: &str = "handoff-journal.json";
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
            return Err(Error::Invalid(
                "rolling slot must be blue, green, or primary",
            ));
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

/// Internal reader admission gate separating internal recovery dispatch
/// (`Activating`) from externally published readiness (`Active`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReaderGate {
    Closed,
    Activating { epoch: u64 },
    Active { epoch: u64 },
}

impl ReaderGate {
    fn admitted_epoch(self) -> Option<u64> {
        match self {
            Self::Closed => None,
            Self::Activating { epoch } | Self::Active { epoch } if epoch > 0 => Some(epoch),
            _ => None,
        }
    }
}

struct RoleState {
    role: HostRole,
    reader_gate: ReaderGate,
    writer_epoch: u64,
    last_observed_pg_epoch: u64,
    last_observed_pg_holder_id: String,
    standby_ready: bool,
    drained_cleanly: bool,
    adopted_transfers: u64,
}

/// Secret-free journal persisted across PG lease rotation -> worker `update_lease`
/// so a subsequent takeover can construct an exact [`ExpectedClaimPrecondition`]
/// without ever writing bearer claim tokens to disk.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct HandoffJournalEntry {
    namespace: String,
    command_id: String,
    attempt: u64,
    worker_id: String,
    revision: u64,
    writer_epoch: u64,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct HandoffJournal {
    #[serde(default)]
    entries: Vec<HandoffJournalEntry>,
}

impl HandoffJournal {
    fn path(data_root: &Path) -> PathBuf {
        data_root.join("transfers").join(HANDOFF_JOURNAL_FILE)
    }

    fn load(data_root: &Path) -> Self {
        let path = Self::path(data_root);
        let Ok(meta) = fs::symlink_metadata(&path) else {
            return Self::default();
        };
        if !meta.is_file() || meta.file_type().is_symlink() {
            return Self::default();
        }
        fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    fn persist(&self, data_root: &Path) {
        let dir = data_root.join("transfers");
        if fs::create_dir_all(&dir).is_err() {
            return;
        }
        let path = Self::path(data_root);
        if self.entries.is_empty() {
            let _ = fs::remove_file(&path);
            return;
        }
        let Ok(payload) = serde_json::to_vec(self) else {
            return;
        };
        if let Ok(mut tmp) = tempfile::Builder::new()
            .prefix(".handoff-journal-")
            .suffix(".tmp")
            .tempfile_in(&dir)
        {
            use std::io::Write as _;
            use std::os::unix::fs::PermissionsExt as _;
            let _ = tmp
                .as_file()
                .set_permissions(fs::Permissions::from_mode(0o600));
            if tmp.write_all(&payload).is_ok() && tmp.as_file().sync_all().is_ok() {
                let _ = tmp.persist(&path);
            }
        }
    }

    fn record(data_root: &Path, entry: HandoffJournalEntry) {
        let mut journal = Self::load(data_root);
        journal
            .entries
            .retain(|e| !(e.namespace == entry.namespace && e.command_id == entry.command_id));
        journal.entries.push(entry);
        journal.persist(data_root);
    }

    fn remove(data_root: &Path, job_key: &JobKey) {
        let mut journal = Self::load(data_root);
        let before = journal.entries.len();
        journal
            .entries
            .retain(|e| !(e.namespace == job_key.namespace && e.command_id == job_key.command_id));
        if journal.entries.len() != before {
            journal.persist(data_root);
        }
    }

    fn find(data_root: &Path, job_key: &JobKey, attempt: u64) -> Option<HandoffJournalEntry> {
        Self::load(data_root).entries.into_iter().find(|e| {
            e.namespace == job_key.namespace
                && e.command_id == job_key.command_id
                && e.attempt == attempt
        })
    }
}

fn is_terminal_unsuccessful_compacted_record(record: &JobRecord) -> bool {
    matches!(
        record,
        JobRecord::CompactingUnsuccessful(_) | JobRecord::CompactedUnsuccessful(_)
    )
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
        }
    }

    fn is_live(&self) -> bool {
        matches!(
            self.phase,
            TransferPhase::Starting | TransferPhase::Running | TransferPhase::ReadyToPublish
        )
    }
}

#[cfg(test)]
nas_unit_tests!(rolling_media_tests, "rolling_media_tests.rs");

struct RollingMedia {
    probe: PathBuf,
    admission: weft_ingest::DownloadAdmission,
    dispatch: tracing::Dispatch,
    consumer: watch::Sender<Option<CancellationToken>>,
    driver: Option<trove_host::product_runtime::NasMedia>,
}

impl RollingMedia {
    fn has_consumer(&self) -> bool {
        self.driver.is_some()
            && self
                .consumer
                .borrow()
                .as_ref()
                .is_some_and(|token| !token.is_cancelled())
    }

    fn start(
        &mut self,
        management: Arc<Management>,
        config: &Config,
        stop: &CancellationToken,
        epoch: u64,
        holder: &str,
        layout: &Layout,
    ) -> Result<()> {
        use trove_management::OwnerLifecycle;
        if self.driver.is_some()
            || !layout.holds_exclusive()
            || management.owner_lifecycle() != (OwnerLifecycle::Active { epoch })
            || !matches!(management.store.writer_fence(), WriterFence::Active { epoch: e, holder_id }
                if u64::try_from(e) == Ok(epoch) && holder_id == holder)
        {
            return Err(Error::Invalid(
                "rolling NAS media requires the exclusive active writer",
            ));
        }
        // MediaSchedule::run_nas checks durable tickets before feeds and collections.
        // Each refresh reconciles publication by command ID before new I/O.
        let (driver, lifetime) = super::launch_media(
            management,
            config,
            self.probe.clone(),
            self.admission.clone(),
            stop,
            self.dispatch.clone(),
        )?;
        self.driver = Some(driver);
        self.consumer.send_replace(Some(lifetime));
        Ok(())
    }

    async fn drain(&mut self) -> Result<()> {
        if let Some(token) = self.consumer.send_replace(None) {
            token.cancel();
        }
        // Keep the join handle in the slot across cancellation of an observer.
        if let Some(driver) = &self.driver {
            let result = driver.close().await;
            self.driver = None;
            result?;
        }
        Ok(())
    }
}

struct ActivationState {
    media: Option<RollingMedia>,
    ever_activated: bool,
    standby_routes: Option<weft_route::StandbyRoutes>,
    active_routes: Option<Arc<weft_route::RouteRuntime>>,
    pending_manifest: Option<(PathBuf, trove_host::startup_plugins::Manifest)>,
    pull_peer: Option<PullPeer>,
    transport_handle: Option<Arc<RollingTransportHandle>>,
    slot_policy_bridge: Option<(CancellationToken, tokio::task::JoinHandle<io::Result<()>>)>,
    root_policy_bridge: Option<(CancellationToken, tokio::task::JoinHandle<io::Result<()>>)>,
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
        let bytes =
            fs::read(&committed_path).map_err(|err| Error::io("read committed-slot.json", err))?;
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
    slots_dir: PathBuf,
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
    prev_reader_gate: ReaderGate,
    committed: bool,
}

impl PromoteGuard {
    fn new(
        controller: Arc<RollingController>,
        prev_role: HostRole,
        prev_reader_gate: ReaderGate,
    ) -> Self {
        Self {
            controller,
            prev_role,
            prev_reader_gate,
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
        self.controller
            .platform
            .set_writer_fence(WriterFence::ReadOnly);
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
            st.reader_gate = self.prev_reader_gate;
            st.standby_ready = self.prev_role == HostRole::Standby;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let controller = self.controller.clone();
            handle.spawn(async move {
                let _ = controller.fence_all_readonly().await;
                let _ = deactivate_ingest_writer_for_handoff(controller.ingest.clone()).await;
                if let Ok(mut act) = controller.activation.try_lock() {
                    if let Some((stop, task)) = act.root_policy_bridge.take() {
                        stop.cancel();
                        let _ = task.await;
                    }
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
        let file_prefix = ManagementStore::rolling_log_prefix(&options.slot)?;
        let lock_name = format!("{file_prefix}.lock");
        let logging = Arc::new(
            tokio::task::spawn_blocking(move || {
                Logging::open_named(logs, &filter, &lock_name, file_prefix)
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

        let worker_supervisor_socket =
            Arc::new(RwLock::new(options.worker_supervisor_socket.clone()));
        let route_launcher: Option<Arc<dyn weft_route::RouteEngineLauncher>> =
            options.worker_supervisor_socket.is_some().then(|| {
                Arc::new(SupervisorRouteEngineLauncher::new(
                    worker_supervisor_socket.clone(),
                )) as Arc<dyn weft_route::RouteEngineLauncher>
            });
        let route_engine = match &config.routes {
            Some(route) => Some(weft_route::RouteEngineConfig {
                artifact: weft_route::MihomoArtifact::verify(route.mihomo_archive.clone()).await?,
                directory: layout.root.join("routes"),
                controller: route.controller,
            }),
            None => None,
        };
        let standby_routes = weft_route::attach_routes_standby_with_launcher(
            &owner,
            route_engine,
            route_launcher,
            config.provider_capacity,
        )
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
        store.bind_rolling_logs(&options.slot)?;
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
        let media = video_tools.as_ref().map(|tools| RollingMedia {
            probe: tools.ffprobe.clone(),
            admission,
            dispatch: logging.dispatch(),
            consumer: watch::channel(None).0,
            driver: None,
        });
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
            None, // Standby never admits media imports.
            None,
            None,
            None,
            preview.clone(),
            remux.clone(),
        )?;

        let controller = Arc::new(Self {
            self_weak: std::sync::OnceLock::new(),
            slot: options.slot.clone(),
            slots_dir: options.slots_dir.clone(),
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
            worker_supervisor_socket,
            promoted_tx,
            process_stop: stop.clone(),
            lifecycle: AsyncMutex::new(()),
            role_state: Mutex::new(RoleState {
                role: HostRole::Standby,
                reader_gate: ReaderGate::Closed,
                writer_epoch: 0,
                last_observed_pg_epoch: u64::try_from(initial_pg_epoch).unwrap_or(0),
                last_observed_pg_holder_id: initial_pg_holder,
                standby_ready: false,
                drained_cleanly: false,
                adopted_transfers: 0,
            }),
            activation: AsyncMutex::new(ActivationState {
                media,
                ever_activated: false,
                standby_routes: Some(standby_routes),
                active_routes: None,
                pending_manifest,
                pull_peer: lan.pull,
                transport_handle: None,
                slot_policy_bridge: None,
                root_policy_bridge: None,
                mac_pair: None,
                retention_pair: None,
                execution_pairs: Vec::new(),
                receiver: None,
                execution: None,
            }),
        });

        let _ = controller.self_weak.set(Arc::downgrade(&controller));

        // Bind slot-private PolicyBridge UDS (`<slots_dir>/<slot>/policy-bridge.sock`) so
        // detached transfer workers can dynamically discover the active slot across cutovers.
        let slot_policy_sock = options
            .slots_dir
            .join(&options.slot)
            .join("policy-bridge.sock");
        let slot_policy_stop = stop.child_token();
        let slot_policy_task = PolicyBridgeServer::bind(
            &slot_policy_sock,
            controller.clone(),
            slot_policy_stop.clone(),
        )
        .map_err(|err| Error::io("bind slot policy-bridge socket", err))?;
        controller.activation.lock().await.slot_policy_bridge =
            Some((slot_policy_stop, slot_policy_task));

        // Install the file-level DetachedFileReader seam on IngestRuntime so full
        // discovery, exclusion, dedup, publication, and checkpoint semantics remain
        // strictly inside weft-ingest while bytes stream in surviving TransferWorkers.
        ingest.set_detached_file_reader(Some(controller.clone()));

        // Install HandoffRouteSink on Management so detached proxy route leases
        // transfer cleanly with job-scoped multi-file refcounting on Error::HandedOff.
        let weak_ctrl = Arc::downgrade(&controller);
        let route_sink: HandoffRouteSink = Arc::new(move |job_key, detached_route| {
            let weak_ctrl = weak_ctrl.clone();
            Box::pin(async move {
                if let Some(ctrl) = weak_ctrl.upgrade() {
                    ctrl.handle_handoff_route(job_key, detached_route).await;
                } else {
                    cleanup_detached_route(&detached_route).await;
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
                workspace_id: controller.config.workspace_id.clone(),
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

    /// All writer recovery and route adoption must succeed before exposing a
    /// consumer. Do not suspend between launching it and committing the role.
    async fn finish_activation(
        &self,
        act: &mut ActivationState,
        management: Arc<Management>,
        epoch: u64,
    ) -> std::result::Result<(), ConnectError> {
        if let Some(handle) = &act.transport_handle {
            handle
                .bind_root_management(management.clone())
                .await
                .map_err(nas_err_to_connect)?;
        }
        if let Some(media) = &mut act.media {
            media
                .start(
                    management,
                    &self.config,
                    &self.process_stop,
                    epoch,
                    &self.instance_id,
                    &self.layout,
                )
                .map_err(nas_err_to_connect)?;
        }
        Ok(())
    }

    async fn drain_media(&self) -> Result<()> {
        if let Some(media) = &mut self.activation.lock().await.media {
            media.drain().await?;
        }
        Ok(())
    }

    pub(super) async fn close_media(&self) -> Result<()> {
        let _guard = self.lifecycle.lock().await;
        self.drain_media().await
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
        let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
        st.reader_gate.admitted_epoch().unwrap_or(st.writer_epoch)
    }

    fn reader_admitted_epoch(&self) -> Option<u64> {
        self.role_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reader_gate
            .admitted_epoch()
    }

    fn set_reader_gate(&self, gate: ReaderGate) {
        self.role_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reader_gate = gate;
    }

    async fn bind_root_policy_bridge(
        self: &Arc<Self>,
        act: &mut ActivationState,
    ) -> std::result::Result<(), ConnectError> {
        if act.root_policy_bridge.is_some() {
            return Ok(());
        }
        let sock = self.layout.root.join("policy-bridge.sock");
        let stop = self.process_stop.child_token();
        let task = PolicyBridgeServer::bind(&sock, self.clone(), stop.clone()).map_err(|err| {
            ConnectError::failed_precondition(format!(
                "bind root policy-bridge socket failed: {err}"
            ))
        })?;
        act.root_policy_bridge = Some((stop, task));
        Ok(())
    }

    async fn unbind_root_policy_bridge(act: &mut ActivationState) {
        if let Some((stop, task)) = act.root_policy_bridge.take() {
            stop.cancel();
            let _ = task.await;
        }
    }

    async fn is_job_handoff_adoptable(&self, job_key: &JobKey) -> bool {
        if job_key.namespace != "trove" {
            return false;
        }
        match self
            .current_management()
            .store
            .job_binding_info(&job_key.command_id)
            .await
        {
            Ok(Some(info)) => info.is_handoff_adoptable(),
            _ => false,
        }
    }

    fn register_tracked_transfer(&self, state: &TransferState) {
        let tracked = TrackedTransfer::from_state(&self.layout.root, state);
        self.active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(tracked.transfer_id.clone(), tracked);
    }

    fn register_spawning_transfer(
        &self,
        spec: &TransferSpec,
        target_key: &str,
        socket_path: &Path,
    ) {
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
        if route.engine_pid.is_none()
            && route.engine_pgid.is_none()
            && route.directory.is_none()
            && route.extra_socket_dir.is_none()
            && route.remote_engine.is_none()
        {
            return;
        }
        let mut live_ids: BTreeSet<String> = self
            .active_transfers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .filter(|t| t.is_live() && t.job_key == job_key)
            .map(|t| t.transfer_id.clone())
            .collect();

        let transfers_dir = self.layout.root.join("transfers");
        if let Ok(scanned) = TransferRegistry::scan_live_async(transfers_dir.clone()).await {
            for state in scanned {
                if state.namespace == job_key.namespace && state.command_id == job_key.command_id {
                    live_ids.insert(state.transfer_id);
                }
            }
        }

        if live_ids.is_empty() {
            cleanup_detached_route(&route).await;
            return;
        }

        // Prefer supervisor-owned job-scoped refcounting whenever a supervisor is
        // configured (or when the route engine itself is managed by a supervisor).
        let target_supervisor = route
            .remote_engine
            .as_ref()
            .map(|remote| remote.supervisor_socket.clone())
            .or_else(|| {
                self.worker_supervisor_socket
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            });
        if let Some(sup_sock) = target_supervisor
            && let Ok(mut client) = WorkerSupervisorClient::connect(&sup_sock).await
            && client
                .attach_job_route(
                    job_key.namespace.clone(),
                    job_key.command_id.clone(),
                    route.clone(),
                    live_ids.iter().cloned().collect(),
                )
                .await
                .is_ok()
        {
            return;
        }

        // Direct-spawn (no supervisor) fallback: atomic flock-guarded job route
        // refcount file so ALL live workers for `job_key` share the proxy until the
        // very last dependent worker settles.
        let ns = job_key.namespace.clone();
        let cmd = job_key.command_id.clone();
        let route_for_reg = route.clone();
        match tokio::task::spawn_blocking(move || {
            JobRouteOwnerRegistry::register_job_route(
                &transfers_dir,
                &ns,
                &cmd,
                route_for_reg,
                live_ids,
            )
        })
        .await
        {
            Ok(Ok(None)) => {}
            Ok(Ok(Some(unused))) => cleanup_detached_route(&unused).await,
            Ok(Err(_)) | Err(_) => cleanup_detached_route(&route).await,
        }
    }

    async fn release_job_route_ref(&self, job_key: &JobKey, transfer_id: &str) {
        let sup_sock = self
            .worker_supervisor_socket
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(sock) = sup_sock
            && let Ok(mut client) = WorkerSupervisorClient::connect(&sock).await
        {
            let _ = client
                .release_job_route_ref(&job_key.namespace, &job_key.command_id, transfer_id)
                .await;
        }

        let transfers_dir = self.layout.root.join("transfers");
        let ns = job_key.namespace.clone();
        let cmd = job_key.command_id.clone();
        let tid = transfer_id.to_owned();
        if let Ok(Ok(released)) = tokio::task::spawn_blocking(move || {
            JobRouteOwnerRegistry::release_transfer_ref(&transfers_dir, &ns, &cmd, &tid)
        })
        .await
        {
            for lease in released {
                cleanup_detached_route(&lease).await;
            }
        }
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
        let active_supervisor_socket = self
            .worker_supervisor_socket
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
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
            active_supervisor_socket,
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
            let spawned = client.spawn_transfer(spec.clone()).await.map_err(|e| {
                Error::Connect(Arc::new(ConnectError::failed_precondition(e.to_string())))
            })?;
            Ok(spawned.socket_path)
        } else {
            TransferWorker::spawn_detached(spec)
                .await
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

        // Dynamic fallback: inspect `plugin-versions.json` using trove-management's
        // authoritative index decoder for runtime-activated releases.
        let Some(plugins_file) = self.config.plugins_file.clone() else {
            return Err(weft_ingest::Error::Invalid(
                "detached transfer plugin endpoint not configured",
            ));
        };
        let versions_file = self.layout.root.join("plugin-versions.json");
        let target_plugin = plugin_id.to_owned();
        let target_artifact = artifact.to_owned();
        let loaded = tokio::task::spawn_blocking(move || {
            resolve_release_transfer_endpoint(
                &plugins_file,
                &versions_file,
                &target_plugin,
                &target_artifact,
            )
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

    async fn resolve_executor_binary(
        &self,
        executor: &str,
    ) -> weft_ingest::Result<Option<PathBuf>> {
        if executor == "builtin" {
            return Ok(None);
        }
        let Some(plugins_file) = self.config.plugins_file.clone() else {
            return Err(weft_ingest::Error::Invalid(
                "detached transfer executor plugins file not configured",
            ));
        };
        let version = executor.to_owned();
        let loaded = tokio::task::spawn_blocking(move || {
            trove_host::startup_plugins::load_nas_executor_binary(&plugins_file, &version)
        })
        .await
        .map_err(|_| weft_ingest::Error::Invalid("executor resolver task failed"))?
        .map_err(|_| weft_ingest::Error::Invalid("pinned executor release not available"))?;
        Ok(Some(loaded))
    }

    async fn fence_all_readonly(&self) -> std::result::Result<(), ConnectError> {
        self.platform.set_writer_fence(WriterFence::ReadOnly);
        self.file_store.set_writer_fence(FileWriterFence::ReadOnly);
        self.owner
            .storage(|store| {
                Box::pin(async move {
                    store.set_writer_fence(WriterFence::ReadOnly);
                    Ok(())
                })
            })
            .await?;
        Ok(())
    }

    async fn rollback_failed_promote(
        &self,
        act: &mut ActivationState,
        prev_role: HostRole,
        prev_reader_gate: ReaderGate,
    ) {
        self.clear_tracked_transfers();
        Self::unbind_root_policy_bridge(act).await;
        if let Some(handle) = &act.transport_handle {
            handle.unbind_root_management().await;
        }
        let _ = deactivate_ingest_writer_for_handoff(self.ingest.clone()).await;
        let management = self.current_management();
        if matches!(
            management.owner_lifecycle(),
            trove_management::OwnerLifecycle::Active { .. }
        ) {
            let _ = management.demote_owner().await;
        }
        let _ = self.fence_all_readonly().await;
        let _ = self.layout.release_exclusive();
        self.health_state.is_active.store(false, Ordering::Release);
        self.health_state
            .standby_ready
            .store(prev_role == HostRole::Standby, Ordering::Release);
        let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
        st.role = prev_role;
        st.reader_gate = prev_reader_gate;
        st.standby_ready = prev_role == HostRole::Standby;
    }

    pub(super) async fn promote_internal(
        self: &Arc<Self>,
        expected_prev_epoch: Option<u64>,
        previous_holder_id: Option<String>,
    ) -> std::result::Result<HostStatus, ConnectError> {
        let _guard = self.lifecycle.lock().await;
        let (prev_role, prev_reader_gate) = {
            let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.role == HostRole::Active {
                return Err(ConnectError::failed_precondition("host is already active"));
            }
            (st.role, st.reader_gate)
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

        // Reacquiring our own lease succeeds, but PromoteGuard must never
        // release a lock retained by an incomplete demotion.
        if prev_role == HostRole::Demoted && self.layout.holds_exclusive() {
            return Err(ConnectError::failed_precondition(
                "finish demotion before promoting a host that retained its lock",
            ));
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

        // RAII guard ensures host.lock + fences + reader gate are ALWAYS released/reset
        // on any early `?` error or future cancellation unless `promote_guard.commit()` runs.
        let mut promote_guard = PromoteGuard::new(self.clone(), prev_role, prev_reader_gate);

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
            let _ = self.fence_all_readonly().await;
            return Err(error);
        }

        // Step 4: Atomically advance CAS `<cas_root>/writer.epoch`.
        let cas_store = self.file_store.clone();
        let holder = self.instance_id.clone();
        let cas_advance =
            tokio::task::spawn_blocking(move || match cas_store.read_writer_epoch() {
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
            let _ = self.fence_all_readonly().await;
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
                    act.media.as_ref().map(|media| {
                        crate::transport::MediaConsumer::Rolling(media.consumer.subscribe())
                    }),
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
            if !activated_fresh_routes && let Some(routes) = &act.active_routes {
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

            // Step 8: Adopt PG job leases (including secondary takeover reclaim),
            // propagate rotated claim credentials to every surviving worker with strict
            // error checking, and register live/ready workers in `self.active_transfers`
            // BEFORE activating Management so `DetachedFileReader` re-attaches immediately.
            let (adopted_claims, adopted_transfers) = self
                .adopt_job_leases_for_transfers(
                    attached_transfers,
                    new_epoch,
                    previous_holder_id.as_deref(),
                )
                .await?;
            let adopted_count = adopted_transfers.len();
            self.replace_tracked_transfers(&adopted_transfers);

            // Step 9: Bind `<data_root>/policy-bridge.sock` strictly under `host.lock`
            // and open the internal `ReaderGate::Activating { epoch: new_epoch }` gate
            // BEFORE activating Management and dispatching recovery executions. External
            // `HostRole::Active` / health readiness stays unpublished until activation completes.
            self.bind_root_policy_bridge(&mut act).await?;
            self.set_reader_gate(ReaderGate::Activating { epoch: new_epoch });

            // Step 10: Activate Management with all adopted live JobClaims (Management
            // applies `SUBSCRIBED_MEMBER_EXCLUSION` on every resumed execution via
            // `start_adopted_resumable`).
            let management = self.current_management();
            management
                .activate_owner_with_adopted(&self.config.workspace_id, new_epoch, adopted_claims)
                .await
                .map_err(|e| ConnectError::new(e.code(), format!("activate_owner failed: {e}")))?;

            self.finish_activation(&mut act, management, new_epoch)
                .await?;
            Ok(adopted_count)
        }
        .await;

        let adopted_count = match activate_result {
            Ok(count) => count,
            Err(error) => {
                self.rollback_failed_promote(&mut act, prev_role, prev_reader_gate)
                    .await;
                promote_guard.commit(); // Rollback already completed under the lifecycle lock.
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
            st.reader_gate = ReaderGate::Active { epoch: new_epoch };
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

    async fn settle_published_or_obsolete_worker(
        &self,
        job_key: &JobKey,
        transfer: &TransferState,
        writer_epoch: u64,
        ack_if_ready: bool,
    ) -> std::result::Result<(), ConnectError> {
        if let Ok(mut conn) = TransferClient::connect(&transfer.socket_path).await {
            let res = if ack_if_ready && transfer.state == TransferPhase::ReadyToPublish {
                conn.ack_published(writer_epoch).await
            } else {
                conn.cancel(writer_epoch).await
            };
            if let Err(TransferError::Fenced { message, .. }) = res {
                return Err(ConnectError::failed_precondition(message));
            }
        }
        let manifest_path = self
            .layout
            .root
            .join("transfers")
            .join(format!("{}.json", transfer.transfer_id));
        let _ = fs::remove_file(&manifest_path);
        self.release_job_route_ref(job_key, &transfer.transfer_id)
            .await;
        Ok(())
    }

    async fn load_published_target_keys(
        &self,
        job_key: &JobKey,
    ) -> std::result::Result<BTreeSet<String>, ConnectError> {
        let jobs = self.ingest.jobs();
        let mut published = BTreeSet::new();
        let mut after = String::new();
        let page_limit = weft_ingest::jobs::MAX_PAGE;
        loop {
            match jobs.published_files(job_key, &after, page_limit).await {
                Ok(page) => {
                    if page.is_empty() {
                        break;
                    }
                    let full = page.len() == page_limit as usize;
                    for target in page {
                        after = target.key.clone();
                        if target.item_id.is_some() || target.excluded {
                            published.insert(target.key);
                        }
                    }
                    if !full {
                        break;
                    }
                }
                Err(JobError::Fenced) => {
                    return Err(ConnectError::failed_precondition(
                        "published target query fenced during transfer adoption",
                    ));
                }
                Err(JobError::NotFound) => break,
                Err(err) => {
                    return Err(ConnectError::unavailable(format!(
                        "published target query failed during transfer adoption: {err}"
                    )));
                }
            }
        }
        Ok(published)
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
                    TransferPhase::Starting
                        | TransferPhase::Running
                        | TransferPhase::ReadyToPublish
                ) {
                    candidates
                        .entry(summary.transfer_id)
                        .or_insert_with(|| (summary.socket_path, None));
                }
            }
        }

        let mut attached_raw = Vec::new();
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
                    TransferPhase::Starting
                        | TransferPhase::Running
                        | TransferPhase::ReadyToPublish
                )
            {
                attached_raw.push(state);
            }
        }

        // Group attached workers by JobKey so we can:
        // 1) Immediately settle any worker whose target is ALREADY durably published
        //    (REGARDLESS of whether the overall job is Running or Completed!).
        // 2) Reject & cancel orphaned workers belonging to non-adoptable jobs
        //    (captures / explicit starts with nonempty context_json) so they are
        //    never added to `adopted_job_keys` and never have claims rotated.
        let mut grouped: BTreeMap<JobKey, Vec<TransferState>> = BTreeMap::new();
        for state in attached_raw {
            let key = JobKey {
                namespace: state.namespace.clone(),
                command_id: state.command_id.clone(),
            };
            grouped.entry(key).or_default().push(state);
        }

        let jobs = self.ingest.jobs();
        let mut protected_stages = BTreeSet::new();
        let mut adopted_job_keys = BTreeSet::new();
        let mut attached_list = Vec::new();

        for (job_key, transfers) in grouped {
            let adoptable = self.is_job_handoff_adoptable(&job_key).await;
            let record_opt = match jobs.query(&job_key).await {
                Ok(record) => Some(record),
                Err(JobError::Fenced) => {
                    return Err(ConnectError::failed_precondition(
                        "job query fenced during transfer scan",
                    ));
                }
                Err(JobError::NotFound) => None,
                Err(err) => {
                    return Err(ConnectError::unavailable(format!(
                        "job query failed during transfer scan: {err}"
                    )));
                }
            };
            let published_keys = if record_opt.is_some() {
                self.load_published_target_keys(&job_key).await?
            } else {
                BTreeSet::new()
            };

            let mut any_notified = false;
            for state in transfers {
                let target_published = if let Some(record) = record_opt.as_ref() {
                    (!state.target_key.is_empty() && published_keys.contains(&state.target_key))
                        || self
                            .is_target_durably_published(&job_key, record, &state)
                            .await?
                } else {
                    false
                };

                if target_published {
                    if !any_notified {
                        self.owner.notify_storage_changed().await?;
                        any_notified = true;
                    }
                    self.settle_published_or_obsolete_worker(&job_key, &state, writer_epoch, true)
                        .await?;
                    continue;
                }

                if !adoptable
                    || record_opt
                        .as_ref()
                        .is_none_or(is_terminal_unsuccessful_compacted_record)
                {
                    self.settle_published_or_obsolete_worker(&job_key, &state, writer_epoch, false)
                        .await?;
                    continue;
                }

                adopted_job_keys.insert(job_key.clone());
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

    /// Group surviving transfers by `JobKey`, settle any already-published member
    /// workers regardless of overall job state, adopt or reclaim (with verified
    /// `ExpectedClaimPrecondition`) each adoptable job's PostgreSQL lease,
    /// record a secret-free handoff journal across `update_lease`, and verify
    /// every live worker accepts `update_lease`.
    async fn adopt_job_leases_for_transfers(
        &self,
        attached_list: Vec<TransferState>,
        writer_epoch: u64,
        verified_prev_holder: Option<&str>,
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
            if !self.is_job_handoff_adoptable(&job_key).await {
                for transfer in &transfers {
                    self.settle_published_or_obsolete_worker(
                        &job_key,
                        transfer,
                        writer_epoch,
                        false,
                    )
                    .await?;
                }
                continue;
            }

            // Re-verify published target receipts across ALL job states (including
            // Running multi-item jobs) so no published member worker can ever leak.
            let record_opt = match jobs.query(&job_key).await {
                Ok(record) => Some(record),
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
            };
            let published_keys = if record_opt.is_some() {
                self.load_published_target_keys(&job_key).await?
            } else {
                BTreeSet::new()
            };

            let mut unsettled = Vec::with_capacity(transfers.len());
            let mut notified = false;
            for transfer in transfers {
                let target_published = if let Some(record) = record_opt.as_ref() {
                    (!transfer.target_key.is_empty()
                        && published_keys.contains(&transfer.target_key))
                        || self
                            .is_target_durably_published(&job_key, record, &transfer)
                            .await?
                } else {
                    false
                };
                if target_published {
                    if !notified {
                        self.owner.notify_storage_changed().await?;
                        notified = true;
                    }
                    self.settle_published_or_obsolete_worker(
                        &job_key,
                        &transfer,
                        writer_epoch,
                        true,
                    )
                    .await?;
                } else {
                    unsettled.push(transfer);
                }
            }

            if record_opt
                .as_ref()
                .is_none_or(is_terminal_unsuccessful_compacted_record)
            {
                for transfer in &unsettled {
                    self.settle_published_or_obsolete_worker(
                        &job_key,
                        transfer,
                        writer_epoch,
                        false,
                    )
                    .await?;
                }
                continue;
            }

            let Some(primary) = unsettled.first() else {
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
                        for transfer in &unsettled {
                            let target_published = self
                                .is_target_durably_published(&job_key, &record, transfer)
                                .await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                                self.settle_published_or_obsolete_worker(
                                    &job_key,
                                    transfer,
                                    writer_epoch,
                                    true,
                                )
                                .await?;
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
                        // Secondary takeover after an interrupted handoff (an intermediate
                        // host crashed between PG lease rotation and worker `update_lease`).
                        // Build an exact `ExpectedClaimPrecondition` from the persisted
                        // handoff journal or a verified PG claim snapshot matching the
                        // proven previous holder / worker claim holder.
                        let journal_entry =
                            HandoffJournal::find(&self.layout.root, &job_key, primary.attempt);
                        let expected_precondition: Option<ExpectedClaimPrecondition> = if let Some(
                            entry,
                        ) =
                            journal_entry
                            && (entry.writer_epoch < writer_epoch
                                || (entry.writer_epoch == writer_epoch
                                    && entry.worker_id == self.instance_id))
                        {
                            Some(ExpectedClaimPrecondition {
                                worker_id: entry.worker_id,
                                revision: entry.revision,
                            })
                        } else {
                            match jobs.current_claim_snapshot(&job_key).await {
                                Ok(Some(snap))
                                    if snap.attempt == primary.attempt
                                        && (verified_prev_holder
                                            .is_some_and(|h| h == snap.worker_id)
                                            || (!primary.claim_worker_id.is_empty()
                                                && snap.worker_id == primary.claim_worker_id)) =>
                                {
                                    Some(snap.precondition())
                                }
                                Ok(_) => None,
                                Err(JobError::Fenced) => {
                                    return Err(ConnectError::failed_precondition(
                                        "current claim snapshot fenced during transfer adoption",
                                    ));
                                }
                                Err(err) => {
                                    return Err(ConnectError::unavailable(format!(
                                        "current claim snapshot failed during transfer adoption: {err}"
                                    )));
                                }
                            }
                        };

                        if let Some(precondition) = expected_precondition {
                            match jobs
                                .reclaim_interrupted_handoff_lease(
                                    &job_key,
                                    primary.attempt,
                                    &precondition,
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
                        } else {
                            None
                        }
                    }
                    Ok(record) if is_terminal_unsuccessful_compacted_record(&record) => {
                        for transfer in &unsettled {
                            let target_published = self
                                .is_target_durably_published(&job_key, &record, transfer)
                                .await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                            }
                            self.settle_published_or_obsolete_worker(
                                &job_key,
                                transfer,
                                writer_epoch,
                                target_published,
                            )
                            .await?;
                        }
                        None
                    }
                    Ok(JobRecord::Full(snapshot)) if snapshot.state == JobState::Cancelled => {
                        for transfer in &unsettled {
                            self.settle_published_or_obsolete_worker(
                                &job_key,
                                transfer,
                                writer_epoch,
                                false,
                            )
                            .await?;
                        }
                        None
                    }
                    Ok(_) => {
                        // Keep any unacknowledged `ReadyToPublish` worker tracked so a
                        // paused/failed job retry can seal/publish and acknowledge it.
                        for transfer in &unsettled {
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
                Err(JobError::Invalid(reason)) => match jobs.query(&job_key).await {
                    Ok(record) if is_terminal_unsuccessful_compacted_record(&record) => {
                        for transfer in &unsettled {
                            let target_published = self
                                .is_target_durably_published(&job_key, &record, transfer)
                                .await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                            }
                            self.settle_published_or_obsolete_worker(
                                &job_key,
                                transfer,
                                writer_epoch,
                                target_published,
                            )
                            .await?;
                        }
                        None
                    }
                    Ok(record) if record.state() == JobState::Completed => {
                        for transfer in &unsettled {
                            let target_published = self
                                .is_target_durably_published(&job_key, &record, transfer)
                                .await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                                self.settle_published_or_obsolete_worker(
                                    &job_key,
                                    transfer,
                                    writer_epoch,
                                    true,
                                )
                                .await?;
                            } else if transfer.state == TransferPhase::ReadyToPublish {
                                tracked_states.push(transfer.clone());
                            }
                        }
                        None
                    }
                    Ok(JobRecord::Full(snapshot))
                        if reason == "job details are compacting or compacted"
                            && matches!(snapshot.state, JobState::Failed | JobState::Cancelled) =>
                    {
                        let record = JobRecord::Full(snapshot);
                        for transfer in &unsettled {
                            let target_published = self
                                .is_target_durably_published(&job_key, &record, transfer)
                                .await?;
                            if target_published {
                                self.owner.notify_storage_changed().await?;
                            }
                            self.settle_published_or_obsolete_worker(
                                &job_key,
                                transfer,
                                writer_epoch,
                                target_published,
                            )
                            .await?;
                        }
                        None
                    }
                    Ok(_) => {
                        return Err(ConnectError::unavailable(format!(
                            "job lease adoption failed: {}",
                            JobError::Invalid(reason)
                        )));
                    }
                    Err(JobError::Fenced) => {
                        return Err(ConnectError::failed_precondition(
                            "job query fenced during transfer adoption",
                        ));
                    }
                    Err(JobError::NotFound) => {
                        for transfer in &unsettled {
                            self.settle_published_or_obsolete_worker(
                                &job_key,
                                transfer,
                                writer_epoch,
                                false,
                            )
                            .await?;
                        }
                        None
                    }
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
                // Record secret-free handoff journal BEFORE propagating rotated lease
                // credentials to workers so a crash mid-propagation leaves an exact
                // `ExpectedClaimPrecondition` for the next takeover.
                HandoffJournal::record(
                    &self.layout.root,
                    HandoffJournalEntry {
                        namespace: job_key.namespace.clone(),
                        command_id: job_key.command_id.clone(),
                        attempt: adopted_claim.snapshot().attempt,
                        worker_id: self.instance_id.clone(),
                        revision: adopted_claim.snapshot().revision,
                        writer_epoch,
                    },
                );

                let claim_token = adopted_claim.lease_proof().token;
                for transfer in unsettled {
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
                HandoffJournal::remove(&self.layout.root, &job_key);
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
        match JobStore::target_connection(self.platform.connection(), job_key, &transfer.target_key)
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

    /// Both an explicit resume and a failed handoff must reconcile the same
    /// transfers before reopening Management and admitting media imports.
    async fn resume_writer(
        self: &Arc<Self>,
        act: &mut ActivationState,
        my_epoch: u64,
    ) -> std::result::Result<usize, ConnectError> {
        // Always reload committed route catalog from PostgreSQL before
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
            .adopt_job_leases_for_transfers(attached_transfers, my_epoch, Some(&self.instance_id))
            .await?;
        let count = adopted_transfers.len();
        self.replace_tracked_transfers(&adopted_transfers);

        // Open the internal ReaderGate & bind root PolicyBridge BEFORE
        // Management dispatches recovery executions; publish external
        // HostRole::Active / health readiness only after resume succeeds.
        self.bind_root_policy_bridge(act).await?;
        self.set_reader_gate(ReaderGate::Activating { epoch: my_epoch });

        let management = self.current_management();
        management.install_adopted_claims(adopted_claims);
        management
            .resume_from_handoff(&self.config.workspace_id)
            .await
            .map_err(|e| ConnectError::new(e.code(), format!("resume_from_handoff failed: {e}")))?;
        self.finish_activation(act, management, my_epoch).await?;
        Ok(count)
    }

    /// Restore Active ownership after a non-fenced error inside `handoff_prepare`
    /// by running full transfer reconciliation, lease adoption/reclaim, and
    /// Management recovery redispatch (or demoting cleanly if ownership was fenced).
    async fn unwind_failed_handoff_prepare(&self, my_epoch: u64) {
        // Verify PG ownership before restoring Active fences; if another host took over,
        // demote cleanly instead of re-arming a stale epoch.
        match self.authoritative_pg_epoch().await {
            Ok((pg_epoch, pg_holder)) if pg_epoch == my_epoch && pg_holder == self.instance_id => {}
            _ => {
                self.fail_closed_after_handoff().await;
                return;
            }
        }
        if !self.layout.holds_exclusive() {
            let layout = self.layout.clone();
            let reacquired = tokio::task::spawn_blocking(move || layout.acquire_exclusive())
                .await
                .ok()
                .and_then(Result::ok)
                .is_some();
            if !reacquired {
                self.fail_closed_after_handoff().await;
                return;
            }
        }

        let mut act = self.activation.lock().await;
        let restored: std::result::Result<usize, ConnectError> = async {
            let this = self
                .self_weak
                .get()
                .and_then(std::sync::Weak::upgrade)
                .ok_or_else(|| ConnectError::failed_precondition("rolling controller closed"))?;
            let (epoch, holder) = self.authoritative_pg_epoch().await?;
            if epoch != my_epoch || holder != self.instance_id {
                return Err(ConnectError::failed_precondition(
                    "writer changed during handoff recovery",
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
            deactivate_ingest_writer_for_handoff(self.ingest.clone())
                .await
                .map_err(|_| {
                    ConnectError::failed_precondition("ingest pause failed during handoff recovery")
                })?;
            this.resume_writer(&mut act, my_epoch).await
        }
        .await;
        let tracked_count = match restored {
            Ok(count) => count,
            Err(error) => {
                tracing::warn!(target: "trove::nas", code = error.code.as_str(), "writer recovery failed after handoff");
                drop(act);
                self.fail_closed_after_handoff().await;
                return;
            }
        };
        self.health_state.is_active.store(true, Ordering::Release);
        {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.role = HostRole::Active;
            st.reader_gate = ReaderGate::Active { epoch: my_epoch };
            st.drained_cleanly = false;
            st.adopted_transfers = tracked_count as u64;
        }
    }

    // Called under lifecycle. A failed join still consumes the old driver.
    // Leave recovery to resume(), which verifies the persisted writer both
    // before and under host.lock before launching a new consumer generation.
    async fn drain_media_for_handoff(&self) -> std::result::Result<(), ConnectError> {
        if let Err(error) = self.drain_media().await {
            self.fail_closed_after_handoff().await;
            return Err(nas_err_to_connect(error));
        }
        Ok(())
    }

    async fn fail_closed_after_handoff(&self) {
        if let Err(error) = self.finish_demotion(false).await {
            tracing::warn!(target: "trove::nas", code = error.code.as_str(),
                "failed to finish demotion after handoff failure");
        }
    }

    async fn finish_demotion(&self, clean: bool) -> std::result::Result<(), ConnectError> {
        self.health_state.is_active.store(false, Ordering::Release);
        self.health_state
            .standby_ready
            .store(false, Ordering::Release);
        // Detach live transfers before closing their reader gate. Even if the
        // detach fails, revoke ownership and fence writes before returning.
        let ingest = deactivate_ingest_writer_for_handoff(self.ingest.clone()).await;
        {
            let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
            st.role = HostRole::Demoted;
            st.reader_gate = ReaderGate::Closed;
            st.standby_ready = false;
            st.drained_cleanly = false;
            st.adopted_transfers = 0;
        }
        {
            let mut act = self.activation.lock().await;
            Self::unbind_root_policy_bridge(&mut act).await;
            if let Some(handle) = &act.transport_handle {
                handle.unbind_root_management().await;
            }
        }
        let owner = self.current_management().demote_owner().await;
        self.clear_tracked_transfers();
        let fenced = self.fence_all_readonly().await;

        // Retain host.lock on incomplete teardown. A retry can finish the
        // drain without admitting another writer in the meantime.
        ingest.map_err(|e| {
            ConnectError::failed_precondition(format!(
                "ingest deactivate_writer_for_handoff failed: {e}"
            ))
        })?;
        owner.map_err(|e| ConnectError::new(e.code(), format!("demote_owner failed: {e}")))?;
        fenced?;
        let layout = self.layout.clone();
        tokio::task::spawn_blocking(move || layout.release_exclusive())
            .await
            .map_err(|_| ConnectError::internal("root lock release worker failed"))?
            .map_err(nas_err_to_connect)?;
        self.role_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drained_cleanly = clean;
        Ok(())
    }

    /// Graceful host shutdown cleanup of rolling-owned resources (never terminates
    /// detached `TransferWorker` processes).
    pub(super) async fn close_rolling(&self) -> Result<()> {
        let mut act = self.activation.lock().await;
        self.set_reader_gate(ReaderGate::Closed);
        self.clear_tracked_transfers();
        Self::unbind_root_policy_bridge(&mut act).await;
        if let Some((stop, task)) = act.slot_policy_bridge.take() {
            stop.cancel();
            let _ = task.await;
        }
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

    async fn execute_direct_lease_read(
        &self,
        executor: &str,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> weft_ingest::Result<DetachedReadResult> {
        // Hold the canonical stage lock so no detached worker can write the same
        // `.part`/`.chunks` concurrently.
        let lock_path = stage_lock_path(&self.layout.root, &req.stage_name);
        let stage_lock =
            acquire_stage_lock(&lock_path).map_err(|_| weft_ingest::Error::ProviderLost)?;

        let handle = self
            .current_management()
            .pinned_plugin_handle(executor, &req.plugin_id, &req.artifact)
            .await
            .map_err(|_| weft_ingest::Error::ProviderLost)?;

        let version = req.target.version.clone();
        let read_start = req.read_start;
        let expected_size = req.expected_size;
        let max_file_bytes = req.max_file_bytes;
        let stage_path = req.stage_dir.join(&req.stage_name);
        let chunks_path = stage_path.with_extension("chunks");
        let call_timeout = self.config.ingest().call_timeout;

        let read_request = ReadRequest {
            target: Some(req.target).into(),
            offset: read_start,
            length: expected_size.map(|size| size.saturating_sub(read_start)),
            context: req.context,
            ..Default::default()
        };

        let mut stream = tokio::select! {
            biased;
            _ = cancel_stop.cancelled() => {
                req.attempt.cancel();
                drop(stage_lock);
                return Err(weft_ingest::Error::Cancelled);
            }
            _ = handoff_stop.cancelled() => {
                req.attempt.cancel();
                drop(stage_lock);
                return Err(weft_ingest::Error::HandedOff);
            }
            _ = self.process_stop.cancelled() => {
                req.attempt.cancel();
                drop(stage_lock);
                return Err(weft_ingest::Error::HandedOff);
            }
            res = handle.read_when_ready(&req.attempt, read_request, call_timeout) => {
                match res {
                    Ok(stream) => stream,
                    Err(err) => {
                        drop(stage_lock);
                        return Err(weft_ingest::Error::Provider(err));
                    }
                }
            }
        };

        let writer = match DirectStageWriter::open(
            req.stage_dir,
            req.stage_name,
            req.target_key,
            version,
            expected_size,
            read_start,
        )
        .await
        {
            Ok(writer) => writer,
            Err(err) => {
                req.attempt.cancel();
                let _ = stream.cancel_and_wait().await;
                drop(stage_lock);
                return Err(err);
            }
        };

        let mut bytes = read_start;
        let mut complete = false;
        let mut last_checkpoint_bytes = read_start;
        let mut last_checkpoint_time = Instant::now();

        let stream_res: weft_ingest::Result<()> = loop {
            let next = tokio::select! {
                biased;
                _ = cancel_stop.cancelled() => {
                    req.attempt.cancel();
                    break Err(weft_ingest::Error::Cancelled);
                }
                _ = handoff_stop.cancelled() => {
                    req.attempt.cancel();
                    break Err(weft_ingest::Error::HandedOff);
                }
                _ = self.process_stop.cancelled() => {
                    req.attempt.cancel();
                    break Err(weft_ingest::Error::HandedOff);
                }
                msg = stream.message() => msg,
            };
            match next {
                Ok(Some(frame)) => {
                    if complete || frame.offset != bytes {
                        req.attempt.cancel();
                        break Err(weft_ingest::Error::SourceChanged);
                    }
                    if !frame.data.is_empty() {
                        let Some(next_bytes) = bytes.checked_add(frame.data.len() as u64) else {
                            req.attempt.cancel();
                            break Err(weft_ingest::Error::SourceChanged);
                        };
                        if next_bytes > max_file_bytes {
                            req.attempt.cancel();
                            break Err(weft_ingest::Error::Job(JobError::FileSizeLimit {
                                observed: next_bytes,
                                limit: max_file_bytes,
                            }));
                        }
                        if expected_size.is_some_and(|size| next_bytes > size) {
                            req.attempt.cancel();
                            break Err(weft_ingest::Error::SourceChanged);
                        }
                        if let Err(err) = writer.write(frame.data).await {
                            req.attempt.cancel();
                            break Err(err);
                        }
                        bytes = next_bytes;
                        on_bytes(bytes);
                        let crossed_bytes =
                            bytes / CHECKPOINT_BYTES > last_checkpoint_bytes / CHECKPOINT_BYTES;
                        let crossed_time =
                            last_checkpoint_time.elapsed() >= DIRECT_CHECKPOINT_INTERVAL;
                        if crossed_bytes || crossed_time {
                            if let Err(err) = writer.request_sync().await {
                                req.attempt.cancel();
                                break Err(err);
                            }
                            last_checkpoint_bytes = bytes;
                            last_checkpoint_time = Instant::now();
                        }
                    }
                    complete = frame.complete;
                }
                Ok(None) => break Ok(()),
                Err(error) => break Err(weft_ingest::Error::Provider(error)),
            }
        };

        let cleanup_res = stream
            .cancel_and_wait()
            .await
            .map_err(weft_ingest::Error::Provider);

        if let Err(err) = stream_res {
            writer.sync_and_stop().await;
            if is_untrusted_ingest_error(&err) {
                discard_untrusted_direct_stage(&stage_path, &chunks_path, read_start);
            }
            drop(stage_lock);
            return Err(err);
        }
        if let Err(err) = cleanup_res {
            writer.sync_and_stop().await;
            if is_untrusted_ingest_error(&err) {
                discard_untrusted_direct_stage(&stage_path, &chunks_path, read_start);
            }
            drop(stage_lock);
            return Err(err);
        }
        if !complete || expected_size.is_some_and(|size| bytes != size) {
            writer.sync_and_stop().await;
            discard_untrusted_direct_stage(&stage_path, &chunks_path, read_start);
            drop(stage_lock);
            return Err(weft_ingest::Error::SourceChanged);
        }

        let finalized = match writer.finish().await {
            Ok(finalized) => finalized,
            Err(err) => {
                drop(stage_lock);
                return Err(err);
            }
        };
        if let Some(expected) = expected_size
            && finalized.size != expected
        {
            discard_untrusted_direct_stage(&stage_path, &chunks_path, read_start);
            drop(stage_lock);
            return Err(weft_ingest::Error::SourceChanged);
        }
        drop(stage_lock);

        Ok(DetachedReadResult {
            transfer_id: format!("direct-{}", uuid::Uuid::now_v7()),
            stage_path,
            size: finalized.size,
            sha256: finalized.sha256,
        })
    }
}

impl PolicyBridgeHandler for RollingController {
    fn handle(&self, request: PolicyBridgeRequest) -> BoxFuture<'_, PolicyBridgeResponse> {
        Box::pin(async move {
            let Some(active_epoch) = self.reader_admitted_epoch() else {
                return PolicyBridgeResponse::Fenced {
                    message: "host is not admitting detached reads".into(),
                };
            };
            if !self.layout.holds_exclusive() {
                return PolicyBridgeResponse::Fenced {
                    message: "host does not hold exclusive writer lock".into(),
                };
            }

            let req_epoch = match &request {
                PolicyBridgeRequest::AdmitRead { epoch, .. }
                | PolicyBridgeRequest::ObserveReadFailure { epoch, .. } => *epoch,
            };
            if req_epoch != active_epoch {
                return PolicyBridgeResponse::Fenced {
                    message: format!(
                        "policy bridge epoch {req_epoch} fenced against active epoch {active_epoch}"
                    ),
                };
            }

            let management = self.current_management();
            match request {
                PolicyBridgeRequest::AdmitRead {
                    account_id,
                    provider_id,
                    branch_id,
                    transfer_id,
                    ..
                } => {
                    match management
                        .admit_detached_read(
                            &branch_id,
                            &provider_id,
                            account_id.as_deref(),
                            Some(&transfer_id),
                        )
                        .await
                    {
                        Ok(()) => PolicyBridgeResponse::Admitted,
                        Err(err) => {
                            let msg = err.message.as_deref().unwrap_or("");
                            if err.code == ErrorCode::FailedPrecondition
                                && (msg.contains("fenced") || msg.contains("not active"))
                            {
                                PolicyBridgeResponse::Fenced {
                                    message: msg.to_owned(),
                                }
                            } else {
                                PolicyBridgeResponse::Denied {
                                    error: SerializedConnectError::from_connect_error(&err),
                                }
                            }
                        }
                    }
                }
                PolicyBridgeRequest::ObserveReadFailure {
                    account_id,
                    provider_id,
                    branch_id,
                    error,
                    ..
                } => {
                    let rpc = error.to_connect_error();
                    match management
                        .observe_detached_read_failure(
                            &branch_id,
                            &provider_id,
                            account_id.as_deref(),
                            &rpc,
                        )
                        .await
                    {
                        Ok(()) => PolicyBridgeResponse::Observed,
                        Err(err) => {
                            let msg = err.message.as_deref().unwrap_or("");
                            if err.code == ErrorCode::FailedPrecondition
                                && (msg.contains("fenced") || msg.contains("not active"))
                            {
                                PolicyBridgeResponse::Fenced {
                                    message: msg.to_owned(),
                                }
                            } else {
                                PolicyBridgeResponse::Denied {
                                    error: SerializedConnectError::from_connect_error(&err),
                                }
                            }
                        }
                    }
                }
            }
        })
    }
}

enum DirectWriterCommand {
    Data(Vec<u8>),
    Sync,
    Finish,
    SyncAndStop,
}

struct DirectStageWriter {
    tx: tokio::sync::mpsc::Sender<DirectWriterCommand>,
    join:
        tokio::task::JoinHandle<weft_ingest::Result<Option<weft_ingest::disk::DetachedStagedFile>>>,
}

impl DirectStageWriter {
    async fn open(
        stage_dir: PathBuf,
        stage_name: String,
        target_key: String,
        source_version: String,
        expected_size: Option<u64>,
        read_start: u64,
    ) -> weft_ingest::Result<Self> {
        let writer = tokio::task::spawn_blocking(move || {
            DetachedStageWriter::open(
                &stage_dir,
                &stage_name,
                &target_key,
                &source_version,
                expected_size,
                read_start,
            )
        })
        .await
        .map_err(|err| weft_ingest::Error::Io(Arc::new(io::Error::other(err.to_string()))))??;

        let (tx, mut rx) = tokio::sync::mpsc::channel::<DirectWriterCommand>(4);
        let join = tokio::task::spawn_blocking(move || {
            let mut writer = writer;
            while let Some(cmd) = rx.blocking_recv() {
                match cmd {
                    DirectWriterCommand::Data(data) => writer.write_chunk(&data)?,
                    DirectWriterCommand::Sync => writer.sync_checkpoint()?,
                    DirectWriterCommand::Finish => return Ok(Some(writer.finish()?)),
                    DirectWriterCommand::SyncAndStop => {
                        let _ = writer.sync_checkpoint();
                        return Ok(None);
                    }
                }
            }
            let _ = writer.sync_checkpoint();
            Ok(None)
        });
        Ok(Self { tx, join })
    }

    async fn write(&self, data: Vec<u8>) -> weft_ingest::Result<()> {
        self.tx
            .send(DirectWriterCommand::Data(data))
            .await
            .map_err(|_| {
                weft_ingest::Error::Io(Arc::new(io::Error::other("direct stage writer stopped")))
            })
    }

    async fn request_sync(&self) -> weft_ingest::Result<()> {
        self.tx.send(DirectWriterCommand::Sync).await.map_err(|_| {
            weft_ingest::Error::Io(Arc::new(io::Error::other("direct stage writer stopped")))
        })
    }

    async fn finish(self) -> weft_ingest::Result<weft_ingest::disk::DetachedStagedFile> {
        self.tx
            .send(DirectWriterCommand::Finish)
            .await
            .map_err(|_| {
                weft_ingest::Error::Io(Arc::new(io::Error::other("direct stage writer stopped")))
            })?;
        drop(self.tx);
        let completed = self
            .join
            .await
            .map_err(|err| weft_ingest::Error::Io(Arc::new(io::Error::other(err.to_string()))))??;
        completed.ok_or(weft_ingest::Error::SourceChanged)
    }

    async fn sync_and_stop(self) {
        let _ = self.tx.send(DirectWriterCommand::SyncAndStop).await;
        drop(self.tx);
        let _ = self.join.await;
    }
}

fn is_untrusted_ingest_error(err: &weft_ingest::Error) -> bool {
    matches!(
        err,
        weft_ingest::Error::SourceChanged | weft_ingest::Error::Job(JobError::FileSizeLimit { .. })
    ) || matches!(
        err,
        weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(rpc))
            if rpc.code == ErrorCode::DataLoss
    )
}

fn discard_untrusted_direct_stage(stage_path: &Path, chunks_path: &Path, read_start: u64) {
    if read_start == 0 {
        let _ = fs::remove_file(stage_path);
        let _ = fs::remove_file(chunks_path);
        return;
    }
    let keep_chunks_len = (1 + read_start / CHUNK_SIZE as u64) * (blake3::OUT_LEN as u64);
    if let Ok(file) = fs::OpenOptions::new().write(true).open(chunks_path)
        && let Ok(meta) = file.metadata()
        && meta.len() > keep_chunks_len
    {
        let _ = file.set_len(keep_chunks_len);
        let _ = file.sync_all();
    }
    if let Ok(file) = fs::OpenOptions::new().write(true).open(stage_path)
        && let Ok(meta) = file.metadata()
        && meta.len() > read_start
    {
        let _ = file.set_len(read_start);
        let _ = file.sync_all();
    }
}

fn resolve_release_transfer_endpoint(
    plugins_file: &Path,
    versions_file: &Path,
    plugin_id: &str,
    artifact: &str,
) -> Option<(String, String, TransferPluginEndpoint)> {
    let index = PluginVersionIndex::read_file(versions_file).ok()?;
    let release = index.release_for(plugin_id, artifact)?;
    let (loaded_pid, loaded_art, endpoint) =
        trove_host::startup_plugins::load_nas_release_transfer_endpoint(plugins_file, release)
            .ok()?;
    if loaded_pid != plugin_id || loaded_art != artifact {
        return None;
    }
    Some((loaded_pid, loaded_art, endpoint))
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
            // Always check `cancel_stop` BEFORE `handoff_stop`: when
            // `can_detach_for_handoff` returns `false`, `weft-ingest` cancels
            // BOTH tokens and expects `Error::Cancelled`, not `Error::HandedOff`.
            if cancel_stop.is_cancelled() {
                return Err(weft_ingest::Error::Cancelled);
            }
            if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                return Err(weft_ingest::Error::HandedOff);
            }

            let Some(current_epoch) = self.reader_admitted_epoch() else {
                return Err(weft_ingest::Error::Fenced);
            };
            if !self.layout.holds_exclusive() {
                return Err(weft_ingest::Error::Fenced);
            }

            let binding_info = self
                .current_management()
                .store
                .job_binding_info(&req.job_key.command_id)
                .await
                .ok()
                .flatten();
            let executor = binding_info
                .as_ref()
                .map(|info| info.executor.clone())
                .unwrap_or_else(|| "builtin".to_owned());
            let branch_id = binding_info
                .as_ref()
                .map(|info| info.workspace_id.clone())
                .unwrap_or_else(|| self.config.workspace_id.clone());

            // When `req.target.release_lease_id != 0`, the target carries a retained
            // Describe lease bound to the originating executor instance's ephemeral
            // `lease_key`. Execute through this host's pinned `PluginHandle` directly
            // into `DetachedStageWriter` so `restore_target` consumes the lease cleanly.
            if req.target.release_lease_id != 0 {
                return self
                    .execute_direct_lease_read(&executor, req, on_bytes, handoff_stop, cancel_stop)
                    .await;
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
                let attach_deadline = Instant::now() + ATTACH_STARTING_TIMEOUT;
                loop {
                    if cancel_stop.is_cancelled() {
                        let _ = self.abort_transfer(&tracked.transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                        return Err(weft_ingest::Error::HandedOff);
                    }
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
                                break;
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
                                    self.release_job_route_ref(&req.job_key, &tracked.transfer_id)
                                        .await;
                                    return Err(err);
                                }
                            }
                        },
                        Err(_) => {
                            if let Some(err) = check_terminal_read_manifest(
                                &tracked.manifest_path,
                                req.max_file_bytes,
                            ) {
                                self.remove_tracked_transfer(&tracked.transfer_id);
                                self.release_job_route_ref(&req.job_key, &tracked.transfer_id)
                                    .await;
                                return Err(err);
                            }
                        }
                    }

                    if Instant::now() >= attach_deadline {
                        // Never drop tracking and spawn a fresh concurrent writer without
                        // positive settlement of the existing worker and stage lock.
                        self.abort_transfer(&tracked.transfer_id).await?;
                        return Err(weft_ingest::Error::ProviderLost);
                    }
                    tokio::select! {
                        biased;
                        _ = cancel_stop.cancelled() => {
                            let _ = self.abort_transfer(&tracked.transfer_id).await;
                            return Err(weft_ingest::Error::Cancelled);
                        }
                        _ = handoff_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                        _ = self.process_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                        _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                    }
                }
            }

            // Step 2: If no surviving worker exists, resolve the pinned plugin endpoint
            // and executor binary and spawn a constrained single-target `TransferWorker`.
            let (transfer_id, socket_path, manifest_path, mut client) = if let Some(attached) =
                attached_worker
            {
                attached
            } else {
                let endpoint = self
                    .resolve_plugin_endpoint(&req.plugin_id, &req.artifact)
                    .await?;
                let executor_binary = self.resolve_executor_binary(&executor).await?;
                let (child_target_key, run_kind) =
                    match self.ingest.jobs().query(&req.job_key).await {
                        Ok(JobRecord::Full(snapshot)) => {
                            let is_root =
                                snapshot.root_target.as_deref() == Some(req.target_key.as_str());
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
                let call_timeout_ms = u64::try_from(self.config.ingest().call_timeout.as_millis())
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
                    executor,
                    executor_binary,
                    account_id,
                    branch_id: Some(branch_id),
                    subscription_item_id: None,
                    run_kind,
                    data_root: self.layout.root.clone(),
                    cas_root: self.layout.root.join("cas"),
                    policy_bridge_socket: Some(self.layout.root.join("policy-bridge.sock")),
                    policy_slots_dir: Some(self.slots_dir.clone()),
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
                        context_b64: (!req.context.is_empty()).then(|| encode_base64(&req.context)),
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
                    if cancel_stop.is_cancelled() {
                        let _ = self.abort_transfer(&transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                        return Err(weft_ingest::Error::HandedOff);
                    }
                    match TransferClient::connect(&socket_path).await {
                        Ok(mut conn) => match conn.attach(&self.instance_id, current_epoch).await {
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
                                if let Some(err) =
                                    check_terminal_read_manifest(&manifest_path, req.max_file_bytes)
                                {
                                    self.remove_tracked_transfer(&transfer_id);
                                    self.release_job_route_ref(&req.job_key, &transfer_id).await;
                                    return Err(err);
                                }
                                if Instant::now() >= startup_deadline {
                                    let _ = self.abort_transfer(&transfer_id).await;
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
                            if let Some(err) =
                                check_terminal_read_manifest(&manifest_path, req.max_file_bytes)
                            {
                                self.remove_tracked_transfer(&transfer_id);
                                self.release_job_route_ref(&req.job_key, &transfer_id).await;
                                return Err(err);
                            }
                            if Instant::now() >= startup_deadline {
                                let _ = self.abort_transfer(&transfer_id).await;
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
                        _ = cancel_stop.cancelled() => {
                            let _ = self.abort_transfer(&transfer_id).await;
                            return Err(weft_ingest::Error::Cancelled);
                        }
                        _ = handoff_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                        _ = self.process_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                    }
                };
                (transfer_id, socket_path, manifest_path, conn)
            };

            // Step 3: Poll worker progress cleanly, forwarding live bytes to `on_bytes`
            // and honoring `cancel_stop` (BEFORE `handoff_stop`) vs `handoff_stop`.
            loop {
                if cancel_stop.is_cancelled() {
                    let _ = self.abort_transfer(&transfer_id).await;
                    return Err(weft_ingest::Error::Cancelled);
                }
                if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                    return Err(weft_ingest::Error::HandedOff);
                }

                let status_res = tokio::select! {
                    biased;
                    _ = cancel_stop.cancelled() => {
                        let _ = self.abort_transfer(&transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    _ = handoff_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                    _ = self.process_stop.cancelled() => return Err(weft_ingest::Error::HandedOff),
                    res = client.status() => res,
                };

                let state = match status_res {
                    Ok(state) => state,
                    Err(_) => {
                        if cancel_stop.is_cancelled() {
                            let _ = self.abort_transfer(&transfer_id).await;
                            return Err(weft_ingest::Error::Cancelled);
                        }
                        if handoff_stop.is_cancelled() || self.process_stop.is_cancelled() {
                            return Err(weft_ingest::Error::HandedOff);
                        }
                        if let Some(err) =
                            check_terminal_read_manifest(&manifest_path, req.max_file_bytes)
                        {
                            self.remove_tracked_transfer(&transfer_id);
                            self.release_job_route_ref(&req.job_key, &transfer_id).await;
                            return Err(err);
                        }
                        match TransferClient::connect(&socket_path).await {
                            Ok(conn) => {
                                client = conn;
                                continue;
                            }
                            Err(_) => {
                                if let Some(err) =
                                    check_terminal_read_manifest(&manifest_path, req.max_file_bytes)
                                {
                                    self.remove_tracked_transfer(&transfer_id);
                                    self.release_job_route_ref(&req.job_key, &transfer_id).await;
                                    return Err(err);
                                }
                                self.abort_transfer(&transfer_id).await?;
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
                            _ = cancel_stop.cancelled() => {
                                let _ = self.abort_transfer(&transfer_id).await;
                                return Err(weft_ingest::Error::Cancelled);
                            }
                            _ = handoff_stop.cancelled() => {
                                return Err(weft_ingest::Error::HandedOff);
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
                        self.release_job_route_ref(&req.job_key, &transfer_id).await;
                        return Err(reconstruct_ingest_failure(&state, req.max_file_bytes));
                    }
                    TransferPhase::Cancelled => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        self.release_job_route_ref(&req.job_key, &transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                    TransferPhase::Acknowledged => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        self.release_job_route_ref(&req.job_key, &transfer_id).await;
                        return Err(weft_ingest::Error::Cancelled);
                    }
                }
            }
        })
    }

    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            if transfer_id.starts_with("direct-") {
                if self.reader_admitted_epoch().is_none() || !self.layout.holds_exclusive() {
                    return Err(weft_ingest::Error::Fenced);
                }
                return Ok(());
            }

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
            let job_key = tracked.as_ref().map(|t| t.job_key.clone()).or_else(|| {
                read_manifest_state(&manifest_path).map(|st| JobKey {
                    namespace: st.namespace,
                    command_id: st.command_id,
                })
            });

            match TransferClient::connect(&socket_path).await {
                Ok(mut conn) => match conn.ack_published(current_epoch).await {
                    Ok(_) => {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        if let Some(key) = job_key.as_ref() {
                            self.release_job_route_ref(key, &transfer_id).await;
                        }
                        Ok(())
                    }
                    Err(TransferError::Fenced { .. }) => Err(weft_ingest::Error::Fenced),
                    Err(TransferError::Remote { code, .. })
                        if code == "already_terminating" || code == "closed" =>
                    {
                        self.remove_tracked_transfer(&transfer_id);
                        let _ = fs::remove_file(&manifest_path);
                        if let Some(key) = job_key.as_ref() {
                            self.release_job_route_ref(key, &transfer_id).await;
                        }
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
                            if let Some(key) = job_key.as_ref() {
                                self.release_job_route_ref(key, &transfer_id).await;
                            }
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
                            if let Some(key) = job_key.as_ref() {
                                self.release_job_route_ref(key, &transfer_id).await;
                            }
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

    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let transfer_id = transfer_id.to_owned();
        Box::pin(async move {
            if transfer_id.starts_with("direct-") {
                return Ok(());
            }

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
            let initial_manifest = read_manifest_state(&manifest_path);
            let job_key = tracked.as_ref().map(|t| t.job_key.clone()).or_else(|| {
                initial_manifest.as_ref().map(|st| JobKey {
                    namespace: st.namespace.clone(),
                    command_id: st.command_id.clone(),
                })
            });
            let stage_lock = tracked
                .as_ref()
                .map(|t| t.stage_name.clone())
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    initial_manifest
                        .as_ref()
                        .map(|st| st.stage_name.clone())
                        .filter(|s| !s.is_empty())
                })
                .map(|name| stage_lock_path(&self.layout.root, &name));
            let epoch = tracked
                .as_ref()
                .map(|t| current_epoch.max(t.owner_epoch))
                .unwrap_or(current_epoch);

            let deadline = Instant::now() + ABORT_SETTLE_TIMEOUT;
            let mut cancel_confirmed = false;
            loop {
                if !cancel_confirmed
                    && let Ok(mut conn) = TransferClient::connect(&socket_path).await
                {
                    match conn.cancel(epoch).await {
                        Ok(_) => {
                            cancel_confirmed = true;
                        }
                        Err(TransferError::Fenced { .. }) => {
                            return Err(weft_ingest::Error::Fenced);
                        }
                        Err(TransferError::Remote { code, .. })
                            if code == "already_terminating" || code == "closed" =>
                        {
                            cancel_confirmed = true;
                        }
                        Err(_) => {}
                    }
                }

                let lock_free = stage_lock.as_deref().is_none_or(is_stage_lock_free);
                let socket_gone =
                    !socket_path.exists() || TransferClient::connect(&socket_path).await.is_err();
                let manifest_settled = match read_manifest_state(&manifest_path) {
                    None => true,
                    Some(st) => {
                        matches!(
                            st.state,
                            TransferPhase::Failed
                                | TransferPhase::Cancelled
                                | TransferPhase::Acknowledged
                        ) || !is_worker_pid_alive(st.worker_pid)
                    }
                };

                if (cancel_confirmed && lock_free) || (lock_free && socket_gone && manifest_settled)
                {
                    self.remove_tracked_transfer(&transfer_id);
                    let _ = fs::remove_file(&manifest_path);
                    if let Some(key) = job_key.as_ref() {
                        self.release_job_route_ref(key, &transfer_id).await;
                    }
                    return Ok(());
                }

                if Instant::now() >= deadline {
                    return Err(weft_ingest::Error::Io(Arc::new(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("detached transfer {transfer_id} did not settle after cancel"),
                    ))));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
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

    fn active_transfer_id(
        &self,
        job_key: &JobKey,
        target_key: &str,
    ) -> BoxFuture<'_, Option<String>> {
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

    fn can_detach_for_handoff(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let job_key = job_key.clone();
        Box::pin(async move { self.is_job_handoff_adoptable(&job_key).await })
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
        Some("fenced") => return weft_ingest::Error::Fenced,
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
        .map(parse_error_code)
        .unwrap_or(ErrorCode::Unavailable);
    let mut rpc = ConnectError::new(code, message);
    for retry_after in &state.error_retry_after {
        if let Ok(value) = retry_after.parse() {
            rpc.trailers_mut().append("retry-after", value);
        }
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
            self.drain_media_for_handoff().await?;
            let quiesce = match management.prepare_handoff_for_host(timeout_ms).await {
                Ok(quiesce) => quiesce,
                Err(error) => {
                    let connect_err =
                        ConnectError::new(error.code(), format!("prepare_handoff failed: {error}"));
                    if error.is_fenced() {
                        self.fail_closed_after_handoff().await;
                    } else {
                        self.unwind_failed_handoff_prepare(my_epoch).await;
                    }
                    return Err(connect_err);
                }
            };

            // If any intermediate step below fails after management paused/quiesced,
            // unwind through full transfer reconciliation + lease adoption + recovery.
            let prepare_tail: std::result::Result<(), ConnectError> = async {
                self.set_reader_gate(ReaderGate::Closed);
                {
                    let mut act = self.activation.lock().await;
                    Self::unbind_root_policy_bridge(&mut act).await;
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
                self.fence_all_readonly().await?;

                #[cfg(test)]
                if let Some(marker_path) =
                    std::env::var_os("TROVE_TEST_FAIL_HANDOFF_PREPARE_ONCE_FILE")
                        .filter(|v| !v.is_empty())
                        .map(PathBuf::from)
                    && fs::remove_file(&marker_path).is_ok()
                {
                    return Err(ConnectError::internal(
                        "injected test failure in handoff_prepare tail",
                    ));
                }

                let layout = self.layout.clone();
                tokio::task::spawn_blocking(move || layout.release_exclusive())
                    .await
                    .map_err(|_| ConnectError::internal("root lock release worker failed"))?
                    .map_err(nas_err_to_connect)?;
                Ok(())
            }
            .await;

            if let Err(err) = prepare_tail {
                self.unwind_failed_handoff_prepare(my_epoch).await;
                return Err(err);
            }

            self.health_state.is_active.store(false, Ordering::Release);
            self.health_state
                .standby_ready
                .store(false, Ordering::Release);
            {
                let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                st.role = HostRole::Demoted;
                st.reader_gate = ReaderGate::Closed;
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
            let res = this
                .promote_internal(Some(expected_prev_epoch), Some(previous_holder_id))
                .await;
            if let Err(ref err) = res {
                tracing::warn!(
                    target: "trove::nas",
                    code = err.code.as_str(),
                    error = %err,
                    "host promote failed"
                );
            }
            res
        })
    }

    fn demote(&self, timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
            self.drain_media_for_handoff().await?;
            let management = self.current_management();
            let drain = if matches!(
                management.owner_lifecycle(),
                trove_management::OwnerLifecycle::Active { .. }
            ) {
                management
                    .prepare_handoff_for_host(
                        deadline
                            .saturating_duration_since(tokio::time::Instant::now())
                            .as_millis() as u64,
                    )
                    .await
                    .map(|summary| summary.drained_cleanly)
            } else {
                Ok(true)
            };
            // Revoke ownership even when an admitted execution failed or timed out.
            self.finish_demotion(matches!(drain, Ok(true))).await?;
            drain.map_err(|error| {
                ConnectError::new(error.code(), format!("management drain failed: {error}"))
            })?;
            Ok(self.status_snapshot().await)
        })
    }

    fn resume(&self) -> HostRolloutFuture<'_, HostStatus> {
        Box::pin(async move {
            let _guard = self.lifecycle.lock().await;
            let (role, my_epoch, prev_reader_gate) = {
                let st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                (st.role, st.writer_epoch, st.reader_gate)
            };
            if role == HostRole::Active {
                let status = self.status_snapshot().await;
                // An exited driver or interrupted drain invalidates the
                // idempotent success path even before a role change.
                let ready = self
                    .activation
                    .lock()
                    .await
                    .media
                    .as_ref()
                    .is_none_or(RollingMedia::has_consumer);
                if !ready {
                    self.drain_media_for_handoff().await?;
                    self.fail_closed_after_handoff().await;
                    return Err(ConnectError::failed_precondition(
                        "active host lost its media consumer",
                    ));
                }
                return Ok(status);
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

            if self.layout.holds_exclusive() {
                return Err(ConnectError::failed_precondition(
                    "finish demotion before resuming a host that retained its lock",
                ));
            }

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

            let mut resume_guard =
                PromoteGuard::new(this.clone(), HostRole::Demoted, prev_reader_gate);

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
            let resume_result = this.resume_writer(&mut act, my_epoch).await;
            let adopted_count = match resume_result {
                Ok(count) => count,
                Err(err) => {
                    self.rollback_failed_promote(&mut act, HostRole::Demoted, prev_reader_gate)
                        .await;
                    resume_guard.commit(); // Rollback already completed under the lifecycle lock.
                    return Err(err);
                }
            };

            self.health_state.is_active.store(true, Ordering::Release);
            {
                let mut st = self.role_state.lock().unwrap_or_else(|e| e.into_inner());
                st.role = HostRole::Active;
                st.reader_gate = ReaderGate::Active { epoch: my_epoch };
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

#[cfg(test)]
nas_unit_tests! {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;

    #[test]
    fn resolve_release_transfer_endpoint_decodes_trove_management_tuple_index_and_verifies_identity()
     {
        use sha2::{Digest as _, Sha256};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let versions_dir = root.join("versions");
        let release_dir = versions_dir.join("rel-v2");
        fs::create_dir_all(&release_dir).unwrap();
        fs::set_permissions(&versions_dir, fs::Permissions::from_mode(0o700)).unwrap();

        let bin_bytes = b"#!/bin/sh\nexit 0\n";
        let digest = format!("{:x}", Sha256::digest(bin_bytes));
        let bin_path = release_dir.join(format!("executable-{digest}"));
        fs::write(&bin_path, bin_bytes).unwrap();
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o500)).unwrap();

        let plugins_file = root.join("plugins.json");
        let plugins_manifest = serde_json::json!({
            "plugins": []
        });
        fs::write(
            &plugins_file,
            serde_json::to_vec(&plugins_manifest).unwrap(),
        )
        .unwrap();
        fs::set_permissions(&plugins_file, fs::Permissions::from_mode(0o600)).unwrap();

        let release_manifest = serde_json::json!({
            "plugins": [
                {
                    "plugin_id": "trove.fixture.runtime",
                    "artifact": "artifact-v2",
                    "executable": bin_path,
                    "env": {"FOO": "bar"},
                    "browser_credentials": null
                }
            ]
        });
        let release_file = release_dir.join("plugins.json");
        fs::write(
            &release_file,
            serde_json::to_vec(&release_manifest).unwrap(),
        )
        .unwrap();
        fs::set_permissions(&release_file, fs::Permissions::from_mode(0o400)).unwrap();
        fs::set_permissions(&release_dir, fs::Permissions::from_mode(0o500)).unwrap();

        // Exact format persisted by `trove-management/src/runtime/versions.rs`:
        // `key: [plugin_id, artifact]` tuple + `executor`, `executors`, `entries`, `retired`.
        let versions_file = root.join("plugin-versions.json");
        let versions_index = serde_json::json!({
            "executor": "builtin",
            "executors": ["builtin"],
            "entries": [
                {
                    "key": ["trove.fixture.runtime", "artifact-v2"],
                    "release": "rel-v2",
                    "current": true
                }
            ],
            "retired": []
        });
        fs::write(&versions_file, serde_json::to_vec(&versions_index).unwrap()).unwrap();

        let resolved = resolve_release_transfer_endpoint(
            &plugins_file,
            &versions_file,
            "trove.fixture.runtime",
            "artifact-v2",
        )
        .expect(
            "runtime-activated release persisted in trove-management tuple format must resolve",
        );
        assert_eq!(resolved.0, "trove.fixture.runtime");
        assert_eq!(resolved.1, "artifact-v2");
        assert!(matches!(
            resolved.2,
            TransferPluginEndpoint::Executable { ref path, ref env, .. }
                if path == &bin_path && env.get("FOO").map(String::as_str) == Some("bar")
        ));

        // Spoofed index entry whose release manifest has a different (plugin_id, artifact) MUST be rejected.
        let spoofed_versions_file = root.join("plugin-versions-spoofed.json");
        let spoofed_index = serde_json::json!({
            "executor": "builtin",
            "executors": ["builtin"],
            "entries": [
                {
                    "key": ["trove.fixture.spoofed", "artifact-bad"],
                    "release": "rel-v2",
                    "current": true
                }
            ],
            "retired": []
        });
        fs::write(
            &spoofed_versions_file,
            serde_json::to_vec(&spoofed_index).unwrap(),
        )
        .unwrap();
        assert!(
            resolve_release_transfer_endpoint(
                &plugins_file,
                &spoofed_versions_file,
                "trove.fixture.spoofed",
                "artifact-bad",
            )
            .is_none(),
            "release manifest identity mismatch must be rejected"
        );

        // Restore write permission on sealed release dir so tempfile cleanup removes it cleanly.
        let _ = fs::set_permissions(&release_dir, fs::Permissions::from_mode(0o700));
    }

    #[test]
    fn reader_gate_admits_activating_epoch_before_active_role_and_blocks_closed() {
        assert_eq!(ReaderGate::Closed.admitted_epoch(), None);
        assert_eq!(ReaderGate::Activating { epoch: 0 }.admitted_epoch(), None);
        assert_eq!(
            ReaderGate::Activating { epoch: 7 }.admitted_epoch(),
            Some(7)
        );
        assert_eq!(ReaderGate::Active { epoch: 7 }.admitted_epoch(), Some(7));
    }

    #[test]
    fn reconstruct_ingest_failure_preserves_all_retry_after_values_for_max_cooldown() {
        let state = TransferState {
            transfer_id: "xfer-ra".into(),
            namespace: "trove".into(),
            command_id: "cmd-ra".into(),
            target_key: "tk-1".into(),
            attempt: 1,
            request_id: "req-ra".into(),
            claim_worker_id: "host-a".into(),
            claim_token: None,
            plugin_id: "fixture.streaming".into(),
            artifact: "v1".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: None,
            run_kind: "file".into(),
            worker_pid: 1,
            stage_path: PathBuf::from("/tmp/s.part"),
            stage_name: "s.part".into(),
            chunks_path: PathBuf::from("/tmp/s.chunks"),
            socket_path: PathBuf::from("/tmp/s.sock"),
            state: TransferPhase::Failed,
            bytes_received: 0,
            staged_bytes: 0,
            expected_bytes: None,
            sha256: None,
            blake3: None,
            target_id: None,
            error: Some("rate limited".into()),
            error_code: Some("resource_exhausted".into()),
            error_retry_after: vec!["10".into(), "300".into(), "45".into()],
            error_details: Vec::new(),
            detached_route: None,
            owner_epoch: 1,
            updated_at_ms: 0,
        };
        let err = reconstruct_ingest_failure(&state, 1024);
        let weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(rpc)) = err else {
            panic!("expected Provider Rpc error, got {err:?}");
        };
        assert_eq!(rpc.code, ErrorCode::ResourceExhausted);
        let values: Vec<String> = rpc
            .trailers()
            .get_all("retry-after")
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(values, vec!["10", "300", "45"]);
    }

    pub(super) fn test_controller(
        config: Config,
        layout: Arc<Layout>,
        platform: Arc<Store>,
        owner: Arc<Owner>,
        file_store: FileStore,
        ingest: Arc<IngestRuntime>,
        management: Arc<Management>,
    ) -> Arc<RollingController> {
        let slots_dir = layout.root.parent().unwrap().join("slots");
        let shared_management = Arc::new(RwLock::new(management.clone()));
        let (promoted_tx, _promoted_rx) = watch::channel(false);
        let stop = CancellationToken::new();
        let controller = Arc::new(RollingController {
            self_weak: std::sync::OnceLock::new(),
            slot: "blue".into(),
            slots_dir,
            instance_id: "host-new".into(),
            build_digest: "test-digest".into(),
            binary_sha256: "test-sha".into(),
            worker_binary: PathBuf::from("/bin/true"),
            shared_capacity_limit: DEFAULT_SHARED_CAPACITY_LIMIT,
            config,
            layout: layout.clone(),
            platform: platform.clone(),
            owner: owner.clone(),
            file_store,
            ingest: ingest.clone(),
            preview: None,
            remux: None,
            account_private: Arc::new(|_| Ok(())),
            management_authorizer: None,
            account_pull_issuer: None,
            shared_management,
            plugin_endpoints: RwLock::new(BTreeMap::new()),
            active_transfers: Mutex::new(BTreeMap::new()),
            attribution: Arc::new(AttributionState {
                instance_id: "host-new".into(),
                build_digest: "test-digest".into(),
                writer_epoch: Arc::new(AtomicU64::new(0)),
                inflight_requests: Arc::new(AtomicU64::new(0)),
                active_connections: Arc::new(AtomicU64::new(0)),
            }),
            health_state: Arc::new(health::RollingHealthState {
                management: Arc::new(RwLock::new(management.clone())),
                is_active: Arc::new(AtomicBool::new(false)),
                standby_ready: Arc::new(AtomicBool::new(false)),
            }),
            worker_supervisor_socket: Arc::new(RwLock::new(None)),
            promoted_tx,
            process_stop: stop.clone(),
            lifecycle: AsyncMutex::new(()),
            role_state: Mutex::new(RoleState {
                role: HostRole::Standby,
                reader_gate: ReaderGate::Closed,
                writer_epoch: 0,
                last_observed_pg_epoch: 0,
                last_observed_pg_holder_id: String::new(),
                standby_ready: true,
                drained_cleanly: false,
                adopted_transfers: 0,
            }),
            activation: AsyncMutex::new(ActivationState {
                media: None,
                ever_activated: false,
                standby_routes: None,
                active_routes: None,
                pending_manifest: None,
                pull_peer: None,
                transport_handle: None,
                slot_policy_bridge: None,
                root_policy_bridge: None,
                mac_pair: None,
                retention_pair: None,
                execution_pairs: Vec::new(),
                receiver: None,
                execution: None,
            }),
        });
        let _ = controller.self_weak.set(Arc::downgrade(&controller));

        controller
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rolling_promotion_settles_compacted_and_compacting_unsuccessful_transfers_without_lease_adoption()
     {
        use tokio::{
            io::{AsyncReadExt as _, AsyncWriteExt as _},
            net::UnixListener,
        };
        use trove_host::rolling::{TransferRequest, TransferResponse};
        use trove_management::api::{Mutation, Record, Source, Submit, record};
        use weft_ingest::{
            Config as IngestConfig, JobBudget, JobFailure,
            jobs::{DiscoveryPage, FailureKind, SourceTarget, publish_job_target},
        };
        use weft_storage::items::ItemFile;

        async fn spawn_mock_worker(
            transfers_dir: &Path,
            state: TransferState,
        ) -> (
            Arc<Mutex<Vec<&'static str>>>,
            CancellationToken,
            tokio::task::JoinHandle<()>,
        ) {
            let manifest_path = transfers_dir.join(format!("{}.json", state.transfer_id));
            fs::write(&manifest_path, serde_json::to_vec(&state).unwrap()).unwrap();
            let listener = UnixListener::bind(&state.socket_path).unwrap();
            let log = Arc::new(Mutex::new(Vec::new()));
            let stop = CancellationToken::new();
            let task = tokio::spawn({
                let log = log.clone();
                let stop = stop.clone();
                async move {
                    loop {
                        let accepted = tokio::select! {
                            _ = stop.cancelled() => break,
                            res = listener.accept() => res,
                        };
                        let Ok((mut stream, _)) = accepted else {
                            break;
                        };
                        let state = state.clone();
                        let log = log.clone();
                        tokio::spawn(async move {
                            let mut hdr = [0u8; 4];
                            while stream.read_exact(&mut hdr).await.is_ok() {
                                let len = u32::from_be_bytes(hdr) as usize;
                                let mut buf = vec![0u8; len];
                                if stream.read_exact(&mut buf).await.is_err() {
                                    break;
                                }
                                let Ok(req) = serde_json::from_slice::<TransferRequest>(&buf)
                                else {
                                    break;
                                };
                                let mut reply_state = state.clone();
                                match req {
                                    TransferRequest::Status => {
                                        log.lock().unwrap().push("status");
                                    }
                                    TransferRequest::Attach { .. } => {
                                        log.lock().unwrap().push("attach");
                                    }
                                    TransferRequest::UpdateLease { .. } => {
                                        log.lock().unwrap().push("update_lease");
                                    }
                                    TransferRequest::AttachDetachedRoute { .. } => {
                                        log.lock().unwrap().push("attach_route");
                                    }
                                    TransferRequest::AckPublished { .. } => {
                                        log.lock().unwrap().push("ack_published");
                                        reply_state.state = TransferPhase::Acknowledged;
                                    }
                                    TransferRequest::Cancel { .. } => {
                                        log.lock().unwrap().push("cancel");
                                        reply_state.state = TransferPhase::Cancelled;
                                    }
                                }
                                let payload = serde_json::to_vec(&TransferResponse::Ok {
                                    state: reply_state,
                                })
                                .unwrap();
                                let reply_len = u32::try_from(payload.len()).unwrap();
                                if stream.write_all(&reply_len.to_be_bytes()).await.is_err()
                                    || stream.write_all(&payload).await.is_err()
                                    || stream.flush().await.is_err()
                                {
                                    break;
                                }
                            }
                        });
                    }
                }
            });
            (log, stop, task)
        }

        fn make_transfer(
            transfers_dir: &Path,
            transfer_id: &str,
            command_id: &str,
            target_key: &str,
            phase: TransferPhase,
        ) -> TransferState {
            TransferState {
                transfer_id: transfer_id.into(),
                namespace: "trove".into(),
                command_id: command_id.into(),
                target_key: target_key.into(),
                attempt: 1,
                request_id: format!("req-{transfer_id}"),
                claim_worker_id: "host-prev".into(),
                claim_token: Some("a".repeat(64)),
                plugin_id: "fixture.rolling".into(),
                artifact: "v1".into(),
                executor: "builtin".into(),
                account_id: None,
                subscription_item_id: None,
                run_kind: "file".into(),
                worker_pid: std::process::id(),
                stage_path: transfers_dir.join(format!("{transfer_id}.part")),
                stage_name: format!("{transfer_id}.part"),
                chunks_path: transfers_dir.join(format!("{transfer_id}.chunks")),
                socket_path: transfers_dir.join(format!("{transfer_id}.sock")),
                state: phase,
                bytes_received: 16,
                staged_bytes: 16,
                expected_bytes: Some(16),
                sha256: None,
                blake3: None,
                target_id: None,
                error: None,
                error_code: None,
                error_retry_after: Vec::new(),
                error_details: Vec::new(),
                detached_route: None,
                owner_epoch: 1,
                updated_at_ms: 1_700_000_000_000,
            }
        }

        async fn sync_owner_fence(owner: &Owner, fence: WriterFence) {
            owner
                .storage(move |store| {
                    Box::pin(async move {
                        store.set_writer_fence(fence);
                        Ok(())
                    })
                })
                .await
                .unwrap();
        }

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let volume_id = uuid::Uuid::now_v7();
        fs::write(
            dir.path().join(".trove-volume-id"),
            format!("{volume_id}\n"),
        )
        .unwrap();
        let data_root = dir.path().join("library");
        let slots_dir = dir.path().join("slots");
        fs::create_dir_all(&slots_dir).unwrap();
        let volume = crate::config::volume::Volume {
            id: volume_id,
            test_reserve: Some(0),
        };
        let layout = Arc::new(Layout::open(data_root.clone(), true, &volume).unwrap());
        let transfers_dir = layout.root.join("transfers");
        fs::create_dir_all(&transfers_dir).unwrap();

        let db_url = format!(
            "sqlite:{}?mode=rwc",
            dir.path().join("rolling-compacted.sqlite").display()
        );
        let owner = Owner::open(&db_url).await.unwrap();
        let platform = Arc::new(Store::open(&db_url).await.unwrap());
        let mut store = ManagementStore::open_with_job_budget(&platform, JobBudget::default())
            .await
            .unwrap();
        store.attach_owner(&owner);
        let file_store = FileStore::open(layout.root.join("cas")).unwrap();
        let files = Arc::new(ManagedFiles::new(file_store.clone()));
        let host = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                layout.root.join("staging"),
                IngestConfig {
                    provider_capacity: host.capacity(),
                    lease_ms: 60_000,
                    call_timeout: Duration::from_secs(60),
                    max_staging_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(layout.root.join("logs"), "info").unwrap());
        let management = Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        let node_id = owner.identity().to_owned();
        let library = trove_core::library::Library::local(owner.clone(), "rolling-test");
        library.catalog().initialize().await.unwrap();

        let source_id = uuid::Uuid::now_v7().to_string();
        management
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: "rolling-test".into(),
                            provider: "fixture.rolling".into(),
                            remote_id: "src-1".into(),
                            label: "Rolling test source".into(),
                            entry_name: "Rolling test".into(),
                            enabled: true,
                            execution_node_id: node_id.clone(),
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();

        let config = Config {
            workspace_id: "rolling-test".into(),
            data_root: layout.root.clone(),
            database_url_file: dir.path().join("db-url"),
            listen: "127.0.0.1:0".parse().unwrap(),
            health_listen: "127.0.0.1:0".parse().unwrap(),
            volume,
            plugins_file: None,
            subscription_pull: None,
            private_pull_sources: Vec::new(),
            tls_cert_file: dir.path().join("tls.crt"),
            tls_key_file: dir.path().join("tls.key"),
            token_file: dir.path().join("token"),
            management_token_file: None,
            provider_capacity: host.capacity(),
            staging_bytes: 2 * 1024 * 1024,
            log_filter: "info".into(),
            routes: None,
            retention: None,
            execution: None,
            writeback: None,
            account_pull_issuer: None,
            legacy_import_shells: Vec::new(),
        };

        let controller = test_controller(
            config,
            layout,
            platform.clone(),
            owner.clone(),
            file_store,
            ingest.clone(),
            management.clone(),
        );
        let stop = controller.process_stop.clone();

        let submit_adoptable = |cmd_id: &str| {
            let mgmt = management.clone();
            let src = source_id.clone();
            let cmd = cmd_id.to_owned();
            async move {
                // `start: Some(true)` persists `recovery_start = Some(...)` so
                // `is_job_handoff_adoptable` is `true`, even without a registered plugin.
                let _ = mgmt
                    .submit(Submit {
                        command_id: cmd.clone(),
                        source_id: src,
                        artifact: "v1".into(),
                        max_file_bytes: 1024 * 1024,
                        start: Some(true),
                        ..Default::default()
                    })
                    .await;
                JobKey {
                    namespace: "trove".into(),
                    command_id: cmd,
                }
            }
        };

        let jobs = ingest.jobs();

        // 1) Adoptable job compacted into `JobRecord::CompactedUnsuccessful`.
        let key_compacted = submit_adoptable(&uuid::Uuid::now_v7().to_string()).await;
        assert!(controller.is_job_handoff_adoptable(&key_compacted).await);
        {
            let tx = weft_storage::ledger::begin(platform.connection())
                .await
                .unwrap();
            JobStore::retain_details_in_transaction(&tx, &key_compacted)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let claim = jobs
            .claim(&key_compacted, &node_id, "host-prev", 60_000)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            JobFailure {
                kind: FailureKind::Provider,
                operation: "ingest".into(),
                detail: "provider Connect code: Unavailable".into(),
            },
        )
        .await
        .unwrap();
        {
            let tx = weft_storage::ledger::begin(platform.connection())
                .await
                .unwrap();
            JobStore::settle_unsuccessful_in_transaction(&tx, &key_compacted)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        ingest.compact_unsuccessful(&key_compacted).await.unwrap();
        assert!(matches!(
            jobs.query(&key_compacted).await.unwrap(),
            JobRecord::CompactedUnsuccessful(_)
        ));

        // 2) Adoptable job interrupted mid-compaction (`JobRecord::CompactingUnsuccessful`)
        //    with one independently verifiable published target row still present and one
        //    unsettled target row.
        let mut compacting_fixture: Option<(JobKey, String, String)> = None;
        let writer_epoch = u64::try_from(
            platform
                .promote_writer_epoch(None, "host-new")
                .await
                .unwrap(),
        )
        .unwrap();
        sync_owner_fence(
            &owner,
            WriterFence::Active {
                epoch: i64::try_from(writer_epoch).unwrap(),
                holder_id: "host-new".into(),
            },
        )
        .await;
        let platform_reader = Arc::new(Store::open(&db_url).await.unwrap());
        let reader_jobs = JobStore::new(&platform_reader);

        for attempt in 0..3usize {
            let key_c = submit_adoptable(&uuid::Uuid::now_v7().to_string()).await;
            assert!(controller.is_job_handoff_adoptable(&key_c).await);
            {
                let tx = weft_storage::ledger::begin(platform.connection())
                    .await
                    .unwrap();
                JobStore::retain_details_in_transaction(&tx, &key_c)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
            let claim = jobs
                .claim(&key_c, &node_id, "host-prev", 60_000)
                .await
                .unwrap();
            let root = SourceTarget {
                id: format!("root-{attempt}-{}", key_c.command_id),
                name: "root".into(),
                directory: true,
                size: None,
                version: "v1".into(),
                public_metadata: Vec::new(),
            };
            let root_target = jobs.record_root(&claim, root).await.unwrap();
            jobs.pin_publication(&claim, &root_target.key)
                .await
                .unwrap();
            jobs.prepare(&claim, &root_target.key, None).await.unwrap();
            publish_job_target(&platform, &claim, &root_target.key)
                .await
                .unwrap();

            // Record 2,000 child targets across pages so `compact_unsuccessful` spans ~17
            // bounded transactions (deleting placements in tx 1 and 128 targets per tx).
            let mut target_keys = Vec::with_capacity(2_000);
            let mut cursor: Vec<u8> = Vec::new();
            for batch_idx in 0..16usize {
                let batch_targets: Vec<SourceTarget> = (0..125usize)
                    .map(|i| {
                        let idx = batch_idx * 125 + i;
                        SourceTarget {
                            id: format!("child-{attempt}-{idx:04}"),
                            name: format!("child-{idx:04}.bin"),
                            directory: false,
                            size: Some(16),
                            version: "v1".into(),
                            public_metadata: Vec::new(),
                        }
                    })
                    .collect();
                let next_cursor_bytes = format!("page-{}", batch_idx + 1).into_bytes();
                let recorded = jobs
                    .record_page(
                        &claim,
                        &root_target.key,
                        &cursor,
                        DiscoveryPage {
                            targets: &batch_targets,
                            next_cursor: if batch_idx + 1 < 16 {
                                next_cursor_bytes.as_slice()
                            } else {
                                &[]
                            },
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                cursor = next_cursor_bytes;
                target_keys.extend(recorded.into_iter().map(|t| t.key));
            }
            target_keys.sort();
            // Publish & project the lexicographically LAST target so it stays present during
            // early `compact_unsuccessful` deletion pages.
            let published_target_key = target_keys.last().unwrap().clone();
            let unsettled_target_key = target_keys[target_keys.len() - 2].clone();
            jobs.pin_publication(&claim, &published_target_key)
                .await
                .unwrap();
            let payload_path = dir.path().join(format!("pub-{attempt}.bin"));
            fs::write(&payload_path, b"0123456789abcdef").unwrap();
            let manifest = files.import_file(&payload_path).await.unwrap();
            let item_file = ItemFile {
                hash: manifest.hash.clone(),
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            };
            let stage = format!("{}.part", uuid::Uuid::now_v7());
            jobs.start_staging(&claim, &published_target_key, &stage)
                .await
                .unwrap();
            jobs.progress(&claim, &published_target_key, &stage, item_file.size)
                .await
                .unwrap();
            jobs.prepare(&claim, &published_target_key, Some(item_file.clone()))
                .await
                .unwrap();
            jobs.sealed(
                &claim,
                &published_target_key,
                &item_file.hash,
                item_file.size,
            )
            .await
            .unwrap();
            publish_job_target(&platform, &claim, &published_target_key)
                .await
                .unwrap();
            jobs.mark_projected(&key_c, &published_target_key)
                .await
                .unwrap();
            jobs.fail(
                &claim,
                JobFailure {
                    kind: FailureKind::Provider,
                    operation: "ingest".into(),
                    detail: "provider Connect code: Unavailable".into(),
                },
            )
            .await
            .unwrap();
            {
                let tx = weft_storage::ledger::begin(platform.connection())
                    .await
                    .unwrap();
                JobStore::settle_unsuccessful_in_transaction(&tx, &key_c)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }

            // Interrupt `compact_unsuccessful` cleanly between transactions as soon as tx 1
            // commits `CompactingUnsuccessful` (leaving the published target row intact).
            let compact_task = tokio::spawn({
                let jobs = jobs.clone();
                let key_c = key_c.clone();
                async move { jobs.compact_unsuccessful(&key_c).await }
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if matches!(
                    reader_jobs.query(&key_c).await,
                    Ok(JobRecord::CompactingUnsuccessful(_))
                ) {
                    compact_task.abort();
                    break;
                }
                if compact_task.is_finished() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let _ = compact_task.await;
            if matches!(
                jobs.query(&key_c).await.unwrap(),
                JobRecord::CompactingUnsuccessful(_)
            ) && JobStore::target_connection(
                platform.connection(),
                &key_c,
                &published_target_key,
            )
            .await
            .is_ok_and(|t| t.item_id.is_some())
            {
                compacting_fixture = Some((key_c, published_target_key, unsettled_target_key));
                break;
            }
        }
        let (key_compacting, compacting_pub_tk, compacting_unsettled_tk) = compacting_fixture
            .expect("captured real CompactingUnsuccessful job with published target");

        // 3) Adoptable job in `ArchivedUnsuccessful` (`JobRecord::Full(Failed)` whose
        //    `adopt_lease_for_handoff` returns `JobError::Invalid("job details are compacting or compacted")`).
        let key_archived = submit_adoptable(&uuid::Uuid::now_v7().to_string()).await;
        assert!(controller.is_job_handoff_adoptable(&key_archived).await);
        {
            let tx = weft_storage::ledger::begin(platform.connection())
                .await
                .unwrap();
            JobStore::retain_details_in_transaction(&tx, &key_archived)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        let claim = jobs
            .claim(&key_archived, &node_id, "host-prev", 60_000)
            .await
            .unwrap();
        let root_a = SourceTarget {
            id: format!("root-arch-{}", key_archived.command_id),
            name: "root".into(),
            directory: true,
            size: None,
            version: "v1".into(),
            public_metadata: Vec::new(),
        };
        let root_a_target = jobs.record_root(&claim, root_a).await.unwrap();
        jobs.pin_publication(&claim, &root_a_target.key)
            .await
            .unwrap();
        jobs.prepare(&claim, &root_a_target.key, None)
            .await
            .unwrap();
        publish_job_target(&platform, &claim, &root_a_target.key)
            .await
            .unwrap();
        let arch_children = vec![
            SourceTarget {
                id: "arch-pub".into(),
                name: "arch-pub.bin".into(),
                directory: false,
                size: Some(16),
                version: "v1".into(),
                public_metadata: Vec::new(),
            },
            SourceTarget {
                id: "arch-unsettled".into(),
                name: "arch-unsettled.bin".into(),
                directory: false,
                size: Some(16),
                version: "v1".into(),
                public_metadata: Vec::new(),
            },
        ];
        let arch_targets = jobs
            .record_page(
                &claim,
                &root_a_target.key,
                &[],
                DiscoveryPage {
                    targets: &arch_children,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let arch_pub_tk = arch_targets[0].key.clone();
        let arch_unsettled_tk = arch_targets[1].key.clone();
        jobs.pin_publication(&claim, &arch_pub_tk).await.unwrap();
        let arch_payload = dir.path().join("arch-pub.bin");
        fs::write(&arch_payload, b"fedcba9876543210").unwrap();
        let arch_manifest = files.import_file(&arch_payload).await.unwrap();
        let arch_item_file = ItemFile {
            hash: arch_manifest.hash.clone(),
            size: arch_manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let arch_stage = format!("{}.part", uuid::Uuid::now_v7());
        jobs.start_staging(&claim, &arch_pub_tk, &arch_stage)
            .await
            .unwrap();
        jobs.progress(&claim, &arch_pub_tk, &arch_stage, arch_item_file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &arch_pub_tk, Some(arch_item_file.clone()))
            .await
            .unwrap();
        jobs.sealed(
            &claim,
            &arch_pub_tk,
            &arch_item_file.hash,
            arch_item_file.size,
        )
        .await
        .unwrap();
        publish_job_target(&platform, &claim, &arch_pub_tk)
            .await
            .unwrap();
        jobs.mark_projected(&key_archived, &arch_pub_tk)
            .await
            .unwrap();
        jobs.fail(
            &claim,
            JobFailure {
                kind: FailureKind::Provider,
                operation: "ingest".into(),
                detail: "provider Connect code: Unavailable".into(),
            },
        )
        .await
        .unwrap();
        {
            let tx = weft_storage::ledger::begin(platform.connection())
                .await
                .unwrap();
            assert!(
                JobStore::settle_unsuccessful_in_transaction(&tx, &key_archived)
                    .await
                    .unwrap()
            );
            tx.commit().await.unwrap();
        }

        // Phase A: `scan_and_attach_transfers` must settle/cancel obsolete workers for
        // `CompactedUnsuccessful` and `CompactingUnsuccessful`, preserve independently
        // verified publication acknowledgement on the published target, and exclude them
        // from `adopted_job_keys`, `protected_stages`, and `attached_list`.
        let st_compacted = make_transfer(
            &transfers_dir,
            "xfer-scan-compacted",
            &key_compacted.command_id,
            "tk-compacted",
            TransferPhase::Running,
        );
        let st_compacting_pub = make_transfer(
            &transfers_dir,
            "xfer-scan-compacting-pub",
            &key_compacting.command_id,
            &compacting_pub_tk,
            TransferPhase::ReadyToPublish,
        );
        let st_compacting_unsettled = make_transfer(
            &transfers_dir,
            "xfer-scan-compacting-unsettled",
            &key_compacting.command_id,
            &compacting_unsettled_tk,
            TransferPhase::Running,
        );
        let (log_c, stop_c, task_c) = spawn_mock_worker(&transfers_dir, st_compacted.clone()).await;
        let (log_cp, stop_cp, task_cp) =
            spawn_mock_worker(&transfers_dir, st_compacting_pub.clone()).await;
        let (log_cu, stop_cu, task_cu) =
            spawn_mock_worker(&transfers_dir, st_compacting_unsettled.clone()).await;

        let (protected_stages, adopted_job_keys, attached_list) = controller
            .scan_and_attach_transfers(writer_epoch)
            .await
            .expect(
                "scan_and_attach_transfers must succeed cleanly for compacted unsuccessful jobs",
            );
        assert!(protected_stages.is_empty());
        assert!(adopted_job_keys.is_empty());
        assert!(attached_list.is_empty());
        assert!(log_c.lock().unwrap().contains(&"cancel"));
        assert!(!log_c.lock().unwrap().contains(&"ack_published"));
        assert!(!log_c.lock().unwrap().contains(&"update_lease"));
        assert!(log_cp.lock().unwrap().contains(&"ack_published"));
        assert!(!log_cp.lock().unwrap().contains(&"cancel"));
        assert!(log_cu.lock().unwrap().contains(&"cancel"));
        assert!(!log_cu.lock().unwrap().contains(&"ack_published"));

        for (s, t) in [(stop_c, task_c), (stop_cp, task_cp), (stop_cu, task_cu)] {
            s.cancel();
            let _ = t.await;
        }

        // Phase B: `adopt_job_leases_for_transfers` revalidation must ALSO classify
        // `CompactedUnsuccessful`, `CompactingUnsuccessful`, and `ArchivedUnsuccessful`
        // as non-adoptable without calling `adopt_lease_for_handoff()` to abort promotion
        // with `JobError::Invalid`, preserving independently verified publication acks and
        // excluding them from `adopted_claims` and `tracked_states`.
        let d_compacted = make_transfer(
            &transfers_dir,
            "xfer-adopt-compacted",
            &key_compacted.command_id,
            "tk-compacted",
            TransferPhase::ReadyToPublish,
        );
        let d_compacting_pub = make_transfer(
            &transfers_dir,
            "xfer-adopt-compacting-pub",
            &key_compacting.command_id,
            &compacting_pub_tk,
            TransferPhase::ReadyToPublish,
        );
        let d_compacting_unsettled = make_transfer(
            &transfers_dir,
            "xfer-adopt-compacting-unsettled",
            &key_compacting.command_id,
            &compacting_unsettled_tk,
            TransferPhase::ReadyToPublish,
        );
        let d_archived_pub = make_transfer(
            &transfers_dir,
            "xfer-adopt-archived-pub",
            &key_archived.command_id,
            &arch_pub_tk,
            TransferPhase::ReadyToPublish,
        );
        let d_archived_unsettled = make_transfer(
            &transfers_dir,
            "xfer-adopt-archived-unsettled",
            &key_archived.command_id,
            &arch_unsettled_tk,
            TransferPhase::ReadyToPublish,
        );
        let (dl_c, ds_c, dt_c) = spawn_mock_worker(&transfers_dir, d_compacted.clone()).await;
        let (dl_cp, ds_cp, dt_cp) =
            spawn_mock_worker(&transfers_dir, d_compacting_pub.clone()).await;
        let (dl_cu, ds_cu, dt_cu) =
            spawn_mock_worker(&transfers_dir, d_compacting_unsettled.clone()).await;
        let (dl_ap, ds_ap, dt_ap) = spawn_mock_worker(&transfers_dir, d_archived_pub.clone()).await;
        let (dl_au, ds_au, dt_au) =
            spawn_mock_worker(&transfers_dir, d_archived_unsettled.clone()).await;

        let (adopted_claims, tracked_states) = controller
            .adopt_job_leases_for_transfers(
                vec![
                    d_compacted,
                    d_compacting_pub,
                    d_compacting_unsettled,
                    d_archived_pub,
                    d_archived_unsettled,
                ],
                writer_epoch,
                None,
            )
            .await
            .expect(
                "adopt_job_leases_for_transfers must never abort promotion with JobError::Invalid",
            );
        assert!(adopted_claims.is_empty());
        assert!(tracked_states.is_empty());
        assert!(dl_c.lock().unwrap().contains(&"cancel"));
        assert!(!dl_c.lock().unwrap().contains(&"update_lease"));
        assert!(dl_cp.lock().unwrap().contains(&"ack_published"));
        assert!(!dl_cp.lock().unwrap().contains(&"cancel"));
        assert!(dl_cu.lock().unwrap().contains(&"cancel"));
        assert!(dl_ap.lock().unwrap().contains(&"ack_published"));
        assert!(!dl_ap.lock().unwrap().contains(&"cancel"));
        assert!(dl_au.lock().unwrap().contains(&"cancel"));

        for (s, t) in [
            (ds_c, dt_c),
            (ds_cp, dt_cp),
            (ds_cu, dt_cu),
            (ds_ap, dt_ap),
            (ds_au, dt_au),
        ] {
            s.cancel();
            let _ = t.await;
        }

        // Cleanup handles cleanly.
        stop.cancel();
        management.close().await.unwrap();
        drop(controller);
        drop(management);
        drop(ingest);
        drop(store);
        drop(reader_jobs);
        Arc::try_unwrap(platform_reader)
            .ok()
            .expect("sole reader platform reference")
            .close()
            .await
            .unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .expect("sole platform reference")
            .close()
            .await
            .unwrap();
        owner.close().await.unwrap();
    }
}
