//! Surviving detached transfer execution unit (`TransferWorker`, `TransferClient`, `TransferRegistry`).
//!
//! Each in-flight plugin download or discovery transfer runs in a decoupled worker
//! whose upstream plugin connection and disk staging survive Host A -> Host B cutover
//! and complete Host A exit. Completion acknowledgement and cancellation are fenced
//! against `<cas_root>/writer.epoch`.

use super::common::{
    decode_base64, encode_base64, ensure_private_dir, hex_lower, is_pid_alive, now_ms,
    open_private_regular, read_frame, read_frame_sync, record_detached_worker_pidfile,
    regular_or_missing, validate_safe_id, verify_pinned_executable, write_frame, write_frame_sync,
    write_json_atomic,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Write},
    os::unix::{fs::FileTypeExt, net::UnixStream as StdUnixStream},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    net::UnixStream,
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use weft_core::files::{CHECKPOINT_BYTES, CHUNK_SIZE, FileLock, FileStore};
use weft_host::BoundSocket;
use weft_plugin_host::{
    Attempt, Endpoint, Executable, ExternalSlotGuard, Host as PluginHost, MAX_REGISTERED,
    Registration, SharedCapacityLedger,
};
use weft_plugin_sdk::{
    DiscoverRequest, DiscoveryRange, IncrementalDiscovery, ProviderCapacity, ReadRequest, Target,
    incremental_discovery,
};

const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const CHUNK_LOG_CONTEXT: &str = "trove rolling transfer chunks v1";

/// Lifecycle phase of a detached transfer worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferPhase {
    Starting,
    Running,
    ReadyToPublish,
    Acknowledged,
    Failed,
    Cancelled,
}

fn default_job_namespace() -> String {
    "trove".into()
}

/// Target identity and public metadata captured from plugin discovery or a read spec,
/// enabling durable `weft_ingest::jobs::JobStore` publication on any adopting host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferTargetMetadata {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub directory: bool,
    #[serde(default)]
    pub public_metadata_b64: Option<String>,
}

impl TransferTargetMetadata {
    pub fn from_sdk_target(target: &Target) -> Self {
        let name = if target.display_name.is_empty() {
            target.id.clone()
        } else {
            target.display_name.clone()
        };
        Self {
            id: target.id.clone(),
            name,
            version: target.version.clone(),
            size: target.size,
            directory: target.directory,
            public_metadata_b64: (!target.public_metadata.is_empty())
                .then(|| encode_base64(&target.public_metadata)),
        }
    }

    pub fn public_metadata_bytes(&self) -> io::Result<Vec<u8>> {
        match self.public_metadata_b64.as_deref() {
            Some(b64) if !b64.is_empty() => decode_base64(b64),
            _ => Ok(Vec::new()),
        }
    }
}

/// Durable and live state snapshot for a detached transfer worker.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferState {
    pub transfer_id: String,
    #[serde(default = "default_job_namespace")]
    pub namespace: String,
    pub command_id: String,
    pub attempt: i64,
    #[serde(default)]
    pub claim_worker_id: String,
    #[serde(default)]
    pub claim_token: Option<String>,
    pub plugin_id: String,
    pub artifact: String,
    pub executor: String,
    pub account_id: Option<String>,
    pub subscription_item_id: Option<String>,
    pub run_kind: String, // "ordinary" | "history" | "exclusive" | "file"
    pub worker_pid: u32,
    pub stage_path: PathBuf,
    pub chunks_path: PathBuf,
    pub socket_path: PathBuf,
    pub state: TransferPhase,
    pub bytes_received: u64,
    pub staged_bytes: u64,
    pub expected_bytes: Option<u64>,
    pub sha256: Option<String>,
    pub blake3: Option<String>,
    pub targets_discovered: u64,
    pub target_id: Option<String>,
    pub target_metadata_json: Option<String>,
    #[serde(default)]
    pub root_target: Option<TransferTargetMetadata>,
    #[serde(default)]
    pub file_target: Option<TransferTargetMetadata>,
    pub checkpoint_b64: Option<String>,
    pub error: Option<String>,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub retry_after: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub error_details: Vec<String>,
    pub owner_epoch: u64,
    pub updated_at_ms: i64,
}

impl std::fmt::Debug for TransferState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransferState")
            .field("transfer_id", &self.transfer_id)
            .field("namespace", &self.namespace)
            .field("command_id", &self.command_id)
            .field("attempt", &self.attempt)
            .field("claim_worker_id", &self.claim_worker_id)
            .field("claim_token", &self.claim_token.as_ref().map(|_| "<redacted>"))
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("executor", &self.executor)
            .field("account_id", &self.account_id)
            .field("subscription_item_id", &self.subscription_item_id)
            .field("run_kind", &self.run_kind)
            .field("worker_pid", &self.worker_pid)
            .field("state", &self.state)
            .field("bytes_received", &self.bytes_received)
            .field("staged_bytes", &self.staged_bytes)
            .field("expected_bytes", &self.expected_bytes)
            .field("targets_discovered", &self.targets_discovered)
            .field("target_id", &self.target_id)
            .field("error", &self.error)
            .field("error_code", &self.error_code)
            .field("retry_after", &self.retry_after)
            .field("error_details", &self.error_details)
            .field("owner_epoch", &self.owner_epoch)
            .field("updated_at_ms", &self.updated_at_ms)
            .finish()
    }
}

/// Pinned plugin endpoint executed by a detached transfer worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TransferPluginEndpoint {
    Executable {
        path: PathBuf,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default)]
        cwd: Option<PathBuf>,
    },
    DevelopmentSocket {
        socket_path: PathBuf,
    },
}

/// Operation executed by a detached transfer worker against its pinned plugin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TransferOperation {
    Read {
        target_id: String,
        #[serde(default)]
        display_name: Option<String>,
        version: String,
        #[serde(default)]
        offset: u64,
        #[serde(default)]
        length: u64,
        #[serde(default)]
        expected_bytes: Option<u64>,
        #[serde(default)]
        context_b64: Option<String>,
        #[serde(default)]
        target_metadata_json: Option<String>,
    },
    Discover {
        #[serde(default)]
        target: String,
        #[serde(default)]
        context_b64: Option<String>,
        #[serde(default)]
        checkpoint_b64: Option<String>,
        #[serde(default)]
        backfill_through_b64: Option<String>,
        #[serde(default)]
        initial_discovery: bool,
        #[serde(default = "default_page_size")]
        page_size: u32,
        #[serde(default)]
        describe_only: bool,
        #[serde(default)]
        read_discovered_file: bool,
    },
}

fn default_page_size() -> u32 {
    64
}

fn default_capacity_limit() -> usize {
    MAX_REGISTERED
}

fn default_slot_count() -> usize {
    1
}

fn default_call_timeout_ms() -> u64 {
    60_000
}

fn default_startup_timeout_ms() -> u64 {
    5_000
}

fn default_shutdown_timeout_ms() -> u64 {
    2_000
}

fn default_detach_session() -> bool {
    true
}

/// Specification written for and consumed by a detached `TransferWorker`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferSpec {
    pub transfer_id: String,
    #[serde(default = "default_job_namespace")]
    pub namespace: String,
    pub command_id: String,
    pub attempt: i64,
    #[serde(default)]
    pub claim_worker_id: String,
    #[serde(default)]
    pub claim_token: Option<String>,
    pub plugin_id: String,
    pub artifact: String,
    pub executor: String,
    #[serde(default)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub subscription_item_id: Option<String>,
    pub run_kind: String, // "ordinary" | "history" | "exclusive" | "file"
    pub data_root: PathBuf,
    pub cas_root: PathBuf,
    #[serde(default)]
    pub capacity_ledger_dir: Option<PathBuf>,
    #[serde(default = "default_capacity_limit")]
    pub capacity_limit: usize,
    #[serde(default = "default_slot_count")]
    pub slot_count: usize,
    pub worker_binary: PathBuf,
    pub plugin: TransferPluginEndpoint,
    pub operation: TransferOperation,
    pub owner_epoch: u64,
    #[serde(default = "default_call_timeout_ms")]
    pub call_timeout_ms: u64,
    #[serde(default = "default_startup_timeout_ms")]
    pub startup_timeout_ms: u64,
    #[serde(default = "default_shutdown_timeout_ms")]
    pub shutdown_timeout_ms: u64,
    #[serde(default = "default_detach_session")]
    pub detach_session: bool,
}

impl std::fmt::Debug for TransferSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransferSpec")
            .field("transfer_id", &self.transfer_id)
            .field("namespace", &self.namespace)
            .field("command_id", &self.command_id)
            .field("attempt", &self.attempt)
            .field("claim_worker_id", &self.claim_worker_id)
            .field("claim_token", &self.claim_token.as_ref().map(|_| "<redacted>"))
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("executor", &self.executor)
            .field("run_kind", &self.run_kind)
            .field("owner_epoch", &self.owner_epoch)
            .finish()
    }
}

impl TransferSpec {
    /// Validate spec fields before spawning or running a transfer worker.
    pub fn validate(&self) -> Result<(), TransferError> {
        validate_safe_id(&self.transfer_id, "transfer_id")?;
        if self.namespace.is_empty() || self.namespace.len() > 128 {
            return Err(TransferError::Invalid("invalid job namespace".into()));
        }
        if self.command_id.is_empty() || self.command_id.len() > 256 {
            return Err(TransferError::Invalid("invalid command_id".into()));
        }
        if self.attempt <= 0 {
            return Err(TransferError::Invalid("attempt must be positive".into()));
        }
        if self.plugin_id.is_empty()
            || self.plugin_id.len() > 256
            || self.artifact.is_empty()
            || self.artifact.len() > 256
            || self.executor.is_empty()
            || self.executor.len() > 256
        {
            return Err(TransferError::Invalid(
                "plugin_id, artifact, and executor must be non-empty".into(),
            ));
        }
        if !matches!(
            self.run_kind.as_str(),
            "ordinary" | "history" | "exclusive" | "file"
        ) {
            return Err(TransferError::Invalid(format!(
                "unsupported run_kind: {}",
                self.run_kind
            )));
        }
        if self.capacity_limit == 0 || self.slot_count == 0 || self.slot_count > self.capacity_limit
        {
            return Err(TransferError::Invalid(
                "invalid capacity_limit or slot_count".into(),
            ));
        }
        if self.call_timeout_ms == 0
            || self.startup_timeout_ms == 0
            || self.shutdown_timeout_ms == 0
        {
            return Err(TransferError::Invalid("timeouts must be non-zero".into()));
        }
        Ok(())
    }

    /// Expected control socket path for this transfer under `<data_root>/transfers/`.
    pub fn socket_path(&self) -> PathBuf {
        self.data_root
            .join("transfers")
            .join(format!("{}.sock", self.transfer_id))
    }

    /// Expected atomic JSON manifest path under `<data_root>/transfers/`.
    pub fn manifest_path(&self) -> PathBuf {
        self.data_root
            .join("transfers")
            .join(format!("{}.json", self.transfer_id))
    }

    /// Expected stage bytes path under `<data_root>/staging/transfers/`.
    pub fn stage_path(&self) -> PathBuf {
        self.data_root
            .join("staging")
            .join("transfers")
            .join(format!("{}.part", self.transfer_id))
    }

    /// Expected chunk hash log path under `<data_root>/staging/transfers/`.
    pub fn chunks_path(&self) -> PathBuf {
        self.data_root
            .join("staging")
            .join("transfers")
            .join(format!("{}.chunks", self.transfer_id))
    }

    /// Expected exclusive lock path under `<data_root>/staging/transfers/`.
    pub fn lock_path(&self) -> PathBuf {
        self.data_root
            .join("staging")
            .join("transfers")
            .join(format!("{}.lock", self.transfer_id))
    }

    /// Persist this specification atomically with mode `0600`.
    pub fn write_to_file(&self, path: &Path) -> Result<(), TransferError> {
        self.validate()?;
        write_json_atomic(path, self)?;
        Ok(())
    }

    /// Read and validate a transfer specification from a private regular file.
    pub fn read_from_file(path: &Path) -> Result<Self, TransferError> {
        regular_or_missing(path)?;
        let bytes = fs::read(path)?;
        let spec: Self = serde_json::from_slice(&bytes)?;
        spec.validate()?;
        Ok(spec)
    }
}

/// Control RPC request sent over `<data_root>/transfers/<transfer_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TransferRequest {
    Status,
    Attach {
        host_id: String,
        writer_epoch: u64,
    },
    UpdateLease {
        writer_epoch: u64,
        worker_id: String,
        claim_token: String,
    },
    AckPublished {
        writer_epoch: u64,
    },
    Cancel {
        writer_epoch: u64,
    },
}

/// Control RPC response sent over `<data_root>/transfers/<transfer_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum TransferResponse {
    Ok { state: TransferState },
    Error { code: String, message: String },
}

/// Typed error returned by detached transfer workers and clients.
#[derive(Debug, thiserror::Error)]
pub enum TransferError {
    #[error("transfer request fenced for epoch {requested_epoch}: {message}")]
    Fenced {
        requested_epoch: u64,
        message: String,
    },
    #[error("transfer RPC error ({code}): {message}")]
    Remote { code: String, message: String },
    #[error("shared process capacity exhausted")]
    Capacity,
    #[error("invalid transfer configuration: {0}")]
    Invalid(String),
    #[error("transfer integrity verification failed: {0}")]
    Integrity(String),
    #[error("plugin execution failed: {0}")]
    Plugin(String),
    #[error("plugin RPC failed ({code}): {message}")]
    PluginRpc {
        code: String,
        message: String,
        retry_after: Option<String>,
        details: Vec<String>,
    },
    #[error("CAS fence check failed: {0}")]
    FileStore(String),
    #[error("transfer I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("transfer JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

impl TransferError {
    /// Whether this failure represents a stale-epoch fence rejection (`"fenced"`).
    pub fn is_fenced(&self) -> bool {
        matches!(self, Self::Fenced { .. })
    }
}

struct WorkerShared {
    state: TransferState,
    attached_host: Option<String>,
    manifest_path: PathBuf,
    terminating: bool,
}

impl WorkerShared {
    fn persist(&self) -> io::Result<()> {
        write_json_atomic(&self.manifest_path, &self.state)
    }
}

enum ControlCommand {
    AckPublished {
        writer_epoch: u64,
        reply: oneshot::Sender<TransferResponse>,
    },
    Cancel {
        writer_epoch: u64,
        reply: oneshot::Sender<TransferResponse>,
    },
}

struct StreamCompleted {
    bytes_received: u64,
    staged_bytes: u64,
    sha256: Option<String>,
    blake3: Option<String>,
    targets_discovered: u64,
    target_id: Option<String>,
    target_metadata_json: Option<String>,
    root_target: Option<TransferTargetMetadata>,
    file_target: Option<TransferTargetMetadata>,
    checkpoint_b64: Option<String>,
}

/// Detached execution unit for a single pinned plugin transfer.
pub struct TransferWorker;

impl TransferWorker {
    /// Spawn a detached `trove-nas transfer-worker --spec-file <path>` subprocess directly.
    /// The spawned child calls `setsid()` on startup so parent exit never kills it.
    pub fn spawn_detached(spec: &TransferSpec) -> Result<u32, TransferError> {
        spec.validate()?;
        let binary = verify_pinned_executable(&spec.worker_binary)?;
        let transfers_dir = spec.data_root.join("transfers");
        ensure_private_dir(&transfers_dir)?;
        let spec_path = transfers_dir.join(format!("{}.spec.json", spec.transfer_id));
        spec.write_to_file(&spec_path)?;
        let child = tokio::process::Command::new(binary)
            .arg("transfer-worker")
            .arg("--spec-file")
            .arg(&spec_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(false)
            .spawn()?;
        let pid = child
            .id()
            .ok_or_else(|| TransferError::Invalid("spawned transfer worker has no PID".into()))?;
        if spec.detach_session {
            record_detached_worker_pidfile(pid, pid);
        }
        Ok(pid)
    }

    /// Run a transfer worker to completion (acknowledged, cancelled, or failed).
    ///
    /// Disconnecting control UDS clients never interrupts or cancels the active
    /// plugin stream. Completion buffers `ReadyToPublish` until a host with a
    /// current `<cas_root>/writer.epoch` acknowledges publication or cancels.
    pub async fn run(spec: TransferSpec) -> Result<TransferState, TransferError> {
        Self::run_with_watch(spec, None).await
    }

    /// Variant of [`Self::run`] publishing phase transitions on `phase_tx`.
    pub async fn run_with_watch(
        spec: TransferSpec,
        phase_tx: Option<tokio::sync::watch::Sender<TransferPhase>>,
    ) -> Result<TransferState, TransferError> {
        spec.validate()?;
        if spec.detach_session {
            // Detach into our own session/process group so Host A shutdown or signals
            // sent to Host A's process group cannot terminate this worker.
            let _ = nix::unistd::setsid();
            let pid = std::process::id();
            let pgid = u32::try_from(nix::unistd::getpgrp().as_raw()).unwrap_or(pid);
            record_detached_worker_pidfile(pid, pgid);
        }

        let transfers_dir = spec.data_root.join("transfers");
        let staging_dir = spec.data_root.join("staging").join("transfers");
        ensure_private_dir(&transfers_dir)?;
        ensure_private_dir(&staging_dir)?;

        let file_store =
            FileStore::open(&spec.cas_root).map_err(|e| TransferError::FileStore(e.to_string()))?;

        let ledger_dir = spec
            .capacity_ledger_dir
            .clone()
            .unwrap_or_else(|| spec.data_root.clone());
        let ledger = SharedCapacityLedger::open(&ledger_dir, spec.capacity_limit)?;
        let pid = std::process::id();
        let holder_id = format!("transfer:{}", spec.transfer_id);
        let mut slot_guard: Option<ExternalSlotGuard> = Some(
            ledger
                .reserve_external(&holder_id, spec.slot_count)
                .map_err(|error| match error {
                    weft_plugin_host::Error::Capacity => TransferError::Capacity,
                    other => TransferError::Plugin(other.to_string()),
                })?,
        );

        let lock_path = spec.lock_path();
        let lock_file = open_private_regular(&lock_path, true, true, true, false)?;
        let stage_lock = FileLock::try_exclusive(lock_file).map_err(|error| match error {
            fs::TryLockError::WouldBlock => {
                TransferError::Invalid("transfer staging lock is already held".into())
            }
            fs::TryLockError::Error(io_err) => TransferError::Io(io_err),
        })?;

        let manifest_path = spec.manifest_path();
        let socket_path = spec.socket_path();
        let stage_path = spec.stage_path();
        let chunks_path = spec.chunks_path();
        let (_bound_socket, listener) = BoundSocket::bind(&socket_path)?;

        let (initial_target_id, initial_expected, initial_meta, initial_file_target) = match &spec.operation {
            TransferOperation::Read {
                target_id,
                display_name,
                version,
                expected_bytes,
                target_metadata_json,
                ..
            } => (
                Some(target_id.clone()),
                *expected_bytes,
                target_metadata_json.clone(),
                Some(TransferTargetMetadata {
                    id: target_id.clone(),
                    name: display_name.clone().unwrap_or_else(|| target_id.clone()),
                    version: version.clone(),
                    size: *expected_bytes,
                    directory: false,
                    public_metadata_b64: None,
                }),
            ),
            TransferOperation::Discover { target, .. } => (
                (!target.is_empty()).then(|| target.clone()),
                None,
                None,
                None,
            ),
        };

        let initial_state = TransferState {
            transfer_id: spec.transfer_id.clone(),
            namespace: spec.namespace.clone(),
            command_id: spec.command_id.clone(),
            attempt: spec.attempt,
            claim_worker_id: spec.claim_worker_id.clone(),
            claim_token: spec.claim_token.clone(),
            plugin_id: spec.plugin_id.clone(),
            artifact: spec.artifact.clone(),
            executor: spec.executor.clone(),
            account_id: spec.account_id.clone(),
            subscription_item_id: spec.subscription_item_id.clone(),
            run_kind: spec.run_kind.clone(),
            worker_pid: pid,
            stage_path: stage_path.clone(),
            chunks_path: chunks_path.clone(),
            socket_path: socket_path.clone(),
            state: TransferPhase::Starting,
            bytes_received: 0,
            staged_bytes: 0,
            expected_bytes: initial_expected,
            sha256: None,
            blake3: None,
            targets_discovered: 0,
            target_id: initial_target_id,
            target_metadata_json: initial_meta,
            root_target: None,
            file_target: initial_file_target,
            checkpoint_b64: match &spec.operation {
                TransferOperation::Discover { checkpoint_b64, .. } => checkpoint_b64.clone(),
                TransferOperation::Read { .. } => None,
            },
            error: None,
            error_code: None,
            retry_after: None,
            error_details: Vec::new(),
            owner_epoch: spec.owner_epoch,
            updated_at_ms: now_ms(),
        };

        let shared = Arc::new(Mutex::new(WorkerShared {
            state: initial_state,
            attached_host: None,
            manifest_path: manifest_path.clone(),
            terminating: false,
        }));
        shared.lock().expect("transfer shared lock").persist()?;

        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ControlCommand>(16);
        let server_stop = CancellationToken::new();
        let stream_cancel = CancellationToken::new();

        let control_task = tokio::spawn(serve_control_socket(
            listener,
            shared.clone(),
            file_store.clone(),
            cmd_tx,
            stream_cancel.clone(),
            server_stop.clone(),
        ));

        let plugin_host = Arc::new(PluginHost::with_capacity(
            ProviderCapacity::new(1, 1)
                .map_err(|error| TransferError::Plugin(error.to_string()))?,
        ));

        let stream_spec = spec.clone();
        let stream_host = plugin_host.clone();
        let stream_shared = shared.clone();
        let stream_stop = stream_cancel.clone();
        let stream_phase_tx = phase_tx.clone();
        let mut stream_task = Some(tokio::spawn(async move {
            execute_plugin_transfer(
                stream_spec,
                stream_host,
                stream_shared,
                stream_phase_tx,
                stream_stop,
            )
            .await
        }));

        let final_result = loop {
            if let Some(task) = stream_task.as_mut() {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(ControlCommand::Cancel { writer_epoch, reply }) => {
                                stream_cancel.cancel();
                                if let Some(handle) = stream_task.take() {
                                    let _ = handle.await;
                                }
                                let _ = plugin_host.close().await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                cleanup_transfer_files(&stage_path, &chunks_path, &lock_path, &manifest_path);
                                let state = finalize_state(
                                    &shared,
                                    TransferPhase::Cancelled,
                                    Some(writer_epoch),
                                    None,
                                );
                                if let Some(tx) = &phase_tx {
                                    let _ = tx.send(TransferPhase::Cancelled);
                                }
                                let _ = reply.send(TransferResponse::Ok { state: state.clone() });
                                break Ok(state);
                            }
                            Some(ControlCommand::AckPublished { reply, .. }) => {
                                let _ = reply.send(TransferResponse::Error {
                                    code: "not_ready".into(),
                                    message: "transfer is not ready to publish".into(),
                                });
                            }
                            None => {
                                stream_cancel.cancel();
                                if let Some(handle) = stream_task.take() {
                                    let _ = handle.await;
                                }
                                let _ = plugin_host.close().await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                break Err(TransferError::Invalid("control loop closed unexpectedly".into()));
                            }
                        }
                    }
                    joined = task => {
                        stream_task = None;
                        match joined {
                            Ok(Ok(completed)) => {
                                {
                                    let mut guard = shared.lock().expect("transfer shared lock");
                                    guard.state.state = TransferPhase::ReadyToPublish;
                                    guard.state.bytes_received = completed.bytes_received;
                                    guard.state.staged_bytes = completed.staged_bytes;
                                    guard.state.sha256 = completed.sha256;
                                    guard.state.blake3 = completed.blake3;
                                    guard.state.targets_discovered = completed.targets_discovered;
                                    if completed.target_id.is_some() {
                                        guard.state.target_id = completed.target_id;
                                    }
                                    if completed.target_metadata_json.is_some() {
                                        guard.state.target_metadata_json = completed.target_metadata_json;
                                    }
                                    if completed.root_target.is_some() {
                                        guard.state.root_target = completed.root_target;
                                    }
                                    if completed.file_target.is_some() {
                                        guard.state.file_target = completed.file_target;
                                    }
                                    if completed.checkpoint_b64.is_some() {
                                        guard.state.checkpoint_b64 = completed.checkpoint_b64;
                                    }
                                    guard.state.updated_at_ms = now_ms();
                                    let _ = guard.persist();
                                }
                                if let Some(tx) = &phase_tx {
                                    let _ = tx.send(TransferPhase::ReadyToPublish);
                                }
                                // Stay alive in ReadyToPublish until Active Host acknowledges or cancels.
                            }
                            Ok(Err(error)) => {
                                let _ = plugin_host.close().await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                // If a Cancel command already arrived while winding down, finish it cleanly.
                                if let Ok(ControlCommand::Cancel { writer_epoch, reply }) = cmd_rx.try_recv() {
                                    cleanup_transfer_files(&stage_path, &chunks_path, &lock_path, &manifest_path);
                                    let state = finalize_state(
                                        &shared,
                                        TransferPhase::Cancelled,
                                        Some(writer_epoch),
                                        None,
                                    );
                                    let _ = reply.send(TransferResponse::Ok { state: state.clone() });
                                    break Ok(state);
                                }
                                let _ = remove_if_present(&stage_path);
                                let _ = remove_if_present(&chunks_path);
                                let _ = remove_if_present(&lock_path);
                                {
                                    let mut guard = shared.lock().expect("transfer shared lock");
                                    guard.state.state = TransferPhase::Failed;
                                    guard.state.error = Some(error.to_string());
                                    if let TransferError::PluginRpc {
                                        code,
                                        message,
                                        retry_after,
                                        details,
                                    } = &error
                                    {
                                        guard.state.error = Some(message.clone());
                                        guard.state.error_code = Some(code.clone());
                                        guard.state.retry_after = retry_after.clone();
                                        guard.state.error_details = details.clone();
                                    }
                                    guard.state.updated_at_ms = now_ms();
                                    let _ = guard.persist();
                                }
                                if let Some(tx) = &phase_tx {
                                    let _ = tx.send(TransferPhase::Failed);
                                }
                                break Err(error);
                            }
                            Err(join_err) => {
                                let _ = plugin_host.close().await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                break Err(TransferError::Plugin(format!(
                                    "transfer execution task panicked: {join_err}"
                                )));
                            }
                        }
                    }
                }
            } else {
                // Transfer is ReadyToPublish: wait for current-epoch AckPublished or Cancel.
                match cmd_rx.recv().await {
                    Some(ControlCommand::AckPublished {
                        writer_epoch,
                        reply,
                    }) => {
                        let _ = plugin_host.close().await;
                        release_slot_guard(&mut slot_guard);
                        drop(stage_lock);
                        cleanup_transfer_files(
                            &stage_path,
                            &chunks_path,
                            &lock_path,
                            &manifest_path,
                        );
                        let state = finalize_state(
                            &shared,
                            TransferPhase::Acknowledged,
                            Some(writer_epoch),
                            None,
                        );
                        if let Some(tx) = &phase_tx {
                            let _ = tx.send(TransferPhase::Acknowledged);
                        }
                        let _ = reply.send(TransferResponse::Ok {
                            state: state.clone(),
                        });
                        break Ok(state);
                    }
                    Some(ControlCommand::Cancel {
                        writer_epoch,
                        reply,
                    }) => {
                        let _ = plugin_host.close().await;
                        release_slot_guard(&mut slot_guard);
                        drop(stage_lock);
                        cleanup_transfer_files(
                            &stage_path,
                            &chunks_path,
                            &lock_path,
                            &manifest_path,
                        );
                        let state = finalize_state(
                            &shared,
                            TransferPhase::Cancelled,
                            Some(writer_epoch),
                            None,
                        );
                        let _ = reply.send(TransferResponse::Ok {
                            state: state.clone(),
                        });
                        break Ok(state);
                    }
                    None => {
                        let _ = plugin_host.close().await;
                        release_slot_guard(&mut slot_guard);
                        drop(stage_lock);
                        break Err(TransferError::Invalid(
                            "control loop closed before acknowledgement".into(),
                        ));
                    }
                }
            }
        };

        server_stop.cancel();
        let _ = control_task.await;
        // `_bound_socket` drops here and removes `<transfer_id>.sock` cleanly.
        final_result
    }
}

fn release_slot_guard(guard: &mut Option<ExternalSlotGuard>) {
    if let Some(slot) = guard.take() {
        let _ = slot.release();
    }
}

fn finalize_state(
    shared: &Arc<Mutex<WorkerShared>>,
    phase: TransferPhase,
    writer_epoch: Option<u64>,
    error: Option<String>,
) -> TransferState {
    let mut guard = shared.lock().expect("transfer shared lock");
    guard.state.state = phase;
    if let Some(epoch) = writer_epoch {
        guard.state.owner_epoch = epoch;
    }
    if error.is_some() {
        guard.state.error = error;
    }
    guard.state.updated_at_ms = now_ms();
    guard.state.clone()
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn cleanup_transfer_files(
    stage_path: &Path,
    chunks_path: &Path,
    lock_path: &Path,
    manifest_path: &Path,
) {
    let _ = remove_if_present(stage_path);
    let _ = remove_if_present(chunks_path);
    let _ = remove_if_present(lock_path);
    let _ = remove_if_present(manifest_path);
}

fn validate_writer_epoch(
    file_store: &FileStore,
    observed_owner_epoch: u64,
    requested_epoch: u64,
) -> Result<u64, TransferResponse> {
    let disk_epoch = match file_store.read_writer_epoch() {
        Ok(Some((epoch, _))) => epoch,
        Ok(None) => 0,
        Err(error) => {
            return Err(TransferResponse::Error {
                code: "internal".into(),
                message: format!("failed to read CAS writer epoch: {error}"),
            });
        }
    };
    let required_min = disk_epoch.max(observed_owner_epoch);
    if requested_epoch < required_min || (disk_epoch > 0 && requested_epoch != disk_epoch) {
        return Err(TransferResponse::Error {
            code: "fenced".into(),
            message: format!(
                "writer epoch {requested_epoch} fenced against authoritative epoch {required_min}"
            ),
        });
    }
    Ok(requested_epoch)
}

async fn serve_control_socket(
    listener: tokio::net::UnixListener,
    shared: Arc<Mutex<WorkerShared>>,
    file_store: FileStore,
    cmd_tx: mpsc::Sender<ControlCommand>,
    stream_cancel: CancellationToken,
    stop: CancellationToken,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                let shared = shared.clone();
                let file_store = file_store.clone();
                let cmd_tx = cmd_tx.clone();
                let stream_cancel = stream_cancel.clone();
                let conn_stop = stop.clone();
                connections.spawn(async move {
                    handle_control_connection(
                        stream,
                        shared,
                        file_store,
                        cmd_tx,
                        stream_cancel,
                        conn_stop,
                    )
                    .await;
                });
            }
        }
    }
    drop(listener);
    // Allow brief window for final in-flight responses (such as AckPublished OK) to flush.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
}

async fn handle_control_connection(
    mut stream: UnixStream,
    shared: Arc<Mutex<WorkerShared>>,
    file_store: FileStore,
    cmd_tx: mpsc::Sender<ControlCommand>,
    stream_cancel: CancellationToken,
    stop: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame::<TransferRequest>(&mut stream) => {
                match frame {
                    Ok(Some(req)) => req,
                    // Disconnecting a host client NEVER cancels or pauses the transfer!
                    Ok(None) | Err(_) => break,
                }
            }
        };

        let response = match request {
            TransferRequest::Status => {
                let state = shared.lock().expect("transfer shared lock").state.clone();
                TransferResponse::Ok { state }
            }
            TransferRequest::Attach {
                host_id,
                writer_epoch,
            } => {
                if host_id.is_empty() || host_id.len() > 256 {
                    TransferResponse::Error {
                        code: "invalid".into(),
                        message: "host_id must be non-empty".into(),
                    }
                } else {
                    let observed = shared
                        .lock()
                        .expect("transfer shared lock")
                        .state
                        .owner_epoch;
                    match validate_writer_epoch(&file_store, observed, writer_epoch) {
                        Err(err_resp) => err_resp,
                        Ok(valid_epoch) => {
                            let mut guard = shared.lock().expect("transfer shared lock");
                            guard.attached_host = Some(host_id);
                            guard.state.owner_epoch = valid_epoch;
                            guard.state.updated_at_ms = now_ms();
                            let _ = guard.persist();
                            TransferResponse::Ok {
                                state: guard.state.clone(),
                            }
                        }
                    }
                }
            }
            TransferRequest::UpdateLease {
                writer_epoch,
                worker_id,
                claim_token,
            } => {
                if worker_id.is_empty()
                    || worker_id.len() > 256
                    || claim_token.is_empty()
                    || claim_token.len() > 256
                {
                    TransferResponse::Error {
                        code: "invalid".into(),
                        message: "worker_id and claim_token must be non-empty".into(),
                    }
                } else {
                    let observed = shared
                        .lock()
                        .expect("transfer shared lock")
                        .state
                        .owner_epoch;
                    match validate_writer_epoch(&file_store, observed, writer_epoch) {
                        Err(err_resp) => err_resp,
                        Ok(valid_epoch) => {
                            let mut guard = shared.lock().expect("transfer shared lock");
                            guard.state.owner_epoch = valid_epoch;
                            guard.state.claim_worker_id = worker_id;
                            guard.state.claim_token = Some(claim_token);
                            guard.state.updated_at_ms = now_ms();
                            let _ = guard.persist();
                            TransferResponse::Ok {
                                state: guard.state.clone(),
                            }
                        }
                    }
                }
            }
            TransferRequest::AckPublished { writer_epoch } => {
                let check = {
                    let mut guard = shared.lock().expect("transfer shared lock");
                    if let Err(err_resp) =
                        validate_writer_epoch(&file_store, guard.state.owner_epoch, writer_epoch)
                    {
                        Err(err_resp)
                    } else if guard.terminating {
                        Err(TransferResponse::Error {
                            code: "already_terminating".into(),
                            message: "transfer termination already in progress".into(),
                        })
                    } else if guard.state.state != TransferPhase::ReadyToPublish {
                        Err(TransferResponse::Error {
                            code: "not_ready".into(),
                            message: format!(
                                "cannot acknowledge transfer in phase {:?}",
                                guard.state.state
                            ),
                        })
                    } else {
                        guard.terminating = true;
                        Ok(())
                    }
                };
                match check {
                    Err(err_resp) => err_resp,
                    Ok(()) => {
                        let (reply_tx, reply_rx) = oneshot::channel();
                        if cmd_tx
                            .send(ControlCommand::AckPublished {
                                writer_epoch,
                                reply: reply_tx,
                            })
                            .await
                            .is_err()
                        {
                            TransferResponse::Error {
                                code: "closed".into(),
                                message: "transfer worker is already closed".into(),
                            }
                        } else {
                            reply_rx.await.unwrap_or_else(|_| TransferResponse::Error {
                                code: "closed".into(),
                                message: "transfer worker stopped during acknowledgement".into(),
                            })
                        }
                    }
                }
            }
            TransferRequest::Cancel { writer_epoch } => {
                let check = {
                    let mut guard = shared.lock().expect("transfer shared lock");
                    if let Err(err_resp) =
                        validate_writer_epoch(&file_store, guard.state.owner_epoch, writer_epoch)
                    {
                        Err(err_resp)
                    } else if guard.terminating {
                        Err(TransferResponse::Error {
                            code: "already_terminating".into(),
                            message: "transfer termination already in progress".into(),
                        })
                    } else {
                        guard.terminating = true;
                        Ok(())
                    }
                };
                match check {
                    Err(err_resp) => err_resp,
                    Ok(()) => {
                        stream_cancel.cancel();
                        let (reply_tx, reply_rx) = oneshot::channel();
                        if cmd_tx
                            .send(ControlCommand::Cancel {
                                writer_epoch,
                                reply: reply_tx,
                            })
                            .await
                            .is_err()
                        {
                            TransferResponse::Error {
                                code: "closed".into(),
                                message: "transfer worker is already closed".into(),
                            }
                        } else {
                            reply_rx.await.unwrap_or_else(|_| TransferResponse::Error {
                                code: "closed".into(),
                                message: "transfer worker stopped during cancellation".into(),
                            })
                        }
                    }
                }
            }
        };

        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }
    }
}

enum WriterMessage {
    Data(Vec<u8>),
    Sync,
}

struct StageDigestSummary {
    staged_bytes: u64,
    sha256: String,
    blake3: String,
}

struct StageFileWriter {
    tx: mpsc::Sender<WriterMessage>,
    flushed_bytes: Arc<AtomicU64>,
    join: tokio::task::JoinHandle<io::Result<StageDigestSummary>>,
}

impl StageFileWriter {
    fn spawn(
        stage_path: PathBuf,
        chunks_path: PathBuf,
        transfer_id: String,
        target_id: String,
        version: String,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<WriterMessage>(4);
        let flushed_bytes = Arc::new(AtomicU64::new(0));
        let flushed_ref = flushed_bytes.clone();
        let join = tokio::task::spawn_blocking(move || -> io::Result<StageDigestSummary> {
            let mut part = open_private_regular(&stage_path, true, true, true, true)?;
            let mut chunks = open_private_regular(&chunks_path, true, true, true, true)?;

            let mut header_hasher = blake3::Hasher::new_derive_key(CHUNK_LOG_CONTEXT);
            for field in [
                transfer_id.as_bytes(),
                target_id.as_bytes(),
                version.as_bytes(),
            ] {
                header_hasher.update(&(field.len() as u64).to_le_bytes());
                header_hasher.update(field);
            }
            chunks.write_all(header_hasher.finalize().as_bytes())?;

            let mut sha256 = Sha256::new();
            let mut whole_blake3 = blake3::Hasher::new();
            let mut block_blake3 = blake3::Hasher::new();
            let mut block_filled = 0usize;
            let mut total_written = 0u64;

            while let Some(msg) = rx.blocking_recv() {
                match msg {
                    WriterMessage::Data(data) => {
                        part.write_all(&data)?;
                        sha256.update(&data);
                        whole_blake3.update(&data);

                        let mut slice = data.as_slice();
                        while !slice.is_empty() {
                            let take = slice.len().min(CHUNK_SIZE - block_filled);
                            block_blake3.update(&slice[..take]);
                            block_filled += take;
                            if block_filled == CHUNK_SIZE {
                                chunks.write_all(block_blake3.finalize().as_bytes())?;
                                block_blake3.reset();
                                block_filled = 0;
                            }
                            slice = &slice[take..];
                        }

                        total_written = total_written
                            .checked_add(data.len() as u64)
                            .ok_or_else(|| io::Error::other("staged byte count overflow"))?;
                        flushed_ref.store(total_written, Ordering::Release);
                    }
                    WriterMessage::Sync => {
                        part.sync_data()?;
                        chunks.sync_data()?;
                    }
                }
            }

            if block_filled > 0 {
                chunks.write_all(block_blake3.finalize().as_bytes())?;
            }
            part.sync_all()?;
            chunks.sync_all()?;
            if let Some(parent) = stage_path.parent() {
                File::open(parent)?.sync_all()?;
            }

            Ok(StageDigestSummary {
                staged_bytes: total_written,
                sha256: hex_lower(&sha256.finalize()),
                blake3: whole_blake3.finalize().to_hex().to_string(),
            })
        });

        Self {
            tx,
            flushed_bytes,
            join,
        }
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), TransferError> {
        self.tx
            .send(WriterMessage::Data(data))
            .await
            .map_err(|_| TransferError::Io(io::Error::other("stage writer stopped")))
    }

    async fn request_sync(&self) -> Result<(), TransferError> {
        self.tx
            .send(WriterMessage::Sync)
            .await
            .map_err(|_| TransferError::Io(io::Error::other("stage writer stopped")))
    }

    fn staged_bytes(&self) -> u64 {
        self.flushed_bytes.load(Ordering::Acquire)
    }

    async fn finish(self) -> Result<StageDigestSummary, TransferError> {
        drop(self.tx);
        self.join
            .await
            .map_err(|e| TransferError::Io(io::Error::other(format!("stage writer join: {e}"))))?
            .map_err(TransferError::Io)
    }

    async fn abort(self) {
        drop(self.tx);
        let _ = self.join.await;
    }
}

fn extract_retry_after(rpc: &connectrpc::ConnectError) -> Option<String> {
    [rpc.response_headers(), rpc.trailers()]
        .into_iter()
        .flat_map(|headers| headers.get_all("retry-after"))
        .filter_map(|value| value.to_str().ok().map(str::trim))
        .find(|value| !value.is_empty())
        .map(str::to_owned)
}

fn plugin_error_to_transfer(error: weft_plugin_host::Error) -> TransferError {
    match &error {
        weft_plugin_host::Error::Rpc(rpc)
        | weft_plugin_host::Error::RemoteTimeout(rpc)
        | weft_plugin_host::Error::Protocol(rpc) => TransferError::PluginRpc {
            code: rpc.code.as_str().to_owned(),
            message: rpc
                .message
                .clone()
                .unwrap_or_else(|| rpc.to_string()),
            retry_after: extract_retry_after(rpc),
            details: rpc.details.iter().map(|d| d.type_url.clone()).collect(),
        },
        weft_plugin_host::Error::Capacity => TransferError::Capacity,
        _ => TransferError::Plugin(error.to_string()),
    }
}

async fn execute_plugin_transfer(
    spec: TransferSpec,
    plugin_host: Arc<PluginHost>,
    shared: Arc<Mutex<WorkerShared>>,
    phase_tx: Option<tokio::sync::watch::Sender<TransferPhase>>,
    cancel: CancellationToken,
) -> Result<StreamCompleted, TransferError> {
    let endpoint = match &spec.plugin {
        TransferPluginEndpoint::Executable {
            path,
            args,
            env,
            cwd,
        } => {
            let verified = verify_pinned_executable(path)?;
            let mut exec = Executable::new(verified);
            exec.args = args.iter().map(Into::into).collect();
            exec.env = env.iter().map(|(k, v)| (k.into(), v.into())).collect();
            exec.cwd = cwd.clone();
            Endpoint::Executable(exec)
        }
        TransferPluginEndpoint::DevelopmentSocket { socket_path } => {
            Endpoint::DevelopmentSocket(socket_path.clone())
        }
    };

    let registration = Registration {
        plugin_id: spec.plugin_id.clone(),
        artifact: spec.artifact.clone(),
        endpoint,
        startup_timeout: Duration::from_millis(spec.startup_timeout_ms),
        shutdown_timeout: Duration::from_millis(spec.shutdown_timeout_ms),
    };

    let handle = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(TransferError::Plugin("transfer cancelled".into())),
        res = plugin_host.register_executor(&spec.executor, registration) => {
            res.map_err(|error| TransferError::Plugin(error.to_string()))?
        }
    };

    let attempt_num = u64::try_from(spec.attempt)
        .map_err(|_| TransferError::Invalid("attempt must be positive".into()))?;
    let attempt = Attempt::new(&spec.command_id, attempt_num)
        .map_err(|error| TransferError::Plugin(error.to_string()))?;
    attempt
        .bind_account_ref(spec.account_id.as_deref())
        .map_err(|error| TransferError::Plugin(error.to_string()))?;

    {
        let mut guard = shared.lock().expect("transfer shared lock");
        guard.state.state = TransferPhase::Running;
        guard.state.updated_at_ms = now_ms();
        guard.persist()?;
    }
    if let Some(tx) = &phase_tx {
        let _ = tx.send(TransferPhase::Running);
    }

    let call_timeout = Duration::from_millis(spec.call_timeout_ms);
    let stage_path = spec.stage_path();
    let chunks_path = spec.chunks_path();

    match &spec.operation {
        TransferOperation::Read {
            target_id,
            display_name,
            version,
            offset,
            length,
            expected_bytes,
            context_b64,
            target_metadata_json,
        } => {
            let context = match context_b64 {
                Some(b64) => decode_base64(b64)?,
                None => Vec::new(),
            };
            let target = Target {
                id: target_id.clone(),
                display_name: display_name.clone().unwrap_or_else(|| target_id.clone()),
                version: version.clone(),
                size: *expected_bytes,
                directory: false,
                ..Default::default()
            };
            let file_meta_struct = TransferTargetMetadata::from_sdk_target(&target);
            stream_read_to_stage(
                &handle,
                &attempt,
                target,
                *offset,
                (*length > 0).then_some(*length),
                context,
                *expected_bytes,
                target_metadata_json.clone(),
                None,
                Some(file_meta_struct),
                None,
                0,
                &spec.transfer_id,
                &stage_path,
                &chunks_path,
                call_timeout,
                &shared,
                &cancel,
            )
            .await
        }
        TransferOperation::Discover {
            target,
            context_b64,
            checkpoint_b64,
            backfill_through_b64,
            initial_discovery,
            page_size,
            describe_only,
            read_discovered_file,
        } => {
            let context = match context_b64 {
                Some(b64) => decode_base64(b64)?,
                None => Vec::new(),
            };
            let incremental = match (checkpoint_b64.as_deref(), backfill_through_b64.as_deref()) {
                (Some(after_b64), Some(through_b64)) => {
                    let after = decode_base64(after_b64)?;
                    let through = decode_base64(through_b64)?;
                    Some(IncrementalDiscovery {
                        start: Some(incremental_discovery::Start::Backfill(Box::new(
                            DiscoveryRange {
                                after,
                                through,
                                ..Default::default()
                            },
                        ))),
                        ..Default::default()
                    })
                    .into()
                }
                (Some(b64), None) if !b64.is_empty() => {
                    let checkpoint = decode_base64(b64)?;
                    Some(IncrementalDiscovery {
                        start: Some(incremental_discovery::Start::Checkpoint(checkpoint)),
                        ..Default::default()
                    })
                    .into()
                }
                _ if *initial_discovery => Some(IncrementalDiscovery {
                    start: None,
                    ..Default::default()
                })
                .into(),
                _ => Default::default(),
            };
            let request = DiscoverRequest {
                target: target.clone(),
                page_size: (*page_size).clamp(1, 128),
                context: context.clone(),
                describe_only: *describe_only,
                incremental,
                ..Default::default()
            };
            let mut stream = handle
                .discover_stream(&attempt, request, call_timeout)
                .map_err(plugin_error_to_transfer)?;

            let mut targets_discovered = 0u64;
            let mut latest_checkpoint: Option<String> = None;
            let mut first_file: Option<Target> = None;
            let mut entry_target: Option<Target> = None;
            let mut last_persist = Instant::now();

            loop {
                let next = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        attempt.cancel();
                        let _ = stream.cancel_and_wait().await;
                        return Err(TransferError::Plugin("transfer cancelled".into()));
                    }
                    msg = stream.message() => msg,
                };
                match next.map_err(plugin_error_to_transfer)? {
                    Some(frame) => {
                        if let Some(entry) = frame.entry.as_option() {
                            if entry_target.is_none() {
                                entry_target = Some(entry.clone());
                            }
                            if !entry.directory && first_file.is_none() {
                                first_file = Some(entry.clone());
                            }
                        }
                        targets_discovered =
                            targets_discovered.saturating_add(frame.targets.len() as u64);
                        if first_file.is_none() {
                            first_file = frame
                                .targets
                                .iter()
                                .find(|t| !t.directory && !t.version.is_empty())
                                .cloned();
                        }
                        if !frame.candidate_checkpoint.is_empty() {
                            latest_checkpoint = Some(encode_base64(&frame.candidate_checkpoint));
                        } else if let Some(last_cp) = frame.checkpoints.last()
                            && !last_cp.checkpoint.is_empty()
                        {
                            latest_checkpoint = Some(encode_base64(&last_cp.checkpoint));
                        } else if !frame.cursor.is_empty() {
                            latest_checkpoint = Some(encode_base64(&frame.cursor));
                        }

                        if last_persist.elapsed() >= CHECKPOINT_INTERVAL || frame.r#final {
                            let mut guard = shared.lock().expect("transfer shared lock");
                            guard.state.targets_discovered = targets_discovered;
                            guard.state.checkpoint_b64 = latest_checkpoint.clone();
                            guard.state.updated_at_ms = now_ms();
                            let _ = guard.persist();
                            last_persist = Instant::now();
                        }
                    }
                    None => break,
                }
            }

            let root_target = entry_target
                .as_ref()
                .filter(|entry| entry.directory)
                .map(TransferTargetMetadata::from_sdk_target);
            let target_meta = entry_target.as_ref().map(|entry| {
                serde_json::json!({
                    "id": entry.id,
                    "display_name": entry.display_name,
                    "version": entry.version,
                    "size": entry.size,
                    "directory": entry.directory,
                })
                .to_string()
            });

            if *read_discovered_file && let Some(file_target) = first_file {
                let expected = file_target.size;
                let file_meta_struct = TransferTargetMetadata::from_sdk_target(&file_target);
                let file_meta = serde_json::json!({
                    "id": file_target.id,
                    "display_name": file_target.display_name,
                    "version": file_target.version,
                    "size": file_target.size,
                    "directory": file_target.directory,
                })
                .to_string();
                return stream_read_to_stage(
                    &handle,
                    &attempt,
                    file_target,
                    0,
                    None,
                    context,
                    expected,
                    Some(file_meta),
                    root_target,
                    Some(file_meta_struct),
                    latest_checkpoint,
                    targets_discovered,
                    &spec.transfer_id,
                    &stage_path,
                    &chunks_path,
                    call_timeout,
                    &shared,
                    &cancel,
                )
                .await;
            }

            Ok(StreamCompleted {
                bytes_received: 0,
                staged_bytes: 0,
                sha256: None,
                blake3: None,
                targets_discovered,
                target_id: entry_target.as_ref().map(|e| e.id.clone()),
                target_metadata_json: target_meta,
                root_target,
                file_target: first_file.as_ref().map(TransferTargetMetadata::from_sdk_target),
                checkpoint_b64: latest_checkpoint,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_read_to_stage(
    handle: &weft_plugin_host::PluginHandle,
    attempt: &Attempt,
    target: Target,
    offset: u64,
    length: Option<u64>,
    context: Vec<u8>,
    expected_bytes: Option<u64>,
    target_metadata_json: Option<String>,
    root_target: Option<TransferTargetMetadata>,
    file_target: Option<TransferTargetMetadata>,
    checkpoint_b64: Option<String>,
    targets_discovered: u64,
    transfer_id: &str,
    stage_path: &Path,
    chunks_path: &Path,
    call_timeout: Duration,
    shared: &Arc<Mutex<WorkerShared>>,
    cancel: &CancellationToken,
) -> Result<StreamCompleted, TransferError> {
    let target_id = target.id.clone();
    let version = target.version.clone();
    let request = ReadRequest {
        target: Some(target).into(),
        offset,
        length,
        context,
        ..Default::default()
    };

    let mut stream = handle
        .read(attempt, request, call_timeout)
        .map_err(plugin_error_to_transfer)?;

    let writer = StageFileWriter::spawn(
        stage_path.to_path_buf(),
        chunks_path.to_path_buf(),
        transfer_id.to_owned(),
        target_id.clone(),
        version,
    );

    let mut bytes_received = 0u64;
    let mut last_checkpoint_bytes = 0u64;
    let mut last_checkpoint_time = Instant::now();

    loop {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                attempt.cancel();
                let _ = stream.cancel_and_wait().await;
                writer.abort().await;
                return Err(TransferError::Plugin("transfer cancelled".into()));
            }
            msg = stream.message() => msg,
        };
        match next {
            Ok(Some(frame)) => {
                if !frame.data.is_empty() {
                    bytes_received = bytes_received
                        .checked_add(frame.data.len() as u64)
                        .ok_or_else(|| {
                            TransferError::Integrity("received byte count overflow".into())
                        })?;
                    if let Err(err) = writer.write(frame.data).await {
                        attempt.cancel();
                        let _ = stream.cancel_and_wait().await;
                        writer.abort().await;
                        return Err(err);
                    }
                    {
                        let mut guard = shared.lock().expect("transfer shared lock");
                        guard.state.bytes_received = bytes_received;
                        guard.state.staged_bytes = writer.staged_bytes();
                        guard.state.updated_at_ms = now_ms();
                    }
                    let crossed_bytes = bytes_received / CHECKPOINT_BYTES
                        > last_checkpoint_bytes / CHECKPOINT_BYTES;
                    let crossed_time = last_checkpoint_time.elapsed() >= CHECKPOINT_INTERVAL;
                    if crossed_bytes || crossed_time {
                        if let Err(err) = writer.request_sync().await {
                            attempt.cancel();
                            let _ = stream.cancel_and_wait().await;
                            writer.abort().await;
                            return Err(err);
                        }
                        let staged = writer.staged_bytes();
                        {
                            let mut guard = shared.lock().expect("transfer shared lock");
                            guard.state.bytes_received = bytes_received;
                            guard.state.staged_bytes = staged;
                            guard.state.targets_discovered = targets_discovered;
                            guard.state.updated_at_ms = now_ms();
                            let _ = guard.persist();
                        }
                        last_checkpoint_bytes = bytes_received;
                        last_checkpoint_time = Instant::now();
                    }
                }
            }
            Ok(None) => break,
            Err(error) => {
                writer.abort().await;
                return Err(plugin_error_to_transfer(error));
            }
        }
    }

    let summary = writer.finish().await?;
    if let Some(expected) = expected_bytes
        && summary.staged_bytes != expected
    {
        return Err(TransferError::Integrity(format!(
            "staged bytes {} did not match expected_bytes {}",
            summary.staged_bytes, expected
        )));
    }

    Ok(StreamCompleted {
        bytes_received,
        staged_bytes: summary.staged_bytes,
        sha256: Some(summary.sha256),
        blake3: Some(summary.blake3),
        targets_discovered,
        target_id: Some(target_id),
        target_metadata_json,
        root_target,
        file_target,
        checkpoint_b64,
    })
}

/// Async client for communicating with a live `TransferWorker` over its control UDS.
pub struct TransferClient {
    stream: UnixStream,
}

impl TransferClient {
    /// Connect to `<data_root>/transfers/<transfer_id>.sock`.
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, TransferError> {
        let stream = UnixStream::connect(socket_path.as_ref()).await?;
        Ok(Self { stream })
    }

    async fn call(
        &mut self,
        request: &TransferRequest,
        requested_epoch: Option<u64>,
    ) -> Result<TransferState, TransferError> {
        write_frame(&mut self.stream, request).await?;
        let response: TransferResponse = read_frame(&mut self.stream)
            .await?
            .ok_or_else(|| TransferError::Io(io::Error::from(io::ErrorKind::UnexpectedEof)))?;
        match response {
            TransferResponse::Ok { state } => Ok(state),
            TransferResponse::Error { code, message } => {
                if code == "fenced" {
                    Err(TransferError::Fenced {
                        requested_epoch: requested_epoch.unwrap_or(0),
                        message,
                    })
                } else {
                    Err(TransferError::Remote { code, message })
                }
            }
        }
    }

    pub async fn status(&mut self) -> Result<TransferState, TransferError> {
        self.call(&TransferRequest::Status, None).await
    }

    pub async fn attach(
        &mut self,
        host_id: impl Into<String>,
        writer_epoch: u64,
    ) -> Result<TransferState, TransferError> {
        self.call(
            &TransferRequest::Attach {
                host_id: host_id.into(),
                writer_epoch,
            },
            Some(writer_epoch),
        )
        .await
    }

    pub async fn update_lease(
        &mut self,
        writer_epoch: u64,
        worker_id: impl Into<String>,
        claim_token: impl Into<String>,
    ) -> Result<TransferState, TransferError> {
        self.call(
            &TransferRequest::UpdateLease {
                writer_epoch,
                worker_id: worker_id.into(),
                claim_token: claim_token.into(),
            },
            Some(writer_epoch),
        )
        .await
    }

    pub async fn ack_published(
        &mut self,
        writer_epoch: u64,
    ) -> Result<TransferState, TransferError> {
        self.call(
            &TransferRequest::AckPublished { writer_epoch },
            Some(writer_epoch),
        )
        .await
    }

    pub async fn cancel(&mut self, writer_epoch: u64) -> Result<TransferState, TransferError> {
        self.call(
            &TransferRequest::Cancel { writer_epoch },
            Some(writer_epoch),
        )
        .await
    }
}

/// Host-side discovery and adoption scanner for surviving detached transfer workers.
pub struct TransferRegistry;

impl TransferRegistry {
    /// Scan `<data_root>/transfers/*.json`, probe each worker's control socket and PID,
    /// prune dead orphaned sockets, and return all live `Starting`, `Running`, and
    /// `ReadyToPublish` transfer snapshots.
    pub fn scan_live(transfers_dir: &Path) -> io::Result<Vec<TransferState>> {
        let entries = match fs::read_dir(transfers_dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };

        let mut live = Vec::new();
        let mut live_sockets = std::collections::BTreeSet::new();
        let mut orphan_sockets = Vec::new();

        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if meta.file_type().is_socket() {
                orphan_sockets.push(path);
                continue;
            }
            if !meta.is_file() || !name.ends_with(".json") || name.ends_with(".spec.json") {
                continue;
            }
            let bytes = match fs::read(&path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let Ok(disk_state) = serde_json::from_slice::<TransferState>(&bytes) else {
                continue;
            };

            match probe_live_status(&disk_state.socket_path) {
                Some(fresh_state) => {
                    if matches!(
                        fresh_state.state,
                        TransferPhase::Starting
                            | TransferPhase::Running
                            | TransferPhase::ReadyToPublish
                    ) {
                        live_sockets.insert(fresh_state.socket_path.clone());
                        live.push(fresh_state);
                    }
                }
                None => {
                    if is_pid_alive(disk_state.worker_pid)
                        && disk_state.state == TransferPhase::Starting
                    {
                        live_sockets.insert(disk_state.socket_path.clone());
                        live.push(disk_state);
                    } else if !is_pid_alive(disk_state.worker_pid) {
                        prune_dead_socket(&disk_state.socket_path);
                    }
                }
            }
        }

        for sock_path in orphan_sockets {
            if !live_sockets.contains(&sock_path) && probe_live_status(&sock_path).is_none() {
                prune_dead_socket(&sock_path);
            }
        }

        live.sort_by(|a, b| a.transfer_id.cmp(&b.transfer_id));
        Ok(live)
    }

    /// Async wrapper running [`Self::scan_live`] on a blocking pool thread so async
    /// callers never stall Tokio executor threads while probing worker UDS sockets.
    pub async fn scan_live_async(transfers_dir: PathBuf) -> io::Result<Vec<TransferState>> {
        tokio::task::spawn_blocking(move || Self::scan_live(&transfers_dir))
            .await
            .map_err(|error| io::Error::other(format!("transfer scan task failed: {error}")))?
    }
}

fn probe_live_status(socket_path: &Path) -> Option<TransferState> {
    let mut stream = StdUnixStream::connect(socket_path).ok()?;
    let _ = stream.set_read_timeout(Some(PROBE_TIMEOUT));
    let _ = stream.set_write_timeout(Some(PROBE_TIMEOUT));
    write_frame_sync(&mut stream, &TransferRequest::Status).ok()?;
    match read_frame_sync::<TransferResponse>(&mut stream).ok()?? {
        TransferResponse::Ok { state } => Some(state),
        TransferResponse::Error { .. } => None,
    }
}

fn prune_dead_socket(socket_path: &Path) {
    let Ok(meta) = fs::symlink_metadata(socket_path) else {
        return;
    };
    if !meta.file_type().is_socket() {
        return;
    }
    if matches!(
        StdUnixStream::connect(socket_path),
        Err(ref error) if error.kind() == io::ErrorKind::ConnectionRefused
    ) {
        let _ = fs::remove_file(socket_path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::watch;
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoveryFrame, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
        PluginStream, ReadFrame, Server,
    };

    struct GatedReadPlugin {
        chunks: Vec<Vec<u8>>,
        first_chunk_sent: CancellationToken,
        release_rest: CancellationToken,
        finished: Arc<AtomicBool>,
    }

    impl Plugin for GatedReadPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: "fixture.streaming".into(),
                artifact: "v1.0.0".into(),
                capabilities: vec!["discover".into(), "read".into()],
                incremental_discovery: true,
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            _request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            let invocation = call.invocation.clone();
            let stream = async_stream::try_stream! {
                yield DiscoveryFrame {
                    invocation: Some(invocation).into(),
                    entry: Some(Target {
                        id: "root-dir".into(),
                        display_name: "Root".into(),
                        version: "dir-v1".into(),
                        directory: true,
                        ..Default::default()
                    }).into(),
                    targets: vec![
                        Target {
                            id: "item-1".into(),
                            display_name: "one.bin".into(),
                            version: "v1".into(),
                            size: Some(64),
                            directory: false,
                            ..Default::default()
                        },
                        Target {
                            id: "item-2".into(),
                            display_name: "two.bin".into(),
                            version: "v1".into(),
                            size: Some(128),
                            directory: false,
                            ..Default::default()
                        },
                    ],
                    r#final: true,
                    sequence: 1,
                    candidate_checkpoint: b"cp-token-42".to_vec(),
                    ..Default::default()
                };
            };
            Ok(Box::pin(stream))
        }

        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            let chunks = self.chunks.clone();
            let first_chunk_sent = self.first_chunk_sent.clone();
            let release_rest = self.release_rest.clone();
            let finished = self.finished.clone();
            let invocation = call.invocation.clone();
            let stream = async_stream::try_stream! {
                let mut offset = 0u64;
                let mut seq = 0u64;
                for (idx, chunk) in chunks.into_iter().enumerate() {
                    if idx == 1 {
                        first_chunk_sent.cancel();
                        release_rest.cancelled().await;
                    }
                    seq += 1;
                    let len = chunk.len() as u64;
                    yield ReadFrame {
                        invocation: Some(invocation.clone()).into(),
                        sequence: seq,
                        offset,
                        data: chunk,
                        ..Default::default()
                    };
                    offset += len;
                }
                seq += 1;
                finished.store(true, Ordering::Release);
                yield ReadFrame {
                    invocation: Some(invocation).into(),
                    sequence: seq,
                    offset,
                    complete: true,
                    ..Default::default()
                };
            };
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn detached_transfer_survives_owner_disconnect_buffers_ready_and_enforces_epoch_fence() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 1, "host-a").unwrap();

        let ledger = SharedCapacityLedger::open(&data_root, MAX_REGISTERED).unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);

        // Start a real in-process weft-plugin-sdk Unix plugin server with gated chunks
        // (each frame <= MAX_CHUNK_BYTES = 256 KiB; 2 full blocks + 1 trailing 137 B block).
        let chunk_a = vec![b'A'; CHUNK_SIZE];
        let chunk_b = vec![b'B'; CHUNK_SIZE];
        let chunk_c = vec![b'C'; 137];
        let mut full_payload = Vec::new();
        full_payload.extend_from_slice(&chunk_a);
        full_payload.extend_from_slice(&chunk_b);
        full_payload.extend_from_slice(&chunk_c);
        let expected_sha256 = hex_lower(&Sha256::digest(&full_payload));
        let expected_blake3 = blake3::hash(&full_payload).to_hex().to_string();

        let first_chunk_sent = CancellationToken::new();
        let release_rest = CancellationToken::new();
        let finished = Arc::new(AtomicBool::new(false));
        let plugin_sock = dir.path().join("plugin.sock");
        let plugin_stop = weft_plugin_sdk::CancellationToken::new();
        let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
        let plugin_server = Server::new(GatedReadPlugin {
            chunks: vec![chunk_a, chunk_b, chunk_c],
            first_chunk_sent: first_chunk_sent.clone(),
            release_rest: release_rest.clone(),
            finished: finished.clone(),
        })
        .unwrap();
        let plugin_task = tokio::spawn({
            let stop = plugin_stop.clone();
            async move { plugin_server.serve(plugin_listener, stop).await }
        });

        let spec = TransferSpec {
            transfer_id: "xfer-rolling-01".into(),
            namespace: "trove".into(),
            command_id: "cmd-01".into(),
            attempt: 1,
            claim_worker_id: "host-a".into(),
            claim_token: None,
            plugin_id: "fixture.streaming".into(),
            artifact: "v1.0.0".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: None,
            run_kind: "file".into(),
            data_root: data_root.clone(),
            cas_root: cas_root.clone(),
            capacity_ledger_dir: Some(data_root.clone()),
            capacity_limit: MAX_REGISTERED,
            slot_count: 1,
            worker_binary: std::env::current_exe().unwrap(),
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: plugin_sock.clone(),
            },
            operation: TransferOperation::Read {
                target_id: "target-file-1".into(),
                display_name: Some("movie.bin".into()),
                version: "ver-1".into(),
                offset: 0,
                length: 0,
                expected_bytes: Some(full_payload.len() as u64),
                context_b64: None,
                target_metadata_json: Some(r#"{"kind":"video"}"#.into()),
            },
            owner_epoch: 1,
            call_timeout_ms: 15_000,
            startup_timeout_ms: 5_000,
            shutdown_timeout_ms: 2_000,
            detach_session: false,
        };

        let sock_path = spec.socket_path();
        let stage_path = spec.stage_path();
        let chunks_path = spec.chunks_path();
        let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
        let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

        // Wait deterministically for the first chunk to be sent (control socket is already bound).
        first_chunk_sent.cancelled().await;
        phase_rx
            .wait_for(|p| *p == TransferPhase::Running)
            .await
            .unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 1);

        let mut host_a = TransferClient::connect(&sock_path).await.unwrap();
        let st_a = host_a.attach("host-a", 1).await.unwrap();
        assert_eq!(st_a.state, TransferPhase::Running);
        assert_eq!(st_a.owner_epoch, 1);

        // Simulate Host A disconnecting completely (e.g. Host A container stops!).
        drop(host_a);

        // Unblock remaining chunks while NO host is attached!
        release_rest.cancel();

        // Wait deterministically for worker to reach ReadyToPublish with zero attached hosts.
        phase_rx
            .wait_for(|p| *p == TransferPhase::ReadyToPublish)
            .await
            .unwrap();
        let mut probe = TransferClient::connect(&sock_path).await.unwrap();
        let ready_state = probe.status().await.unwrap();
        drop(probe);
        assert!(finished.load(Ordering::Acquire));
        assert_eq!(ready_state.state, TransferPhase::ReadyToPublish);
        assert_eq!(ready_state.staged_bytes, full_payload.len() as u64);
        assert_eq!(
            ready_state.sha256.as_deref(),
            Some(expected_sha256.as_str())
        );
        assert_eq!(
            ready_state.blake3.as_deref(),
            Some(expected_blake3.as_str())
        );
        assert_eq!(fs::read(&stage_path).unwrap(), full_payload);
        // Header (32) + 2 full 256 KiB chunks (64) + 1 trailing partial chunk (32) = 128 bytes.
        assert_eq!(fs::metadata(&chunks_path).unwrap().len(), 32 * 4);

        // Promote Host B by advancing <cas_root>/writer.epoch to epoch 2!
        store.advance_writer_epoch(Some(1), 2, "host-b").unwrap();

        // Stale Host A (epoch 1) AND rogue future epoch (epoch 99) MUST be fenced!
        let mut stale_host_a = TransferClient::connect(&sock_path).await.unwrap();
        let err = stale_host_a.attach("host-a", 1).await.unwrap_err();
        assert!(
            err.is_fenced(),
            "expected fenced error on attach, got {err:?}"
        );
        let err = stale_host_a.attach("rogue", 99).await.unwrap_err();
        assert!(
            err.is_fenced(),
            "expected fenced error on future epoch, got {err:?}"
        );
        let err = stale_host_a.ack_published(1).await.unwrap_err();
        assert!(err.is_fenced(), "expected fenced error on ack, got {err:?}");
        let err = stale_host_a.cancel(1).await.unwrap_err();
        assert!(
            err.is_fenced(),
            "expected fenced error on cancel, got {err:?}"
        );
        drop(stale_host_a);

        // Host B discovers the surviving ReadyToPublish worker via TransferRegistry::scan_live!
        let transfers_dir = data_root.join("transfers");
        // Also plant a dead orphaned socket to confirm scan_live prunes it cleanly.
        let orphan_sock = transfers_dir.join("dead-orphan.sock");
        {
            let dead = std::os::unix::net::UnixListener::bind(&orphan_sock).unwrap();
            drop(dead);
        }
        assert!(orphan_sock.exists());
        let discovered = tokio::task::spawn_blocking({
            let transfers_dir = transfers_dir.clone();
            move || TransferRegistry::scan_live(&transfers_dir)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!orphan_sock.exists(), "dead orphan socket should be pruned");
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].transfer_id, "xfer-rolling-01");
        assert_eq!(discovered[0].state, TransferPhase::ReadyToPublish);

        // Host B attaches with current epoch 2, immediately receives ReadyToPublish, and acknowledges!
        let mut host_b = TransferClient::connect(&discovered[0].socket_path)
            .await
            .unwrap();
        let adopted = host_b.attach("host-b", 2).await.unwrap();
        assert_eq!(adopted.state, TransferPhase::ReadyToPublish);
        assert_eq!(adopted.owner_epoch, 2);

        let acked = host_b.ack_published(2).await.unwrap();
        assert_eq!(acked.state, TransferPhase::Acknowledged);
        assert_eq!(acked.owner_epoch, 2);

        // Worker exits cleanly and has already released SharedCapacityLedger slots & files.
        let final_state = worker_task.await.unwrap().unwrap();
        assert_eq!(final_state.state, TransferPhase::Acknowledged);
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
        assert!(!stage_path.exists());
        assert!(!chunks_path.exists());
        assert!(!sock_path.exists());

        plugin_stop.cancel();
        plugin_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn detached_transfer_cancel_with_current_epoch_stops_stream_and_frees_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 3, "host-b").unwrap();
        let ledger = SharedCapacityLedger::open(&data_root, MAX_REGISTERED).unwrap();

        let first_chunk_sent = CancellationToken::new();
        let release_rest = CancellationToken::new();
        let finished = Arc::new(AtomicBool::new(false));
        let plugin_sock = dir.path().join("plugin-cancel.sock");
        let plugin_stop = weft_plugin_sdk::CancellationToken::new();
        let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
        let plugin_server = Server::new(GatedReadPlugin {
            chunks: vec![vec![b'X'; 4096], vec![b'Y'; 4096]],
            first_chunk_sent: first_chunk_sent.clone(),
            release_rest: release_rest.clone(),
            finished: finished.clone(),
        })
        .unwrap();
        let plugin_task = tokio::spawn({
            let stop = plugin_stop.clone();
            async move { plugin_server.serve(plugin_listener, stop).await }
        });

        let spec = TransferSpec {
            transfer_id: "xfer-cancel-01".into(),
            namespace: "trove".into(),
            command_id: "cmd-cancel".into(),
            attempt: 1,
            claim_worker_id: "host-b".into(),
            claim_token: None,
            plugin_id: "fixture.streaming".into(),
            artifact: "v1.0.0".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: None,
            run_kind: "file".into(),
            data_root: data_root.clone(),
            cas_root: cas_root.clone(),
            capacity_ledger_dir: Some(data_root.clone()),
            capacity_limit: MAX_REGISTERED,
            slot_count: 1,
            worker_binary: std::env::current_exe().unwrap(),
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: plugin_sock.clone(),
            },
            operation: TransferOperation::Read {
                target_id: "target-cancel".into(),
                display_name: None,
                version: "v1".into(),
                offset: 0,
                length: 0,
                expected_bytes: Some(8192),
                context_b64: None,
                target_metadata_json: None,
            },
            owner_epoch: 3,
            call_timeout_ms: 15_000,
            startup_timeout_ms: 5_000,
            shutdown_timeout_ms: 2_000,
            detach_session: false,
        };

        let sock_path = spec.socket_path();
        let stage_path = spec.stage_path();
        let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
        let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

        first_chunk_sent.cancelled().await;
        phase_rx
            .wait_for(|p| *p == TransferPhase::Running)
            .await
            .unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 1);

        let mut client = TransferClient::connect(&sock_path).await.unwrap();
        let err = client.cancel(2).await.unwrap_err();
        assert!(err.is_fenced());

        let cancelled = client.cancel(3).await.unwrap();
        assert_eq!(cancelled.state, TransferPhase::Cancelled);

        let final_state = worker_task.await.unwrap().unwrap();
        assert_eq!(final_state.state, TransferPhase::Cancelled);
        assert!(!finished.load(Ordering::Acquire));
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
        assert!(!stage_path.exists());
        assert!(!sock_path.exists());

        plugin_stop.cancel();
        plugin_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn detached_transfer_enforces_shared_capacity_ledger_limit() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();

        let ledger = SharedCapacityLedger::open(&data_root, 2).unwrap();
        let _held = ledger.reserve_external("host-a:existing", 2).unwrap();

        let spec = TransferSpec {
            transfer_id: "xfer-over-cap".into(),
            namespace: "trove".into(),
            command_id: "cmd-cap".into(),
            attempt: 1,
            claim_worker_id: "host-a".into(),
            claim_token: None,
            plugin_id: "fixture.streaming".into(),
            artifact: "v1.0.0".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: None,
            run_kind: "file".into(),
            data_root: data_root.clone(),
            cas_root,
            capacity_ledger_dir: Some(data_root),
            capacity_limit: 2,
            slot_count: 1,
            worker_binary: std::env::current_exe().unwrap(),
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: dir.path().join("unused.sock"),
            },
            operation: TransferOperation::Read {
                target_id: "t1".into(),
                display_name: None,
                version: "v1".into(),
                offset: 0,
                length: 0,
                expected_bytes: Some(16),
                context_b64: None,
                target_metadata_json: None,
            },
            owner_epoch: 1,
            call_timeout_ms: 5_000,
            startup_timeout_ms: 2_000,
            shutdown_timeout_ms: 1_000,
            detach_session: false,
        };

        let err = TransferWorker::run(spec).await.unwrap_err();
        assert!(matches!(err, TransferError::Capacity), "got {err:?}");
    }

    #[tokio::test]
    async fn detached_transfer_discover_stream_records_targets_and_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 5, "host-a").unwrap();

        let plugin_sock = dir.path().join("plugin-discover.sock");
        let plugin_stop = weft_plugin_sdk::CancellationToken::new();
        let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
        let plugin_server = Server::new(GatedReadPlugin {
            chunks: Vec::new(),
            first_chunk_sent: CancellationToken::new(),
            release_rest: CancellationToken::new(),
            finished: Arc::new(AtomicBool::new(false)),
        })
        .unwrap();
        let plugin_task = tokio::spawn({
            let stop = plugin_stop.clone();
            async move { plugin_server.serve(plugin_listener, stop).await }
        });

        let spec = TransferSpec {
            transfer_id: "xfer-discover-01".into(),
            namespace: "trove".into(),
            command_id: "cmd-discover".into(),
            attempt: 1,
            claim_worker_id: "host-a".into(),
            claim_token: None,
            plugin_id: "fixture.streaming".into(),
            artifact: "v1.0.0".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: Some("sub-1".into()),
            run_kind: "history".into(),
            data_root: data_root.clone(),
            cas_root,
            capacity_ledger_dir: Some(data_root.clone()),
            capacity_limit: MAX_REGISTERED,
            slot_count: 1,
            worker_binary: std::env::current_exe().unwrap(),
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: plugin_sock,
            },
            operation: TransferOperation::Discover {
                target: "root-dir".into(),
                context_b64: None,
                checkpoint_b64: Some(encode_base64(b"cp-token-0")),
                backfill_through_b64: None,
                initial_discovery: false,
                page_size: 32,
                describe_only: false,
                read_discovered_file: false,
            },
            owner_epoch: 5,
            call_timeout_ms: 10_000,
            startup_timeout_ms: 5_000,
            shutdown_timeout_ms: 2_000,
            detach_session: false,
        };

        let sock_path = spec.socket_path();
        let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
        let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

        phase_rx
            .wait_for(|p| *p == TransferPhase::ReadyToPublish)
            .await
            .unwrap();
        let mut client = TransferClient::connect(&sock_path).await.unwrap();
        let ready = client.attach("host-a", 5).await.unwrap();
        assert_eq!(ready.state, TransferPhase::ReadyToPublish);
        assert_eq!(ready.targets_discovered, 2);
        assert_eq!(
            ready.checkpoint_b64.as_deref(),
            Some(encode_base64(b"cp-token-42").as_str())
        );

        let acked = client.ack_published(5).await.unwrap();
        assert_eq!(acked.state, TransferPhase::Acknowledged);
        let final_state = worker_task.await.unwrap().unwrap();
        assert_eq!(final_state.state, TransferPhase::Acknowledged);

        plugin_stop.cancel();
        plugin_task.await.unwrap().unwrap();
    }
}
