//! Surviving detached transfer execution unit (`TransferWorker`, `TransferClient`, `TransferRegistry`).
//!
//! Each in-flight constrained single-target plugin `Read` transfer runs in a decoupled
//! worker whose upstream plugin connection, block-verified staging (`DetachedStageWriter`),
//! and optional detached proxy route lease (`DetachedRouteLease`) survive Host A -> Host B
//! cutover and complete Host A exit. Completion acknowledgement and cancellation are fenced
//! against `<cas_root>/writer.epoch`.

use super::common::{
    decode_base64, encode_base64, ensure_private_dir, is_pid_alive, now_ms, open_private_regular,
    read_frame, read_frame_sync, record_detached_worker_pidfile, regular_or_missing,
    validate_safe_id, verify_pinned_executable, write_frame, write_frame_sync, write_json_atomic,
};
use buffa::Message as _;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io,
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
use weft_ingest::disk::{DetachedStageWriter, DetachedStagedFile};
use weft_plugin_host::{
    Attempt, Endpoint, Executable, ExternalSlotGuard, Host as PluginHost, MAX_REGISTERED,
    Registration, SharedCapacityLedger,
};
use weft_plugin_sdk::{ProviderCapacity, ReadRequest, Target};
use weft_route::DetachedRouteLease;

const CHECKPOINT_INTERVAL: Duration = Duration::from_millis(250);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const CHUNK_HASH_BYTES: u64 = blake3::OUT_LEN as u64;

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

/// Durable and live state snapshot for a detached transfer worker.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferState {
    pub transfer_id: String,
    #[serde(default = "default_job_namespace")]
    pub namespace: String,
    pub command_id: String,
    #[serde(default)]
    pub target_key: String,
    pub attempt: u64,
    #[serde(default)]
    pub request_id: String,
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
    #[serde(default)]
    pub stage_name: String,
    pub chunks_path: PathBuf,
    pub socket_path: PathBuf,
    pub state: TransferPhase,
    pub bytes_received: u64,
    pub staged_bytes: u64,
    pub expected_bytes: Option<u64>,
    pub sha256: Option<String>,
    pub blake3: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    pub error: Option<String>,
    #[serde(default)]
    pub error_code: Option<String>,
    #[serde(default)]
    pub retry_after: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub error_details: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_route: Option<DetachedRouteLease>,
    pub owner_epoch: u64,
    pub updated_at_ms: i64,
}

impl std::fmt::Debug for TransferState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransferState")
            .field("transfer_id", &self.transfer_id)
            .field("namespace", &self.namespace)
            .field("command_id", &self.command_id)
            .field("target_key", &self.target_key)
            .field("attempt", &self.attempt)
            .field("request_id", &self.request_id)
            .field("claim_worker_id", &self.claim_worker_id)
            .field(
                "claim_token",
                &self.claim_token.as_ref().map(|_| "<redacted>"),
            )
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("executor", &self.executor)
            .field("account_id", &self.account_id)
            .field("subscription_item_id", &self.subscription_item_id)
            .field("run_kind", &self.run_kind)
            .field("worker_pid", &self.worker_pid)
            .field("stage_name", &self.stage_name)
            .field("state", &self.state)
            .field("bytes_received", &self.bytes_received)
            .field("staged_bytes", &self.staged_bytes)
            .field("expected_bytes", &self.expected_bytes)
            .field("target_id", &self.target_id)
            .field("error", &self.error)
            .field("error_code", &self.error_code)
            .field("retry_after", &self.retry_after)
            .field("error_details", &self.error_details)
            .field("has_detached_route", &self.detached_route.is_some())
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

/// Constrained single-target file `Read` specification executed by a detached
/// `TransferWorker`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TransferOperation {
    /// Single-target detached read aligned verbatim with `weft-ingest`'s
    /// `DetachedReadRequest`, `Attempt` lineage, and `DetachedStageWriter` layout.
    DetachedRead {
        target_key: String,
        request_id: String,
        #[serde(default)]
        child_target_key: Option<String>,
        stage_dir: PathBuf,
        stage_name: String,
        target_proto_b64: String,
        #[serde(default)]
        read_start: u64,
        #[serde(default)]
        expected_size: Option<u64>,
        max_file_bytes: u64,
        #[serde(default)]
        context_b64: Option<String>,
    },
    /// Compile-only fixture variant kept strictly under `#[cfg(test)]` for
    /// unmodified `supervisor.rs` unit tests. Never compiled into production builds.
    #[cfg(test)]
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
    pub attempt: u64,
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
            .field(
                "claim_token",
                &self.claim_token.as_ref().map(|_| "<redacted>"),
            )
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("executor", &self.executor)
            .field("run_kind", &self.run_kind)
            .field("owner_epoch", &self.owner_epoch)
            .finish()
    }
}

impl TransferSpec {
    /// Losslessly encode a `weft_plugin_sdk::Target` protobuf message to base64.
    pub fn encode_target(target: &Target) -> String {
        encode_base64(&target.encode_to_vec())
    }

    /// Decode a base64-encoded `weft_plugin_sdk::Target` protobuf message.
    pub fn decode_target(encoded: &str) -> Result<Target, TransferError> {
        let bytes = decode_base64(encoded)?;
        Target::decode_from_slice(&bytes)
            .map_err(|error| TransferError::Invalid(format!("invalid target protobuf: {error}")))
    }

    /// Validate spec fields before spawning or running a transfer worker.
    pub fn validate(&self) -> Result<(), TransferError> {
        validate_safe_id(&self.transfer_id, "transfer_id")?;
        if self.namespace.is_empty() || self.namespace.len() > 128 {
            return Err(TransferError::Invalid("invalid job namespace".into()));
        }
        if self.command_id.is_empty() || self.command_id.len() > 256 {
            return Err(TransferError::Invalid("invalid command_id".into()));
        }
        if self.attempt == 0 || self.attempt > i64::MAX as u64 {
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
        match &self.operation {
            TransferOperation::DetachedRead {
                target_key,
                request_id,
                child_target_key,
                stage_dir,
                stage_name,
                target_proto_b64,
                read_start,
                expected_size,
                max_file_bytes,
                context_b64,
            } => {
                if target_key.is_empty() || target_key.len() > 256 {
                    return Err(TransferError::Invalid("invalid target_key".into()));
                }
                if request_id.is_empty() || request_id.len() > 256 {
                    return Err(TransferError::Invalid("invalid request_id".into()));
                }
                Attempt::new(request_id, self.attempt)
                    .map_err(|error| TransferError::Invalid(format!("invalid attempt: {error}")))?;
                if let Some(child) = child_target_key
                    && (child.len() != 64 || !child.bytes().all(|b| b.is_ascii_hexdigit()))
                {
                    return Err(TransferError::Invalid(
                        "child_target_key must be a 64-character hex digest".into(),
                    ));
                }
                if stage_dir.as_os_str().is_empty() {
                    return Err(TransferError::Invalid("stage_dir must be non-empty".into()));
                }
                validate_canonical_stage_name(stage_name)?;
                let target = Self::decode_target(target_proto_b64)?;
                if target.id.is_empty() || target.directory {
                    return Err(TransferError::Invalid(
                        "detached read target must be a non-directory with non-empty id".into(),
                    ));
                }
                if *read_start > 0 && !read_start.is_multiple_of(CHUNK_SIZE as u64) {
                    return Err(TransferError::Invalid(
                        "read_start must align to CHUNK_SIZE".into(),
                    ));
                }
                if expected_size.is_some_and(|size| *read_start > size) {
                    return Err(TransferError::Invalid(
                        "read_start exceeds expected_size".into(),
                    ));
                }
                if *max_file_bytes == 0 {
                    return Err(TransferError::Invalid(
                        "max_file_bytes must be positive".into(),
                    ));
                }
                if let Some(b64) = context_b64 {
                    let _ = decode_base64(b64)?;
                }
            }
            #[cfg(test)]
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
                let _ = (
                    display_name,
                    version,
                    offset,
                    length,
                    expected_bytes,
                    context_b64,
                    target_metadata_json,
                );
                if target_id.is_empty() {
                    return Err(TransferError::Invalid("target_id must be non-empty".into()));
                }
            }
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

    /// Canonical stage file path (`<stage_dir>/<stage_name>`).
    pub fn stage_path(&self) -> PathBuf {
        match &self.operation {
            TransferOperation::DetachedRead {
                stage_dir,
                stage_name,
                ..
            } => stage_dir.join(stage_name),
            #[cfg(test)]
            TransferOperation::Read { .. } => self
                .data_root
                .join("staging")
                .join("transfers")
                .join(format!("{}.part", self.transfer_id)),
        }
    }

    /// Canonical stage file name (`<uuid>.part`).
    pub fn stage_name(&self) -> String {
        match &self.operation {
            TransferOperation::DetachedRead { stage_name, .. } => stage_name.clone(),
            #[cfg(test)]
            TransferOperation::Read { .. } => format!("{}.part", self.transfer_id),
        }
    }

    /// Expected chunk hash log path (`<stage_dir>/<uuid>.chunks`).
    pub fn chunks_path(&self) -> PathBuf {
        self.stage_path().with_extension("chunks")
    }

    /// Exclusive worker lock path under `<data_root>/transfers/` so `<stage_dir>`
    /// only ever contains canonical `<uuid>.part` and `<uuid>.chunks` entries.
    pub fn lock_path(&self) -> PathBuf {
        self.data_root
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

fn validate_canonical_stage_name(name: &str) -> Result<(), TransferError> {
    let id = name
        .strip_suffix(".part")
        .ok_or_else(|| TransferError::Invalid("stage_name must end with .part".into()))?;
    let parsed = uuid::Uuid::parse_str(id)
        .map_err(|_| TransferError::Invalid("stage_name must be canonical <uuid>.part".into()))?;
    if parsed.to_string() != id {
        return Err(TransferError::Invalid(
            "stage_name UUID must be canonical lowercase".into(),
        ));
    }
    Ok(())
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
    AttachDetachedRoute {
        owner_epoch: u64,
        route: DetachedRouteLease,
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
    #[error("transfer file size {observed} exceeds limit {limit}")]
    FileSizeLimit { observed: u64, limit: u64 },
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

    /// Whether this failure indicates untrusted/corrupted provider bytes whose
    /// newly received suffix must not be reused on retry.
    fn is_untrusted_read(&self) -> bool {
        matches!(self, Self::Integrity(_) | Self::FileSizeLimit { .. })
            || matches!(self, Self::PluginRpc { code, .. } if code == "data_loss")
    }
}

struct WorkerShared {
    state: TransferState,
    attached_host: Option<String>,
    manifest_path: PathBuf,
    terminating: bool,
    extra_detached_routes: Vec<DetachedRouteLease>,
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
    sha256: String,
    blake3: String,
    target_id: String,
}

/// Detached execution unit for a single pinned plugin file `Read`.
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

        let (
            target_key,
            request_id,
            stage_dir,
            stage_name,
            read_start,
            expected_bytes,
            initial_target_id,
        ) = match &spec.operation {
            TransferOperation::DetachedRead {
                target_key,
                request_id,
                stage_dir,
                stage_name,
                target_proto_b64,
                read_start,
                expected_size,
                ..
            } => {
                let target = TransferSpec::decode_target(target_proto_b64)?;
                (
                    target_key.clone(),
                    request_id.clone(),
                    stage_dir.clone(),
                    stage_name.clone(),
                    *read_start,
                    *expected_size,
                    Some(target.id),
                )
            }
            #[cfg(test)]
            TransferOperation::Read { .. } => {
                return Err(TransferError::Invalid(
                    "legacy Read operation is only supported as a supervisor test fixture".into(),
                ));
            }
        };

        let transfers_dir = spec.data_root.join("transfers");
        ensure_private_dir(&transfers_dir)?;
        ensure_private_dir(&stage_dir)?;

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

        let initial_state = TransferState {
            transfer_id: spec.transfer_id.clone(),
            namespace: spec.namespace.clone(),
            command_id: spec.command_id.clone(),
            target_key,
            attempt: spec.attempt,
            request_id,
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
            stage_name,
            chunks_path: chunks_path.clone(),
            socket_path: socket_path.clone(),
            state: TransferPhase::Starting,
            bytes_received: read_start,
            staged_bytes: read_start,
            expected_bytes,
            sha256: None,
            blake3: None,
            target_id: initial_target_id,
            error: None,
            error_code: None,
            retry_after: None,
            error_details: Vec::new(),
            detached_route: None,
            owner_epoch: spec.owner_epoch,
            updated_at_ms: now_ms(),
        };

        let shared = Arc::new(Mutex::new(WorkerShared {
            state: initial_state,
            attached_host: None,
            manifest_path: manifest_path.clone(),
            terminating: false,
            extra_detached_routes: Vec::new(),
        }));
        shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .persist()?;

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
                                cleanup_detached_routes(&shared).await;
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
                                mark_terminating(&shared);
                                stream_cancel.cancel();
                                if let Some(handle) = stream_task.take() {
                                    let _ = handle.await;
                                }
                                let _ = plugin_host.close().await;
                                cleanup_detached_routes(&shared).await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                let _ = remove_if_present(&lock_path);
                                break Err(TransferError::Invalid("control loop closed unexpectedly".into()));
                            }
                        }
                    }
                    joined = task => {
                        stream_task = None;
                        match joined {
                            Ok(Ok(completed)) => {
                                {
                                    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                                    guard.state.state = TransferPhase::ReadyToPublish;
                                    guard.state.bytes_received = completed.bytes_received;
                                    guard.state.staged_bytes = completed.staged_bytes;
                                    guard.state.sha256 = Some(completed.sha256);
                                    guard.state.blake3 = Some(completed.blake3);
                                    guard.state.target_id = Some(completed.target_id);
                                    guard.state.updated_at_ms = now_ms();
                                    let _ = guard.persist();
                                }
                                if let Some(tx) = &phase_tx {
                                    let _ = tx.send(TransferPhase::ReadyToPublish);
                                }
                                // Stay alive in ReadyToPublish (preserving any attached detached
                                // route lease) until Active Host acknowledges or cancels.
                            }
                            Ok(Err(error)) => {
                                mark_terminating(&shared);
                                let _ = plugin_host.close().await;
                                cleanup_detached_routes(&shared).await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                // If a Cancel command already arrived while winding down, finish cleanly.
                                if let Ok(ControlCommand::Cancel { writer_epoch, reply }) = cmd_rx.try_recv() {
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
                                let _ = remove_if_present(&lock_path);
                                // P1 #4: Preserve `.part` and `.chunks` on transient errors so
                                // `weft-ingest::Staging::recover()` resumes from the exact verified
                                // block offset on retry. Only discard untrusted read suffixes.
                                if error.is_untrusted_read() {
                                    discard_untrusted_stage(&stage_path, &chunks_path, read_start);
                                }
                                {
                                    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                                    guard.state.state = TransferPhase::Failed;
                                    guard.state.error = Some(error.to_string());
                                    match &error {
                                        TransferError::PluginRpc {
                                            code,
                                            message,
                                            retry_after,
                                            details,
                                        } => {
                                            guard.state.error = Some(message.clone());
                                            guard.state.error_code = Some(code.clone());
                                            guard.state.retry_after = retry_after.clone();
                                            guard.state.error_details = details.clone();
                                        }
                                        TransferError::Integrity(_) => {
                                            guard.state.error_code = Some("source_changed".into());
                                        }
                                        TransferError::FileSizeLimit { .. } => {
                                            guard.state.error_code = Some("file_size_limit".into());
                                        }
                                        TransferError::Capacity => {
                                            guard.state.error_code = Some("capacity".into());
                                        }
                                        _ => {}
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
                                mark_terminating(&shared);
                                let _ = plugin_host.close().await;
                                cleanup_detached_routes(&shared).await;
                                release_slot_guard(&mut slot_guard);
                                drop(stage_lock);
                                let _ = remove_if_present(&lock_path);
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
                        cleanup_detached_routes(&shared).await;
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
                        cleanup_detached_routes(&shared).await;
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
                        if let Some(tx) = &phase_tx {
                            let _ = tx.send(TransferPhase::Cancelled);
                        }
                        let _ = reply.send(TransferResponse::Ok {
                            state: state.clone(),
                        });
                        break Ok(state);
                    }
                    None => {
                        mark_terminating(&shared);
                        let _ = plugin_host.close().await;
                        cleanup_detached_routes(&shared).await;
                        release_slot_guard(&mut slot_guard);
                        drop(stage_lock);
                        let _ = remove_if_present(&lock_path);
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

fn mark_terminating(shared: &Arc<Mutex<WorkerShared>>) {
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
    guard.terminating = true;
}

async fn cleanup_detached_routes(shared: &Arc<Mutex<WorkerShared>>) {
    let routes = {
        let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
        let mut routes = Vec::new();
        if let Some(route) = guard.state.detached_route.take() {
            routes.push(route);
        }
        routes.extend(guard.extra_detached_routes.drain(..));
        routes
    };
    for route in routes {
        route.cleanup().await;
    }
}

fn discard_untrusted_stage(stage_path: &Path, chunks_path: &Path, read_start: u64) {
    if read_start == 0 {
        let _ = remove_if_present(stage_path);
        let _ = remove_if_present(chunks_path);
        return;
    }
    let keep_chunks_len = (1 + read_start / CHUNK_SIZE as u64) * CHUNK_HASH_BYTES;
    if let Ok(file) = OpenOptions::new().write(true).open(chunks_path)
        && let Ok(meta) = file.metadata()
        && meta.len() > keep_chunks_len
    {
        let _ = file.set_len(keep_chunks_len);
        let _ = file.sync_all();
    }
    if let Ok(file) = OpenOptions::new().write(true).open(stage_path)
        && let Ok(meta) = file.metadata()
        && meta.len() > read_start
    {
        let _ = file.set_len(read_start);
        let _ = file.sync_all();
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
    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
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
                let state = shared
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .state
                    .clone();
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
                        .unwrap_or_else(|e| e.into_inner())
                        .state
                        .owner_epoch;
                    match validate_writer_epoch(&file_store, observed, writer_epoch) {
                        Err(err_resp) => err_resp,
                        Ok(valid_epoch) => {
                            let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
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
                        .unwrap_or_else(|e| e.into_inner())
                        .state
                        .owner_epoch;
                    match validate_writer_epoch(&file_store, observed, writer_epoch) {
                        Err(err_resp) => err_resp,
                        Ok(valid_epoch) => {
                            let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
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
            TransferRequest::AttachDetachedRoute { owner_epoch, route } => {
                let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                if guard.terminating
                    || matches!(
                        guard.state.state,
                        TransferPhase::Acknowledged
                            | TransferPhase::Failed
                            | TransferPhase::Cancelled
                    )
                {
                    TransferResponse::Error {
                        code: "already_terminating".into(),
                        message: "cannot attach detached route to terminating transfer".into(),
                    }
                } else if owner_epoch < guard.state.owner_epoch {
                    TransferResponse::Error {
                        code: "fenced".into(),
                        message: format!(
                            "owner epoch {owner_epoch} fenced against transfer epoch {}",
                            guard.state.owner_epoch
                        ),
                    }
                } else {
                    match file_store.read_writer_epoch() {
                        Ok(Some((disk_epoch, _))) if owner_epoch < disk_epoch => {
                            TransferResponse::Error {
                                code: "fenced".into(),
                                message: format!(
                                    "owner epoch {owner_epoch} fenced against CAS writer epoch {disk_epoch}"
                                ),
                            }
                        }
                        Err(error) => TransferResponse::Error {
                            code: "internal".into(),
                            message: format!("failed to read CAS writer epoch: {error}"),
                        },
                        Ok(_) => {
                            if owner_epoch > guard.state.owner_epoch {
                                guard.state.owner_epoch = owner_epoch;
                            }
                            match &guard.state.detached_route {
                                None => {
                                    guard.state.detached_route = Some(route);
                                }
                                Some(existing)
                                    if existing.lease.lease_id == route.lease.lease_id => {}
                                Some(_) => {
                                    if !guard
                                        .extra_detached_routes
                                        .iter()
                                        .any(|r| r.lease.lease_id == route.lease.lease_id)
                                    {
                                        guard.extra_detached_routes.push(route);
                                    }
                                }
                            }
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
                    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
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
                    let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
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

enum WriterCommand {
    Data(Vec<u8>),
    Sync,
    Finish,
    SyncAndStop,
}

struct DetachedStageFileWriter {
    tx: mpsc::Sender<WriterCommand>,
    flushed_bytes: Arc<AtomicU64>,
    join: tokio::task::JoinHandle<Result<Option<DetachedStagedFile>, TransferError>>,
}

impl DetachedStageFileWriter {
    async fn open(
        stage_dir: PathBuf,
        stage_name: String,
        target_key: String,
        source_version: String,
        expected_size: Option<u64>,
        read_start: u64,
    ) -> Result<Self, TransferError> {
        let writer = tokio::task::spawn_blocking(move || {
            DetachedStageWriter::open(
                &stage_dir,
                &stage_name,
                &target_key,
                &source_version,
                expected_size,
                read_start,
            )
            .map_err(ingest_error_to_transfer)
        })
        .await
        .map_err(|error| TransferError::Io(io::Error::other(format!("stage open join: {error}"))))??;

        let initial_written = writer.written();
        let flushed_bytes = Arc::new(AtomicU64::new(initial_written));
        let flushed_ref = flushed_bytes.clone();
        let (tx, mut rx) = mpsc::channel::<WriterCommand>(4);

        let join = tokio::task::spawn_blocking(
            move || -> Result<Option<DetachedStagedFile>, TransferError> {
                let mut writer = writer;
                while let Some(cmd) = rx.blocking_recv() {
                    match cmd {
                        WriterCommand::Data(data) => {
                            writer.write_chunk(&data).map_err(ingest_error_to_transfer)?;
                            flushed_ref.store(writer.written(), Ordering::Release);
                        }
                        WriterCommand::Sync => {
                            writer.sync_checkpoint().map_err(ingest_error_to_transfer)?;
                            flushed_ref.store(writer.written(), Ordering::Release);
                        }
                        WriterCommand::Finish => {
                            let finalized = writer.finish().map_err(ingest_error_to_transfer)?;
                            flushed_ref.store(finalized.size, Ordering::Release);
                            return Ok(Some(finalized));
                        }
                        WriterCommand::SyncAndStop => {
                            let _ = writer.sync_checkpoint();
                            flushed_ref.store(writer.written(), Ordering::Release);
                            return Ok(None);
                        }
                    }
                }
                let _ = writer.sync_checkpoint();
                flushed_ref.store(writer.written(), Ordering::Release);
                Ok(None)
            },
        );

        Ok(Self {
            tx,
            flushed_bytes,
            join,
        })
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), TransferError> {
        self.tx
            .send(WriterCommand::Data(data))
            .await
            .map_err(|_| TransferError::Io(io::Error::other("stage writer stopped")))
    }

    async fn request_sync(&self) -> Result<(), TransferError> {
        self.tx
            .send(WriterCommand::Sync)
            .await
            .map_err(|_| TransferError::Io(io::Error::other("stage writer stopped")))
    }

    fn staged_bytes(&self) -> u64 {
        self.flushed_bytes.load(Ordering::Acquire)
    }

    async fn finish(self) -> Result<DetachedStagedFile, TransferError> {
        self.tx
            .send(WriterCommand::Finish)
            .await
            .map_err(|_| TransferError::Io(io::Error::other("stage writer stopped")))?;
        drop(self.tx);
        let completed = self
            .join
            .await
            .map_err(|error| {
                TransferError::Io(io::Error::other(format!("stage writer join: {error}")))
            })??;
        completed.ok_or_else(|| {
            TransferError::Integrity("stage writer stopped before finalizing".into())
        })
    }

    async fn sync_and_stop(self) {
        let _ = self.tx.send(WriterCommand::SyncAndStop).await;
        drop(self.tx);
        let _ = self.join.await;
    }
}

fn ingest_error_to_transfer(error: weft_ingest::Error) -> TransferError {
    match error {
        weft_ingest::Error::SourceChanged => {
            TransferError::Integrity("staged bytes diverged from expected source".into())
        }
        weft_ingest::Error::Capacity => TransferError::Capacity,
        weft_ingest::Error::Invalid(msg) => TransferError::Invalid(msg.into()),
        weft_ingest::Error::Io(err) => TransferError::Io(io::Error::new(err.kind(), err.to_string())),
        other => TransferError::Io(io::Error::other(other.to_string())),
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
        weft_plugin_host::Error::CallCleanup { cause, .. }
        | weft_plugin_host::Error::CallObservation { cause, .. }
        | weft_plugin_host::Error::Cleanup(cause) => plugin_error_to_transfer((**cause).clone()),
        weft_plugin_host::Error::Timeout => TransferError::PluginRpc {
            code: "deadline_exceeded".into(),
            message: "plugin call deadline exceeded".into(),
            retry_after: None,
            details: Vec::new(),
        },
        weft_plugin_host::Error::Cancelled => TransferError::PluginRpc {
            code: "canceled".into(),
            message: "plugin call cancelled".into(),
            retry_after: None,
            details: Vec::new(),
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
    let (
        target_key,
        request_id,
        child_target_key,
        stage_dir,
        stage_name,
        target_proto_b64,
        read_start,
        expected_size,
        max_file_bytes,
        context_b64,
    ) = match &spec.operation {
        TransferOperation::DetachedRead {
            target_key,
            request_id,
            child_target_key,
            stage_dir,
            stage_name,
            target_proto_b64,
            read_start,
            expected_size,
            max_file_bytes,
            context_b64,
        } => (
            target_key.clone(),
            request_id.clone(),
            child_target_key.clone(),
            stage_dir.clone(),
            stage_name.clone(),
            target_proto_b64.clone(),
            *read_start,
            *expected_size,
            *max_file_bytes,
            context_b64.clone(),
        ),
        #[cfg(test)]
        TransferOperation::Read { .. } => {
            return Err(TransferError::Invalid(
                "legacy Read operation is only supported as a supervisor test fixture".into(),
            ));
        }
    };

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

    let root_attempt = Attempt::new(&request_id, spec.attempt)
        .map_err(|error| TransferError::Plugin(error.to_string()))?;
    root_attempt
        .bind_account_ref(spec.account_id.as_deref())
        .map_err(|error| TransferError::Plugin(error.to_string()))?;
    let attempt = match child_target_key.as_deref() {
        Some(child_key) => root_attempt
            .child(child_key)
            .map_err(|error| TransferError::Plugin(error.to_string()))?,
        None => root_attempt,
    };

    {
        let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
        guard.state.state = TransferPhase::Running;
        guard.state.updated_at_ms = now_ms();
        guard.persist()?;
    }
    if let Some(tx) = &phase_tx {
        let _ = tx.send(TransferPhase::Running);
    }

    let target = TransferSpec::decode_target(&target_proto_b64)?;
    let context = match context_b64.as_deref() {
        Some(b64) if !b64.is_empty() => decode_base64(b64)?,
        _ => Vec::new(),
    };

    stream_read_to_stage(
        &handle,
        &attempt,
        target,
        &target_key,
        stage_dir,
        stage_name,
        read_start,
        expected_size,
        max_file_bytes,
        context,
        Duration::from_millis(spec.call_timeout_ms),
        &shared,
        &cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stream_read_to_stage(
    handle: &weft_plugin_host::PluginHandle,
    attempt: &Attempt,
    target: Target,
    target_key: &str,
    stage_dir: PathBuf,
    stage_name: String,
    read_start: u64,
    expected_size: Option<u64>,
    max_file_bytes: u64,
    context: Vec<u8>,
    call_timeout: Duration,
    shared: &Arc<Mutex<WorkerShared>>,
    cancel: &CancellationToken,
) -> Result<StreamCompleted, TransferError> {
    let target_id = target.id.clone();
    let version = target.version.clone();
    let request = ReadRequest {
        target: Some(target).into(),
        offset: read_start,
        length: expected_size.map(|size| size.saturating_sub(read_start)),
        context,
        ..Default::default()
    };

    let mut stream = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            attempt.cancel();
            return Err(TransferError::Plugin("transfer cancelled".into()));
        }
        res = handle.read_when_ready(attempt, request, call_timeout) => {
            res.map_err(plugin_error_to_transfer)?
        }
    };

    let writer = match DetachedStageFileWriter::open(
        stage_dir,
        stage_name,
        target_key.to_owned(),
        version,
        expected_size,
        read_start,
    )
    .await
    {
        Ok(writer) => writer,
        Err(err) => {
            attempt.cancel();
            let _ = stream.cancel_and_wait().await;
            return Err(err);
        }
    };

    let mut bytes = read_start;
    let mut complete = false;
    let mut last_checkpoint_bytes = read_start;
    let mut last_checkpoint_time = Instant::now();

    let stream_res: Result<(), TransferError> = loop {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                attempt.cancel();
                break Err(TransferError::Plugin("transfer cancelled".into()));
            }
            msg = stream.message() => msg,
        };
        match next {
            Ok(Some(frame)) => {
                if complete || frame.offset != bytes {
                    attempt.cancel();
                    break Err(TransferError::Integrity(format!(
                        "read frame offset mismatch: expected {bytes}, got {} (complete={complete})",
                        frame.offset
                    )));
                }
                if !frame.data.is_empty() {
                    let next_bytes = match bytes.checked_add(frame.data.len() as u64) {
                        Some(v) => v,
                        None => {
                            attempt.cancel();
                            break Err(TransferError::Integrity(
                                "received byte count overflow".into(),
                            ));
                        }
                    };
                    if next_bytes > max_file_bytes {
                        attempt.cancel();
                        break Err(TransferError::FileSizeLimit {
                            observed: next_bytes,
                            limit: max_file_bytes,
                        });
                    }
                    if expected_size.is_some_and(|size| next_bytes > size) {
                        attempt.cancel();
                        break Err(TransferError::Integrity(format!(
                            "received bytes {next_bytes} exceed expected_size {:?}",
                            expected_size
                        )));
                    }
                    if let Err(err) = writer.write(frame.data).await {
                        attempt.cancel();
                        break Err(err);
                    }
                    bytes = next_bytes;
                    {
                        let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                        guard.state.bytes_received = bytes;
                        guard.state.staged_bytes = writer.staged_bytes();
                        guard.state.updated_at_ms = now_ms();
                    }
                    let crossed_bytes =
                        bytes / CHECKPOINT_BYTES > last_checkpoint_bytes / CHECKPOINT_BYTES;
                    let crossed_time = last_checkpoint_time.elapsed() >= CHECKPOINT_INTERVAL;
                    if crossed_bytes || crossed_time {
                        if let Err(err) = writer.request_sync().await {
                            attempt.cancel();
                            break Err(err);
                        }
                        let staged = writer.staged_bytes();
                        {
                            let mut guard = shared.lock().unwrap_or_else(|e| e.into_inner());
                            guard.state.bytes_received = bytes;
                            guard.state.staged_bytes = staged;
                            guard.state.updated_at_ms = now_ms();
                            let _ = guard.persist();
                        }
                        last_checkpoint_bytes = bytes;
                        last_checkpoint_time = Instant::now();
                    }
                }
                complete = frame.complete;
            }
            Ok(None) => break Ok(()),
            Err(error) => break Err(plugin_error_to_transfer(error)),
        }
    };

    let cleanup_res = stream.cancel_and_wait().await.map_err(plugin_error_to_transfer);

    if let Err(err) = stream_res {
        writer.sync_and_stop().await;
        return Err(err);
    }
    if let Err(err) = cleanup_res {
        writer.sync_and_stop().await;
        return Err(err);
    }
    if !complete || expected_size.is_some_and(|size| bytes != size) {
        writer.sync_and_stop().await;
        return Err(TransferError::Integrity(format!(
            "incomplete read stream at {bytes} bytes (complete={complete}, expected={expected_size:?})"
        )));
    }

    let finalized = writer.finish().await?;
    if let Some(expected) = expected_size
        && finalized.size != expected
    {
        return Err(TransferError::Integrity(format!(
            "staged bytes {} did not match expected_size {expected}",
            finalized.size
        )));
    }

    Ok(StreamCompleted {
        bytes_received: bytes,
        staged_bytes: finalized.size,
        sha256: finalized.sha256,
        blake3: finalized.blake3,
        target_id,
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

    pub async fn attach_detached_route(
        &mut self,
        owner_epoch: u64,
        route: DetachedRouteLease,
    ) -> Result<TransferState, TransferError> {
        self.call(
            &TransferRequest::AttachDetachedRoute { owner_epoch, route },
            Some(owner_epoch),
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
    /// prune dead orphaned sockets (cleaning up any orphaned detached route lease on dead
    /// workers), and return all live `Starting`, `Running`, and `ReadyToPublish` snapshots.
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
            let Ok(mut disk_state) = serde_json::from_slice::<TransferState>(&bytes) else {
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
                        if let Some(route) = disk_state.detached_route.take() {
                            route.cleanup_blocking();
                            let _ = write_json_atomic(&path, &disk_state);
                        }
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
    use crate::rolling::common::hex_lower;
    use sha2::{Digest as _, Sha256};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use tokio::sync::watch;
    use weft_ingest::jobs::SourceTarget;
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryStream, ErrorDetail, Invocation, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, REQUEST_CAPACITY_DETAIL, ReadFrame,
        RequestCapacity, Server,
    };
    use weft_route::{RouteEndpoint, RouteLease};

    fn test_stage_name() -> String {
        format!("{}.part", uuid::Uuid::now_v7())
    }

    fn target_key_for(target: &Target) -> String {
        SourceTarget {
            id: target.id.clone(),
            name: target.display_name.clone(),
            version: target.version.clone(),
            size: target.size,
            directory: target.directory,
            public_metadata: target.public_metadata.clone(),
        }
        .key()
    }

    fn detached_read_spec(
        transfer_id: &str,
        command_id: &str,
        request_id: &str,
        attempt: u64,
        child_target_key: Option<String>,
        account_id: Option<String>,
        data_root: &Path,
        cas_root: &Path,
        stage_dir: &Path,
        stage_name: String,
        plugin_sock: &Path,
        target: &Target,
        read_start: u64,
        expected_size: Option<u64>,
        max_file_bytes: u64,
        owner_epoch: u64,
    ) -> TransferSpec {
        let target_key = target_key_for(target);
        TransferSpec {
            transfer_id: transfer_id.into(),
            namespace: "trove".into(),
            command_id: command_id.into(),
            attempt,
            claim_worker_id: "host-a".into(),
            claim_token: Some("tok-a".into()),
            plugin_id: "fixture.streaming".into(),
            artifact: "v1.0.0".into(),
            executor: "builtin".into(),
            account_id,
            subscription_item_id: None,
            run_kind: "file".into(),
            data_root: data_root.to_path_buf(),
            cas_root: cas_root.to_path_buf(),
            capacity_ledger_dir: Some(data_root.to_path_buf()),
            capacity_limit: MAX_REGISTERED,
            slot_count: 1,
            worker_binary: std::env::current_exe().unwrap(),
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: plugin_sock.to_path_buf(),
            },
            operation: TransferOperation::DetachedRead {
                target_key,
                request_id: request_id.into(),
                child_target_key,
                stage_dir: stage_dir.to_path_buf(),
                stage_name,
                target_proto_b64: TransferSpec::encode_target(target),
                read_start,
                expected_size,
                max_file_bytes,
                context_b64: None,
            },
            owner_epoch,
            call_timeout_ms: 15_000,
            startup_timeout_ms: 5_000,
            shutdown_timeout_ms: 2_000,
            detach_session: false,
        }
    }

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
                capabilities: vec!["read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            _call: Call,
            _request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Err(ConnectError::unimplemented("read-only test plugin"))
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
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 1, "host-a").unwrap();

        let ledger = SharedCapacityLedger::open(&data_root, MAX_REGISTERED).unwrap();
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);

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

        let target = Target {
            id: "target-file-1".into(),
            display_name: "movie.bin".into(),
            version: "ver-1".into(),
            size: Some(full_payload.len() as u64),
            directory: false,
            ..Default::default()
        };
        let stage_name = test_stage_name();
        let spec = detached_read_spec(
            "xfer-rolling-01",
            "cmd-01",
            "req-trove-cmd-01",
            1,
            None,
            None,
            &data_root,
            &cas_root,
            &stage_dir,
            stage_name.clone(),
            &plugin_sock,
            &target,
            0,
            Some(full_payload.len() as u64),
            full_payload.len() as u64 + 1024,
            1,
        );

        let sock_path = spec.socket_path();
        let stage_path = spec.stage_path();
        let chunks_path = spec.chunks_path();
        let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
        let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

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
        assert_eq!(st_a.stage_name, stage_name);

        drop(host_a);
        release_rest.cancel();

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
        // Header (32) + 2 full 256 KiB blocks (64) = 96 bytes (weft-ingest ChunkLog only logs full blocks).
        assert_eq!(fs::metadata(&chunks_path).unwrap().len(), 32 * 3);

        // Promote Host B by advancing <cas_root>/writer.epoch to epoch 2.
        store.advance_writer_epoch(Some(1), 2, "host-b").unwrap();

        let mut stale_host_a = TransferClient::connect(&sock_path).await.unwrap();
        assert!(stale_host_a.attach("host-a", 1).await.unwrap_err().is_fenced());
        assert!(stale_host_a.attach("rogue", 99).await.unwrap_err().is_fenced());
        assert!(stale_host_a.ack_published(1).await.unwrap_err().is_fenced());
        assert!(stale_host_a.cancel(1).await.unwrap_err().is_fenced());
        drop(stale_host_a);

        // Host B discovers the surviving ReadyToPublish worker via TransferRegistry::scan_live.
        let transfers_dir = data_root.join("transfers");
        let orphan_sock = transfers_dir.join("dead-orphan.sock");
        {
            let dead = std::os::unix::net::UnixListener::bind(&orphan_sock).unwrap();
            drop(dead);
        }
        assert!(orphan_sock.exists());
        let discovered = TransferRegistry::scan_live_async(transfers_dir)
            .await
            .unwrap();
        assert!(!orphan_sock.exists(), "dead orphan socket should be pruned");
        assert_eq!(discovered.len(), 1);
        assert_eq!(discovered[0].transfer_id, "xfer-rolling-01");
        assert_eq!(discovered[0].state, TransferPhase::ReadyToPublish);

        let mut host_b = TransferClient::connect(&discovered[0].socket_path)
            .await
            .unwrap();
        let adopted = host_b.attach("host-b", 2).await.unwrap();
        assert_eq!(adopted.state, TransferPhase::ReadyToPublish);
        assert_eq!(adopted.owner_epoch, 2);

        let acked = host_b.ack_published(2).await.unwrap();
        assert_eq!(acked.state, TransferPhase::Acknowledged);
        assert_eq!(acked.owner_epoch, 2);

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
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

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

        let target = Target {
            id: "cancel-target".into(),
            display_name: "cancel.bin".into(),
            version: "v1".into(),
            size: Some(8192),
            directory: false,
            ..Default::default()
        };
        let spec = detached_read_spec(
            "xfer-cancel-01",
            "cmd-cancel",
            "req-cancel-01",
            1,
            None,
            None,
            &data_root,
            &cas_root,
            &stage_dir,
            test_stage_name(),
            &plugin_sock,
            &target,
            0,
            Some(8192),
            16_384,
            3,
        );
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
        let cancelled = client.cancel(3).await.unwrap();
        assert_eq!(cancelled.state, TransferPhase::Cancelled);
        drop(client);

        release_rest.cancel();
        let final_state = worker_task.await.unwrap().unwrap();
        assert_eq!(final_state.state, TransferPhase::Cancelled);
        assert!(!finished.load(Ordering::Acquire));
        assert_eq!(ledger.snapshot().unwrap().reserved, 0);
        assert!(!stage_path.exists());

        plugin_stop.cancel();
        plugin_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn detached_transfer_rejects_spawn_when_shared_capacity_ledger_is_full() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

        let ledger = SharedCapacityLedger::open(&data_root, 1).unwrap();
        let held = ledger.reserve_external("other-host", 1).unwrap();

        let target = Target {
            id: "t1".into(),
            display_name: "t1.bin".into(),
            version: "v1".into(),
            size: Some(16),
            directory: false,
            ..Default::default()
        };
        let mut spec = detached_read_spec(
            "xfer-full-01",
            "cmd-full",
            "req-full-01",
            1,
            None,
            None,
            &data_root,
            &cas_root,
            &stage_dir,
            test_stage_name(),
            &dir.path().join("unused.sock"),
            &target,
            0,
            Some(16),
            1024,
            1,
        );
        spec.capacity_limit = 1;
        let err = TransferWorker::run(spec).await.unwrap_err();
        assert!(
            matches!(err, TransferError::Capacity),
            "expected TransferError::Capacity, got {err:?}"
        );
        held.release().unwrap();
    }

    struct StrictAttemptPlugin {
        observed: Arc<Mutex<Vec<(Invocation, Target)>>>,
        concurrent_active: Arc<AtomicUsize>,
        both_in_flight: CancellationToken,
        release_all: CancellationToken,
        require_concurrency: usize,
    }

    impl Plugin for StrictAttemptPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: "fixture.streaming".into(),
                artifact: "v1.0.0".into(),
                capabilities: vec!["read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            _call: Call,
            _request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Err(ConnectError::unimplemented("read-only test plugin"))
        }

        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            let target = request
                .target
                .as_option()
                .cloned()
                .ok_or_else(|| ConnectError::invalid_argument("missing target"))?;
            self.observed
                .lock()
                .unwrap()
                .push((call.invocation.clone(), target.clone()));
            let count = self.concurrent_active.fetch_add(1, Ordering::AcqRel) + 1;
            if count >= self.require_concurrency {
                self.both_in_flight.cancel();
            }
            let release = self.release_all.clone();
            let invocation = call.invocation.clone();
            let payload = format!("payload-for-{}", target.id).into_bytes();
            let stream = async_stream::try_stream! {
                release.cancelled().await;
                let len = payload.len() as u64;
                yield ReadFrame {
                    invocation: Some(invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: payload,
                    complete: false,
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(invocation).into(),
                    sequence: 2,
                    offset: len,
                    data: Vec::new(),
                    complete: true,
                    ..Default::default()
                };
            };
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn detached_transfer_delivers_exact_attempt_request_id_and_child_branch_to_plugin() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 1, "host-a").unwrap();

        let observed = Arc::new(Mutex::new(Vec::new()));
        let both_in_flight = CancellationToken::new();
        let release_all = CancellationToken::new();
        let plugin_sock = dir.path().join("strict-attempt.sock");
        let plugin_stop = weft_plugin_sdk::CancellationToken::new();
        let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
        let plugin_server = Server::new(StrictAttemptPlugin {
            observed: observed.clone(),
            concurrent_active: Arc::new(AtomicUsize::new(0)),
            both_in_flight: both_in_flight.clone(),
            release_all: release_all.clone(),
            require_concurrency: 2,
        })
        .unwrap();
        let plugin_task = tokio::spawn({
            let stop = plugin_stop.clone();
            async move { plugin_server.serve(plugin_listener, stop).await }
        });

        let expected_request_id = "job-key-exact-request-id-42";
        let account_uuid = uuid::Uuid::now_v7().to_string();
        let target_a = Target {
            id: "sibling-a".into(),
            display_name: "a.bin".into(),
            version: "ver-a".into(),
            size: Some("payload-for-sibling-a".len() as u64),
            directory: false,
            release_lease_id: 77,
            public_metadata: br#"{"media":"a"}"#.to_vec(),
            ..Default::default()
        };
        let target_b = Target {
            id: "sibling-b".into(),
            display_name: "b.bin".into(),
            version: "ver-b".into(),
            size: Some("payload-for-sibling-b".len() as u64),
            directory: false,
            release_lease_id: 88,
            public_metadata: br#"{"media":"b"}"#.to_vec(),
            ..Default::default()
        };
        let key_a = target_key_for(&target_a);
        let key_b = target_key_for(&target_b);

        // Two concurrent sibling transfers under the SAME (request_id, attempt = 3)
        // MUST carry distinct child operation headers so the SDK admits both concurrently.
        let spec_a = detached_read_spec(
            "xfer-attempt-a",
            "different-command-id",
            expected_request_id,
            3,
            Some(key_a),
            Some(account_uuid.clone()),
            &data_root,
            &cas_root,
            &stage_dir,
            test_stage_name(),
            &plugin_sock,
            &target_a,
            0,
            target_a.size,
            1024,
            1,
        );
        let spec_b = detached_read_spec(
            "xfer-attempt-b",
            "different-command-id",
            expected_request_id,
            3,
            Some(key_b),
            Some(account_uuid.clone()),
            &data_root,
            &cas_root,
            &stage_dir,
            test_stage_name(),
            &plugin_sock,
            &target_b,
            0,
            target_b.size,
            1024,
            1,
        );
        let sock_a = spec_a.socket_path();
        let sock_b = spec_b.socket_path();

        let (tx_a, mut rx_a) = watch::channel(TransferPhase::Starting);
        let (tx_b, mut rx_b) = watch::channel(TransferPhase::Starting);
        let task_a = tokio::spawn(TransferWorker::run_with_watch(spec_a, Some(tx_a)));
        let task_b = tokio::spawn(TransferWorker::run_with_watch(spec_b, Some(tx_b)));

        // Both siblings must reach the plugin's read() handler concurrently!
        tokio::time::timeout(Duration::from_secs(5), both_in_flight.cancelled())
            .await
            .expect("both child-branch transfers must be admitted concurrently");
        release_all.cancel();

        rx_a.wait_for(|p| *p == TransferPhase::ReadyToPublish)
            .await
            .unwrap();
        rx_b.wait_for(|p| *p == TransferPhase::ReadyToPublish)
            .await
            .unwrap();

        {
            let recorded = observed.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            for (inv, target) in recorded.iter() {
                assert_eq!(inv.request_id, expected_request_id);
                assert_eq!(inv.attempt, 3);
                assert_eq!(inv.account_ref.as_deref(), Some(account_uuid.as_str()));
                if target.id == "sibling-a" {
                    assert_eq!(target.release_lease_id, 77);
                    assert_eq!(target.public_metadata, br#"{"media":"a"}"#);
                } else {
                    assert_eq!(target.id, "sibling-b");
                    assert_eq!(target.release_lease_id, 88);
                    assert_eq!(target.public_metadata, br#"{"media":"b"}"#);
                }
            }
        }

        let mut ca = TransferClient::connect(&sock_a).await.unwrap();
        ca.ack_published(1).await.unwrap();
        let mut cb = TransferClient::connect(&sock_b).await.unwrap();
        cb.ack_published(1).await.unwrap();
        assert_eq!(
            task_a.await.unwrap().unwrap().state,
            TransferPhase::Acknowledged
        );
        assert_eq!(
            task_b.await.unwrap().unwrap().state,
            TransferPhase::Acknowledged
        );

        plugin_stop.cancel();
        plugin_task.await.unwrap().unwrap();
    }

    struct InterruptingResumePlugin {
        payload: Vec<u8>,
        fail_after_bytes: Option<usize>,
        observed_requests: Arc<Mutex<Vec<(u64, Option<u64>)>>>,
    }

    impl Plugin for InterruptingResumePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                protocol_version: PROTOCOL_VERSION,
                plugin_id: "fixture.streaming".into(),
                artifact: "v1.0.0".into(),
                capabilities: vec!["read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            _call: Call,
            _request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Err(ConnectError::unimplemented("read-only test plugin"))
        }

        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.observed_requests
                .lock()
                .unwrap()
                .push((request.offset, request.length));
            let payload = self.payload.clone();
            let fail_after = self.fail_after_bytes;
            let invocation = call.invocation.clone();
            let start = request.offset as usize;
            let stream = async_stream::try_stream! {
                let mut pos = start;
                let mut seq = 0u64;
                while pos < payload.len() {
                    if let Some(limit) = fail_after && pos >= limit {
                        let mut err = ConnectError::resource_exhausted("upstream 429 mid-stream")
                            .with_detail(ErrorDetail::from_message(
                                REQUEST_CAPACITY_DETAIL,
                                &RequestCapacity::default(),
                            ));
                        err.trailers_mut()
                            .append("retry-after", "180".parse().unwrap());
                        Err(err)?;
                    }
                    let mut end = (pos + CHUNK_SIZE).min(payload.len());
                    if let Some(limit) = fail_after && end > limit {
                        end = limit;
                    }
                    let chunk = payload[pos..end].to_vec();
                    let offset = pos as u64;
                    pos = end;
                    seq += 1;
                    yield ReadFrame {
                        invocation: Some(invocation.clone()).into(),
                        sequence: seq,
                        offset,
                        data: chunk,
                        complete: false,
                        ..Default::default()
                    };
                }
                if fail_after.is_none() {
                    seq += 1;
                    yield ReadFrame {
                        invocation: Some(invocation).into(),
                        sequence: seq,
                        offset: payload.len() as u64,
                        data: Vec::new(),
                        complete: true,
                        ..Default::default()
                    };
                }
            };
            Ok(Box::pin(stream))
        }
    }

    #[tokio::test]
    async fn detached_transfer_interrupted_mid_file_preserves_chunks_and_resumes_exact_offset() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 1, "host-a").unwrap();

        let total_size = CHUNK_SIZE * 3 + 4_099;
        let payload: Vec<u8> = (0..total_size)
            .map(|i| ((i.wrapping_mul(37) ^ (i >> 5)) & 0xff) as u8)
            .collect();
        let expected_sha256 = hex_lower(&Sha256::digest(&payload));
        let expected_blake3 = blake3::hash(&payload).to_hex().to_string();

        let target = Target {
            id: "resumable-file-1".into(),
            display_name: "resumable.bin".into(),
            version: "v9".into(),
            size: Some(total_size as u64),
            directory: false,
            ..Default::default()
        };
        let stage_name = test_stage_name();
        let observed = Arc::new(Mutex::new(Vec::new()));

        // Run 1: stream 2 full 256 KiB blocks + 5_000 unverified tail bytes, then fail with 429.
        let sock_1 = dir.path().join("plugin-fail.sock");
        let stop_1 = weft_plugin_sdk::CancellationToken::new();
        let listener_1 = tokio::net::UnixListener::bind(&sock_1).unwrap();
        let server_1 = Server::new(InterruptingResumePlugin {
            payload: payload.clone(),
            fail_after_bytes: Some(CHUNK_SIZE * 2 + 5_000),
            observed_requests: observed.clone(),
        })
        .unwrap();
        let task_p1 = tokio::spawn({
            let stop = stop_1.clone();
            async move { server_1.serve(listener_1, stop).await }
        });

        let spec_1 = detached_read_spec(
            "xfer-resume-run1",
            "cmd-resume",
            "req-resume-1",
            1,
            None,
            None,
            &data_root,
            &cas_root,
            &stage_dir,
            stage_name.clone(),
            &sock_1,
            &target,
            0,
            Some(total_size as u64),
            total_size as u64 + 1024,
            1,
        );
        let stage_path = spec_1.stage_path();
        let chunks_path = spec_1.chunks_path();
        let manifest_1 = spec_1.manifest_path();

        let err = TransferWorker::run(spec_1).await.unwrap_err();
        match err {
            TransferError::PluginRpc {
                code,
                retry_after,
                details,
                ..
            } => {
                assert_eq!(code, "resource_exhausted");
                assert_eq!(retry_after.as_deref(), Some("180"));
                assert!(details.iter().any(|d| d == REQUEST_CAPACITY_DETAIL));
            }
            other => panic!("expected PluginRpc 429, got {other:?}"),
        }

        // Critical P1 #4 invariant: `.part` and `.chunks` MUST be preserved on disk,
        // and the failed manifest MUST preserve full RPC metadata.
        assert!(stage_path.is_file(), ".part must be preserved on transient error");
        assert!(chunks_path.is_file(), ".chunks must be preserved on transient error");
        let failed_manifest: TransferState =
            serde_json::from_slice(&fs::read(&manifest_1).unwrap()).unwrap();
        assert_eq!(failed_manifest.state, TransferPhase::Failed);
        assert_eq!(
            failed_manifest.error_code.as_deref(),
            Some("resource_exhausted")
        );
        assert_eq!(failed_manifest.retry_after.as_deref(), Some("180"));
        assert!(
            failed_manifest
                .error_details
                .iter()
                .any(|d| d == REQUEST_CAPACITY_DETAIL)
        );
        stop_1.cancel();
        task_p1.await.unwrap().unwrap();

        // Run 2: resume from verified 2-block offset (`CHUNK_SIZE * 2`).
        let resume_offset = (CHUNK_SIZE * 2) as u64;
        let sock_2 = dir.path().join("plugin-resume.sock");
        let stop_2 = weft_plugin_sdk::CancellationToken::new();
        let listener_2 = tokio::net::UnixListener::bind(&sock_2).unwrap();
        let server_2 = Server::new(InterruptingResumePlugin {
            payload: payload.clone(),
            fail_after_bytes: None,
            observed_requests: observed.clone(),
        })
        .unwrap();
        let task_p2 = tokio::spawn({
            let stop = stop_2.clone();
            async move { server_2.serve(listener_2, stop).await }
        });

        let spec_2 = detached_read_spec(
            "xfer-resume-run2",
            "cmd-resume",
            "req-resume-1",
            2,
            None,
            None,
            &data_root,
            &cas_root,
            &stage_dir,
            stage_name,
            &sock_2,
            &target,
            resume_offset,
            Some(total_size as u64),
            total_size as u64 + 1024,
            1,
        );
        let sock_w2 = spec_2.socket_path();
        let (tx_2, mut rx_2) = watch::channel(TransferPhase::Starting);
        let worker_2 = tokio::spawn(TransferWorker::run_with_watch(spec_2, Some(tx_2)));

        rx_2.wait_for(|p| *p == TransferPhase::ReadyToPublish)
            .await
            .unwrap();
        let mut client = TransferClient::connect(&sock_w2).await.unwrap();
        let ready = client.status().await.unwrap();
        assert_eq!(ready.staged_bytes, total_size as u64);
        assert_eq!(ready.sha256.as_deref(), Some(expected_sha256.as_str()));
        assert_eq!(ready.blake3.as_deref(), Some(expected_blake3.as_str()));
        assert_eq!(fs::read(&stage_path).unwrap(), payload);

        {
            let reqs = observed.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            assert_eq!(reqs[0], (0, Some(total_size as u64)));
            assert_eq!(reqs[1], (resume_offset, Some(total_size as u64 - resume_offset)));
        }

        client.ack_published(1).await.unwrap();
        assert_eq!(
            worker_2.await.unwrap().unwrap().state,
            TransferPhase::Acknowledged
        );
        stop_2.cancel();
        task_p2.await.unwrap().unwrap();
    }

    fn spawn_dummy_detached_route(
        root: &Path,
        tag: &str,
    ) -> (DetachedRouteLease, oneshot::Receiver<()>) {
        let route_dir = root.join(format!("route-dir-{tag}"));
        let extra_dir = root.join(format!("route-extra-{tag}"));
        ensure_private_dir(&route_dir).unwrap();
        ensure_private_dir(&extra_dir).unwrap();
        fs::write(route_dir.join("marker.txt"), b"proxy-state").unwrap();

        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("exec sleep 60")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .kill_on_drop(false);
        let mut child = cmd.spawn().expect("spawn dummy proxy process");
        let pid = child.id().expect("dummy proxy pid");
        let (exit_tx, exit_rx) = oneshot::channel();
        tokio::spawn(async move {
            let _ = child.wait().await;
            let _ = exit_tx.send(());
        });

        let lease = DetachedRouteLease {
            lease: RouteLease {
                plugin_id: "fixture.streaming".into(),
                request_id: format!("req-{tag}"),
                attempt: 1,
                lease_id: format!("lease-{tag}"),
                node_id: "proxy-1".into(),
                node_revision: "rev-1".into(),
                engine_generation: 1,
                endpoint: RouteEndpoint::Direct,
            },
            engine_pid: Some(pid),
            engine_pgid: Some(pid),
            directory: Some(route_dir),
            extra_socket_dir: Some(extra_dir),
        };
        (lease, exit_rx)
    }

    #[tokio::test]
    async fn detached_transfer_attach_detached_route_survives_ready_and_cleans_up_once() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let stage_dir = data_root.join("staging");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&stage_dir).unwrap();

        let store = FileStore::open(&cas_root).unwrap();
        store.advance_writer_epoch(None, 1, "host-a").unwrap();

        // Case 1: AttachDetachedRoute survives Running -> ReadyToPublish, cleaned up on ack_published.
        {
            let first_chunk_sent = CancellationToken::new();
            let release_rest = CancellationToken::new();
            let finished = Arc::new(AtomicBool::new(false));
            let plugin_sock = dir.path().join("plugin-route-ack.sock");
            let plugin_stop = weft_plugin_sdk::CancellationToken::new();
            let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
            let plugin_server = Server::new(GatedReadPlugin {
                chunks: vec![vec![b'A'; 4096], vec![b'B'; 4096]],
                first_chunk_sent: first_chunk_sent.clone(),
                release_rest: release_rest.clone(),
                finished: finished.clone(),
            })
            .unwrap();
            let plugin_task = tokio::spawn({
                let stop = plugin_stop.clone();
                async move { plugin_server.serve(plugin_listener, stop).await }
            });

            let target = Target {
                id: "route-ack-target".into(),
                display_name: "route-ack.bin".into(),
                version: "v1".into(),
                size: Some(8192),
                directory: false,
                ..Default::default()
            };
            let spec = detached_read_spec(
                "xfer-route-ack",
                "cmd-route-ack",
                "req-route-ack",
                1,
                None,
                None,
                &data_root,
                &cas_root,
                &stage_dir,
                test_stage_name(),
                &plugin_sock,
                &target,
                0,
                Some(8192),
                16_384,
                1,
            );
            let sock_path = spec.socket_path();
            let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
            let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

            first_chunk_sent.cancelled().await;
            phase_rx
                .wait_for(|p| *p == TransferPhase::Running)
                .await
                .unwrap();

            let (detached_route, mut exit_rx) = spawn_dummy_detached_route(dir.path(), "ack");
            let route_dir = detached_route.directory.clone().unwrap();
            let extra_dir = detached_route.extra_socket_dir.clone().unwrap();

            let mut client = TransferClient::connect(&sock_path).await.unwrap();
            // Stale epoch must be fenced!
            assert!(
                client
                    .attach_detached_route(0, detached_route.clone())
                    .await
                    .unwrap_err()
                    .is_fenced()
            );
            let attached = client
                .attach_detached_route(1, detached_route.clone())
                .await
                .unwrap();
            assert_eq!(attached.detached_route.as_ref(), Some(&detached_route));

            // Advance to ReadyToPublish: proxy process and dirs MUST remain alive!
            release_rest.cancel();
            phase_rx
                .wait_for(|p| *p == TransferPhase::ReadyToPublish)
                .await
                .unwrap();
            assert!(
                exit_rx.try_recv().is_err(),
                "detached route engine must stay alive through ReadyToPublish"
            );
            assert!(route_dir.exists());
            assert!(extra_dir.exists());

            // Acknowledge publication: proxy engine is terminated and temp dirs removed ONCE.
            let acked = client.ack_published(1).await.unwrap();
            assert_eq!(acked.state, TransferPhase::Acknowledged);
            assert!(acked.detached_route.is_none());

            let final_state = worker_task.await.unwrap().unwrap();
            assert!(final_state.detached_route.is_none());
            tokio::time::timeout(Duration::from_secs(5), exit_rx)
                .await
                .expect("detached route engine must exit on ack_published")
                .unwrap();
            assert!(!route_dir.exists(), "route_dir must be removed on ack_published");
            assert!(!extra_dir.exists(), "extra_dir must be removed on ack_published");

            plugin_stop.cancel();
            plugin_task.await.unwrap().unwrap();
        }

        // Case 2: AttachDetachedRoute cleaned up on cancel.
        {
            let first_chunk_sent = CancellationToken::new();
            let release_rest = CancellationToken::new();
            let finished = Arc::new(AtomicBool::new(false));
            let plugin_sock = dir.path().join("plugin-route-cancel.sock");
            let plugin_stop = weft_plugin_sdk::CancellationToken::new();
            let plugin_listener = tokio::net::UnixListener::bind(&plugin_sock).unwrap();
            let plugin_server = Server::new(GatedReadPlugin {
                chunks: vec![vec![b'C'; 4096], vec![b'D'; 4096]],
                first_chunk_sent: first_chunk_sent.clone(),
                release_rest: release_rest.clone(),
                finished: finished.clone(),
            })
            .unwrap();
            let plugin_task = tokio::spawn({
                let stop = plugin_stop.clone();
                async move { plugin_server.serve(plugin_listener, stop).await }
            });

            let target = Target {
                id: "route-cancel-target".into(),
                display_name: "route-cancel.bin".into(),
                version: "v1".into(),
                size: Some(8192),
                directory: false,
                ..Default::default()
            };
            let spec = detached_read_spec(
                "xfer-route-cancel",
                "cmd-route-cancel",
                "req-route-cancel",
                1,
                None,
                None,
                &data_root,
                &cas_root,
                &stage_dir,
                test_stage_name(),
                &plugin_sock,
                &target,
                0,
                Some(8192),
                16_384,
                1,
            );
            let sock_path = spec.socket_path();
            let (phase_tx, mut phase_rx) = watch::channel(TransferPhase::Starting);
            let worker_task = tokio::spawn(TransferWorker::run_with_watch(spec, Some(phase_tx)));

            first_chunk_sent.cancelled().await;
            phase_rx
                .wait_for(|p| *p == TransferPhase::Running)
                .await
                .unwrap();

            let (detached_route, exit_rx) = spawn_dummy_detached_route(dir.path(), "cancel");
            let route_dir = detached_route.directory.clone().unwrap();
            let extra_dir = detached_route.extra_socket_dir.clone().unwrap();

            let mut client = TransferClient::connect(&sock_path).await.unwrap();
            client
                .attach_detached_route(1, detached_route)
                .await
                .unwrap();

            let cancelled = client.cancel(1).await.unwrap();
            assert_eq!(cancelled.state, TransferPhase::Cancelled);
            assert!(cancelled.detached_route.is_none());

            release_rest.cancel();
            let final_state = worker_task.await.unwrap().unwrap();
            assert!(final_state.detached_route.is_none());
            tokio::time::timeout(Duration::from_secs(5), exit_rx)
                .await
                .expect("detached route engine must exit on cancel")
                .unwrap();
            assert!(!route_dir.exists(), "route_dir must be removed on cancel");
            assert!(!extra_dir.exists(), "extra_dir must be removed on cancel");

            plugin_stop.cancel();
            plugin_task.await.unwrap().unwrap();
        }
    }
}
