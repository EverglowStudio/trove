//! Local NAS control shares the serving Management instance and platform socket.
use crate::{
    rolling::{
        IngressClient, IngressError, IngressHandoffResult, IngressStatus, IngressSwitchResult,
        SupervisorError, SupervisorStatus, TransferPhase, TransferState, WorkerSupervisorClient,
    },
    startup_plugins::{is_sha256_hex, release},
};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
    client::{ClientConfig, Http2Connection},
};
use futures::future::BoxFuture;
use sha2::{Digest as _, Sha256};
use std::{
    fs::File,
    io::Read as _,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock, RwLock},
};
use tokio_util::sync::CancellationToken;
use trove_management::{
    DiscoveryStats, DiscoveryStatsRow, DrainStatus, ExecutorVersion, ExecutorVersions, Management,
    PluginCapacity, PluginVersion, PluginVersions, rpc::MAX_CONTROL_BYTES,
};

#[allow(clippy::all)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/nas_rollout_modules.rs"));
}
use wire::trove::nas::v1::{
    self as api, RolloutExt, drain_request::Operation as Drain,
    executor_request::Operation as Executor, host_rollout_request::Operation as HostOp,
    plugin_request::Operation,
};

pub const DEFAULT_DEMOTE_TIMEOUT_MS: u64 = 30_000;
const MAX_HOST_TIMEOUT_MS: u64 = 900_000;

/// Future type returned by [`HostRolloutController`] operations.
pub type HostRolloutFuture<'a, T> = BoxFuture<'a, Result<T, ConnectError>>;

/// Domain snapshot for `Rollout/Host`, serialized to CLI JSON matching `deploy`'s `validate_host_status`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HostStatus {
    pub slot: String,
    pub role: String,
    pub holds_root_lock: bool,
    pub writer_epoch: u64,
    pub instance_id: String,
    pub build_digest: String,
    pub pid: u32,
    pub standby_ready: bool,
    pub active_transfers: u64,
    pub adopted_transfers: u64,
    pub drained_cleanly: bool,
    pub inflight_requests: u64,
    pub active_connections: u64,
    #[serde(default)]
    pub db_writer_epoch: u64,
    #[serde(default)]
    pub db_writer_holder_id: String,
    #[serde(default)]
    pub binary_sha256: String,
    #[serde(default)]
    pub active_supervisor_socket: Option<String>,
}

/// Authoritative writer epoch and holder reported directly from PostgreSQL `weft_metadata`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HostEpochReport {
    pub writer_epoch: u64,
    pub writer_holder_id: String,
}

/// Result returned by `rollout ingress-hold` and `rollout ingress-release-hold`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IngressHoldResult {
    pub held: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_ms: Option<u64>,
}

/// Result returned by `rollout worker-supervisor-drain` and `rollout worker-supervisor-resume`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerSupervisorDrainResult {
    pub active_transfers: u64,
    pub draining: bool,
}

/// Summary row for one live detached transfer in [`TransferStatusReport`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TransferStatusEntry {
    pub transfer_id: String,
    pub command_id: String,
    pub plugin_id: String,
    pub artifact: String,
    pub executor: String,
    pub run_kind: String,
    pub worker_pid: u32,
    pub state: String,
    pub bytes_received: u64,
    pub staged_bytes: u64,
    pub expected_bytes: Option<u64>,
    pub owner_epoch: u64,
    pub updated_at_ms: i64,
}

impl From<TransferState> for TransferStatusEntry {
    fn from(value: TransferState) -> Self {
        let state = match value.state {
            TransferPhase::Starting => "starting",
            TransferPhase::Running => "running",
            TransferPhase::ReadyToPublish => "ready_to_publish",
            TransferPhase::Acknowledged => "acknowledged",
            TransferPhase::Failed => "failed",
            TransferPhase::Cancelled => "cancelled",
        };
        Self {
            transfer_id: value.transfer_id,
            command_id: value.command_id,
            plugin_id: value.plugin_id,
            artifact: value.artifact,
            executor: value.executor,
            run_kind: value.run_kind,
            worker_pid: value.worker_pid,
            state: state.into(),
            bytes_received: value.bytes_received,
            staged_bytes: value.staged_bytes,
            expected_bytes: value.expected_bytes,
            owner_epoch: value.owner_epoch,
            updated_at_ms: value.updated_at_ms,
        }
    }
}

/// Domain snapshot for `Rollout/Transfers`, matching `deploy`'s `validate_transfer_status`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TransferStatusReport {
    pub healthy: bool,
    pub active_transfers: u64,
    pub transfers: Vec<TransferStatusEntry>,
}

/// Domain reply for `Rollout/SwitchWorkerSupervisor`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerSupervisorSwitchResult {
    pub socket: String,
    pub switched: bool,
}

/// Host-side whole-host rolling upgrade controller exposed over local `platform.sock`.
pub trait HostRolloutController: Send + Sync {
    fn host_status(&self) -> HostRolloutFuture<'_, HostStatus>;
    fn host_epoch(&self) -> HostRolloutFuture<'_, HostEpochReport>;
    fn handoff_prepare(&self, timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus>;
    fn promote(
        &self,
        expected_prev_epoch: u64,
        previous_holder_id: String,
    ) -> HostRolloutFuture<'_, HostStatus>;
    fn demote(&self, timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus>;
    fn resume(&self) -> HostRolloutFuture<'_, HostStatus>;
    fn transfer_status(&self) -> HostRolloutFuture<'_, TransferStatusReport>;
    fn switch_worker_supervisor(
        &self,
        socket: PathBuf,
    ) -> HostRolloutFuture<'_, WorkerSupervisorSwitchResult> {
        let _ = socket;
        Box::pin(async {
            Err(ConnectError::unimplemented(
                "worker supervisor switching requires rolling host mode",
            ))
        })
    }
}

/// Compute and cache the unspoofable SHA-256 digest of the current executable binary.
///
/// Always hashes `std::env::current_exe()` directly and never honors environment
/// overrides or `--build-digest` labels.
pub fn compute_current_exe_build_digest() -> String {
    static DIGEST: OnceLock<String> = OnceLock::new();
    DIGEST
        .get_or_init(|| {
            let hash_exe = || -> std::io::Result<String> {
                let path = std::env::current_exe()?;
                let mut file = File::open(path)?;
                let mut hasher = Sha256::new();
                let mut buf = [0u8; 64 * 1024];
                loop {
                    let read = file.read(&mut buf)?;
                    if read == 0 {
                        break;
                    }
                    hasher.update(&buf[..read]);
                }
                let digest = hasher.finalize();
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let mut out = String::with_capacity(7 + digest.len() * 2);
                out.push_str("sha256:");
                for &byte in &digest {
                    out.push(HEX[(byte >> 4) as usize] as char);
                    out.push(HEX[(byte & 0x0f) as usize] as char);
                }
                Ok(out)
            };
            hash_exe().unwrap_or_else(|_| format!("pid:{}", std::process::id()))
        })
        .clone()
}

/// Pre-verify sealed current plugin and executor releases referenced by `plugin-versions.json`
/// strictly read-only without mutating disk/DB state or spawning any plugin process.
pub fn verify_sealed_releases_readonly(
    plugins_file: &Path,
    versions_file: &Path,
) -> Result<(), ConnectError> {
    let meta = match std::fs::symlink_metadata(versions_file) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(ConnectError::unavailable(format!(
                "failed to inspect plugin versions index: {error}"
            )));
        }
    };
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(ConnectError::failed_precondition(
            "plugin versions index must be a regular file",
        ));
    }
    let index =
        trove_management::PluginVersionIndex::read_file(versions_file).map_err(|error| {
            ConnectError::failed_precondition(format!("invalid plugin versions index: {error}"))
        })?;
    for entry in &index.entries {
        if entry.current && !entry.release.is_empty() {
            release::load(plugins_file, &entry.release).map_err(rejected)?;
        }
    }
    if !index.executor.is_empty() && index.executor != "builtin" {
        release::load_executor(plugins_file, &index.executor).map_err(rejected)?;
    }
    Ok(())
}

struct Control {
    management: Arc<RwLock<Arc<Management>>>,
    plugins_file: Option<PathBuf>,
    release_checks: Arc<tokio::sync::Mutex<release::StatusChecks>>,
    stop: CancellationToken,
    host: Option<Arc<dyn HostRolloutController>>,
    default_instance_id: String,
    default_build_digest: String,
}

impl Control {
    fn management(&self) -> Arc<Management> {
        self.management
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn default_host_status(&self) -> HostStatus {
        HostStatus {
            slot: "primary".into(),
            role: "active".into(),
            holds_root_lock: true,
            writer_epoch: 1,
            instance_id: self.default_instance_id.clone(),
            build_digest: self.default_build_digest.clone(),
            pid: std::process::id(),
            standby_ready: false,
            active_transfers: 0,
            adopted_transfers: 0,
            drained_cleanly: false,
            inflight_requests: 0,
            active_connections: 0,
            db_writer_epoch: 1,
            db_writer_holder_id: self.default_instance_id.clone(),
            binary_sha256: self.default_build_digest.clone(),
            active_supervisor_socket: None,
        }
    }

    fn default_host_epoch(&self) -> HostEpochReport {
        HostEpochReport {
            writer_epoch: 1,
            writer_holder_id: self.default_instance_id.clone(),
        }
    }
}

pub fn register_local(
    router: Router,
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
    stop: CancellationToken,
) -> Router {
    register_local_with_host(router, management, plugins_file, stop, None)
}

pub fn register_local_with_host(
    router: Router,
    management: Arc<Management>,
    plugins_file: Option<PathBuf>,
    stop: CancellationToken,
    host: Option<Arc<dyn HostRolloutController>>,
) -> Router {
    register_local_dynamic(
        router,
        Arc::new(RwLock::new(management)),
        plugins_file,
        stop,
        host,
    )
}

/// Register local rollout RPCs backed by a dynamically swappable [`Management`] handle
/// (used by rolling NAS hosts when promoting from standby to active routes without
/// rebinding `platform.sock`).
pub fn register_local_dynamic(
    router: Router,
    management: Arc<RwLock<Arc<Management>>>,
    plugins_file: Option<PathBuf>,
    stop: CancellationToken,
    host: Option<Arc<dyn HostRolloutController>>,
) -> Router {
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4);
    Arc::new(Control {
        management,
        plugins_file,
        release_checks: Default::default(),
        stop,
        host,
        default_instance_id: uuid::Uuid::now_v7().to_string(),
        default_build_digest: compute_current_exe_build_digest(),
    })
    .register(router)
    .with_route_limits("/trove.nas.v1.Rollout/Plugins", limits)
    .with_route_limits("/trove.nas.v1.Rollout/DiscoveryStats", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Drain", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Executors", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Host", limits)
    .with_route_limits("/trove.nas.v1.Rollout/HostEpoch", limits)
    .with_route_limits("/trove.nas.v1.Rollout/Transfers", limits)
    .with_route_limits("/trove.nas.v1.Rollout/SwitchWorkerSupervisor", limits)
}

fn require_local(context: &RequestContext) -> Result<(), ConnectError> {
    if context.headers().contains_key("x-weft-remote")
        || context.headers().contains_key("x-weft-pair")
    {
        return Err(ConnectError::permission_denied(
            "local NAS rollout required",
        ));
    }
    Ok(())
}

impl api::Rollout for Control {
    async fn plugins<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PluginRequest>,
    ) -> ServiceResult<impl Encodable<api::PluginVersions> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing plugin operation"))?;
        let management = self.management();
        let versions = match operation {
            Operation::Status(_) => {
                // Queue status readers before taking their snapshots. Management
                // holds no registry lock during the subsequent file checks.
                let mut checks = self.release_checks.clone().lock_owned().await;
                let mut versions = management.plugin_versions().await.map_err(rejected)?;
                if let Some(plugins_file) = self.plugins_file.clone() {
                    versions = tokio::task::spawn_blocking(move || {
                        checks.inspect(&plugins_file, &mut versions);
                        versions
                    })
                    .await
                    .map_err(|_| ConnectError::internal("plugin validation worker failed"))?;
                }
                Ok(versions)
            }
            Operation::Activate(name) => {
                let plugins_file = self.plugins_file.clone().ok_or_else(|| {
                    ConnectError::failed_precondition("NAS plugins not configured")
                })?;
                let release = name.clone();
                let input =
                    tokio::task::spawn_blocking(move || release::load(&plugins_file, &release))
                        .await
                        .map_err(|_| ConnectError::internal("plugin validation worker failed"))?
                        .map_err(rejected)?;
                management.activate_plugin_version(name, input).await
            }
            Operation::Select(key) => {
                management
                    .select_plugin_version(key.plugin_id, key.artifact)
                    .await
            }
            Operation::Retire(key) => {
                management
                    .retire_plugin_version(key.plugin_id, key.artifact)
                    .await
            }
        }
        .map_err(rejected)?;
        Ok(Response::new(api::PluginVersions::from(versions)))
    }

    async fn discovery_stats<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PluginKey>,
    ) -> ServiceResult<impl Encodable<api::DiscoveryStatsReport> + Send + use<'a>> {
        require_local(&context)?;
        let key = request.to_owned_message();
        for part in [&key.plugin_id, &key.artifact] {
            plugin_key_part(part).map_err(ConnectError::invalid_argument)?;
        }
        let management = self.management();
        let rows = management
            .discovery_stats(&key.plugin_id, &key.artifact)
            .await
            .map_err(rejected)?;
        Ok(Response::new(encode_discovery_stats(&key, rows)?))
    }

    async fn drain<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::DrainRequest>,
    ) -> ServiceResult<impl Encodable<api::DrainStatus> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing drain operation"))?;
        let management = self.management();
        let status = match operation {
            Drain::BeginTimeoutMs(timeout_ms) => management.begin_drain(timeout_ms).await,
            Drain::Renew(token) => management.renew_drain(token).await,
            Drain::Status(token) => management.drain_status(token).await,
            Drain::Resume(token) => management.resume_drain(token).await,
            // Signal the owning supervisor in the same poll as a successful seal.
            // Waiting for shutdown here would wait on this very request.
            Drain::Seal(token) => management
                .seal_drain(token)
                .await
                .inspect(|_| self.stop.cancel()),
        }
        .map_err(|error| ConnectError::new(error.code(), "NAS drain rejected"))?;
        Ok(Response::new(api::DrainStatus::from(status)))
    }

    async fn executors<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::ExecutorRequest>,
    ) -> ServiceResult<impl Encodable<api::ExecutorVersions> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing executor operation"))?;
        let management = self.management();
        let versions = match operation {
            Executor::Status(_) => management.executor_versions().await,
            Executor::Activate(version) => management.activate_executor_version(version).await,
            Executor::Select(version) => management.select_executor_version(version).await,
            Executor::Retire(version) => management.retire_executor_version(version).await,
        }
        .map_err(|error| ConnectError::new(error.code(), "NAS executor rollout rejected"))?;
        Ok(Response::new(api::ExecutorVersions::from(versions)))
    }

    async fn host<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::HostRolloutRequest>,
    ) -> ServiceResult<impl Encodable<api::HostRolloutStatus> + Send + use<'a>> {
        require_local(&context)?;
        let operation = request
            .to_owned_message()
            .operation
            .ok_or_else(|| ConnectError::invalid_argument("missing host rollout operation"))?;
        let status = match (&self.host, operation) {
            (Some(controller), HostOp::Status(_)) => controller.host_status().await?,
            (None, HostOp::Status(_)) => self.default_host_status(),
            (Some(controller), HostOp::HandoffPrepareTimeoutMs(timeout_ms)) => {
                validate_host_timeout(timeout_ms)?;
                controller.handoff_prepare(timeout_ms).await?
            }
            (Some(controller), HostOp::Promote(req)) => {
                if req.previous_holder_id.is_empty()
                    || req.previous_holder_id.len() > 256
                    || req.previous_holder_id.chars().any(char::is_control)
                {
                    return Err(ConnectError::invalid_argument(
                        "previous_holder_id must be a non-empty identifier",
                    ));
                }
                controller
                    .promote(req.expected_prev_epoch, req.previous_holder_id)
                    .await?
            }
            (Some(controller), HostOp::DemoteTimeoutMs(timeout_ms)) => {
                validate_host_timeout(timeout_ms)?;
                controller.demote(timeout_ms).await?
            }
            (Some(controller), HostOp::Resume(_)) => controller.resume().await?,
            (None, _) => {
                return Err(ConnectError::failed_precondition(
                    "whole-host rolling mode is not enabled",
                ));
            }
        };
        Ok(Response::new(api::HostRolloutStatus::from(status)))
    }

    async fn host_epoch<'a>(
        &'a self,
        context: RequestContext,
        _request: ServiceRequest<'_, api::Status>,
    ) -> ServiceResult<impl Encodable<api::HostEpochReport> + Send + use<'a>> {
        require_local(&context)?;
        let report = match &self.host {
            Some(controller) => controller.host_epoch().await?,
            None => self.default_host_epoch(),
        };
        Ok(Response::new(api::HostEpochReport::from(report)))
    }

    async fn transfers<'a>(
        &'a self,
        context: RequestContext,
        _request: ServiceRequest<'_, api::Status>,
    ) -> ServiceResult<impl Encodable<api::TransferStatusReport> + Send + use<'a>> {
        require_local(&context)?;
        let report = match &self.host {
            Some(controller) => controller.transfer_status().await?,
            None => TransferStatusReport {
                healthy: true,
                active_transfers: 0,
                transfers: Vec::new(),
            },
        };
        Ok(Response::new(api::TransferStatusReport::from(report)))
    }

    async fn switch_worker_supervisor<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::SwitchWorkerSupervisorRequest>,
    ) -> ServiceResult<impl Encodable<api::SwitchWorkerSupervisorResponse> + Send + use<'a>> {
        require_local(&context)?;
        let req = request.to_owned_message();
        if req.socket.is_empty() || req.socket.contains(['\0', '\n', '\r']) {
            return Err(ConnectError::invalid_argument(
                "worker supervisor socket path is required",
            ));
        }
        let socket = PathBuf::from(&req.socket);
        if !socket.is_absolute() {
            return Err(ConnectError::invalid_argument(
                "worker supervisor socket path must be absolute",
            ));
        }
        let controller = self.host.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition("whole-host rolling mode is not enabled")
        })?;
        let result = controller.switch_worker_supervisor(socket).await?;
        Ok(Response::new(api::SwitchWorkerSupervisorResponse::from(
            result,
        )))
    }
}

fn validate_host_timeout(timeout_ms: u64) -> Result<(), ConnectError> {
    if !(1..=MAX_HOST_TIMEOUT_MS).contains(&timeout_ms) {
        return Err(ConnectError::invalid_argument(
            "host rollout timeout must be between 1 and 900000 milliseconds",
        ));
    }
    Ok(())
}

fn rejected(error: trove_management::Error) -> ConnectError {
    ConnectError::new(error.code(), "NAS plugin rollout rejected")
}

fn plugin_key_part(value: &str) -> Result<String, &'static str> {
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err("expected a plugin identity");
    }
    Ok(value.into())
}

fn executor_digest(value: &str) -> Result<String, &'static str> {
    if !is_sha256_hex(value) {
        return Err("expected a lowercase SHA-256 digest");
    }
    Ok(value.into())
}

fn executor_selection(value: &str) -> Result<String, &'static str> {
    if value == "builtin" {
        return Ok(value.into());
    }
    executor_digest(value)
}

fn slot_name(value: &str) -> Result<String, &'static str> {
    if value.is_empty()
        || value.len() > 64
        || value == "."
        || value == ".."
        || value.contains("..")
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err("expected a valid slot name (for example 'blue' or 'green')");
    }
    Ok(value.into())
}

fn holder_id_arg(value: &str) -> Result<String, &'static str> {
    if value.is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err("expected a non-empty host instance identifier");
    }
    Ok(value.into())
}

#[derive(clap::Subcommand)]
pub enum Command {
    #[command(name = "plugin-activate")]
    Activate { release: String },
    #[command(name = "plugin-status")]
    Status,
    /// Read discovery counters for one exact plugin version without loading it.
    DiscoveryStats {
        #[arg(long, value_parser = plugin_key_part)]
        plugin_id: String,
        #[arg(long, value_parser = plugin_key_part)]
        artifact: String,
    },
    #[command(name = "plugin-select")]
    Select { plugin_id: String, artifact: String },
    #[command(name = "plugin-retire")]
    Retire { plugin_id: String, artifact: String },
    /// Pause new jobs with a renewable lease of 1 to 900000 milliseconds.
    DrainBegin {
        #[arg(value_parser = clap::value_parser!(u64).range(1..=900_000))]
        timeout_ms: u64,
    },
    /// Report remaining time and work for the current drain.
    DrainStatus {
        /// Reset the current lease to its original interval.
        #[arg(long)]
        renew: bool,
        token: String,
    },
    /// Resume admission before the drain expires.
    DrainResume { token: String },
    /// Seal an idle drain and request graceful shutdown. Verify host exit separately.
    DrainSeal { token: String },
    /// Verify and activate a staged executor for new jobs.
    ExecutorActivate {
        #[arg(value_name = "SHA256", value_parser = executor_digest)]
        version: String,
    },
    /// Route new jobs to a retained executor or the built-in executor.
    ExecutorSelect {
        #[arg(value_name = "SHA256|builtin", value_parser = executor_selection)]
        version: String,
    },
    /// Retire an unused external executor.
    ExecutorRetire {
        #[arg(value_name = "SHA256", value_parser = executor_digest)]
        version: String,
    },
    /// Report executor versions, work and retirement blockers.
    ExecutorStatus,
    /// Report whole-host rolling slot, role, lock, writer epoch and build identity.
    #[command(name = "host-status")]
    HostStatus,
    /// Query authoritative PostgreSQL writer_epoch and writer_holder_id directly.
    #[command(name = "host-epoch")]
    HostEpoch,
    /// Quiesce background loops, fence writers read-only and release root host.lock.
    #[command(name = "host-handoff-prepare")]
    HostHandoffPrepare {
        #[arg(value_parser = clap::value_parser!(u64).range(1..=900_000))]
        timeout_ms: u64,
    },
    /// Atomically acquire host.lock, advance PG+CAS writer epoch and activate this slot.
    #[command(name = "host-promote")]
    HostPromote {
        #[arg(long)]
        expected_prev_epoch: u64,
        #[arg(long, value_parser = holder_id_arg)]
        previous_holder_id: String,
    },
    /// Isolate and demote this slot back to read-only, releasing root host.lock.
    #[command(name = "host-demote")]
    HostDemote {
        #[arg(value_parser = clap::value_parser!(u64).range(1..=900_000))]
        timeout_ms: Option<u64>,
    },
    /// Resume a prepared slot if no candidate has promoted the writer epoch.
    #[command(name = "host-resume")]
    HostResume,
    /// Report live detached transfers from the host or worker-supervisor.
    #[command(name = "transfer-status")]
    TransferStatus {
        /// Query a worker-supervisor socket directly instead of host Rollout/Transfers.
        #[arg(long)]
        supervisor_socket: Option<PathBuf>,
    },
    /// Report L7 ingress proxy health, active slot and in-flight connection counts.
    #[command(name = "ingress-status")]
    IngressStatus {
        #[arg(long, alias = "socket")]
        control_socket: Option<PathBuf>,
    },
    /// Switch L7 ingress routing atomically to the target slot.
    #[command(name = "ingress-switch")]
    IngressSwitch {
        #[arg(value_parser = slot_name)]
        slot: String,
        #[arg(long, default_value_t = 5000)]
        hold_ms: u64,
        #[arg(long, alias = "socket")]
        control_socket: Option<PathBuf>,
    },
    /// Engage a bounded L7 ingress request hold barrier before cutover.
    #[command(name = "ingress-hold")]
    IngressHold {
        #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..=180_000))]
        max_ms: u64,
        #[arg(long, alias = "socket")]
        control_socket: Option<PathBuf>,
    },
    /// Release an active L7 ingress request hold barrier immediately.
    #[command(name = "ingress-release-hold")]
    IngressReleaseHold {
        #[arg(long, alias = "socket")]
        control_socket: Option<PathBuf>,
    },
    /// Hand off live listening descriptors via SCM_RIGHTS to ingress-next.
    #[command(name = "ingress-handoff")]
    IngressHandoff {
        #[arg(long)]
        target_socket: Option<PathBuf>,
        #[arg(long, alias = "socket")]
        control_socket: Option<PathBuf>,
    },
    /// Switch the active host's target worker-supervisor UDS socket for new transfers.
    #[command(name = "worker-supervisor-switch")]
    WorkerSupervisorSwitch { socket: PathBuf },
    /// Put a worker-supervisor into drain mode (rejecting new spawns while existing transfers finish).
    #[command(name = "worker-supervisor-drain")]
    WorkerSupervisorDrain {
        #[arg(long, alias = "socket")]
        supervisor_socket: Option<PathBuf>,
    },
    /// Clear drain mode on a worker-supervisor so it accepts new transfers again.
    #[command(name = "worker-supervisor-resume")]
    WorkerSupervisorResume {
        #[arg(long, alias = "socket")]
        supervisor_socket: Option<PathBuf>,
    },
}

#[derive(serde::Serialize)]
#[serde(untagged)]
pub enum Output {
    Plugins(PluginVersions),
    DiscoveryStats(Vec<DiscoveryStatsRow>),
    Drain(DrainStatus),
    Executors(ExecutorVersions),
    Host(HostStatus),
    HostEpoch(HostEpochReport),
    Transfers(TransferStatusReport),
    SupervisorStatus(SupervisorStatus),
    IngressStatus(IngressStatus),
    IngressSwitch(IngressSwitchResult),
    IngressHold(IngressHoldResult),
    IngressHandoff(IngressHandoffResult),
    WorkerSupervisorSwitch(WorkerSupervisorSwitchResult),
    WorkerSupervisorDrain(WorkerSupervisorDrainResult),
}

impl Command {
    pub async fn execute(self, socket: PathBuf) -> Result<Output, ConnectError> {
        match self {
            Self::IngressStatus { control_socket } => {
                let target = control_socket.unwrap_or(socket);
                let mut client = IngressClient::connect(&target)
                    .await
                    .map_err(ingress_error)?;
                let status = client.status().await.map_err(ingress_error)?;
                Ok(Output::IngressStatus(status))
            }
            Self::IngressSwitch {
                slot,
                hold_ms,
                control_socket,
            } => {
                let target = control_socket.unwrap_or(socket);
                let mut client = IngressClient::connect(&target)
                    .await
                    .map_err(ingress_error)?;
                let result = client.switch(slot, hold_ms).await.map_err(ingress_error)?;
                Ok(Output::IngressSwitch(result))
            }
            Self::IngressHold {
                max_ms,
                control_socket,
            } => {
                let target = control_socket.unwrap_or(socket);
                let mut client = IngressClient::connect(&target)
                    .await
                    .map_err(ingress_error)?;
                let held = client.hold(max_ms).await.map_err(ingress_error)?;
                Ok(Output::IngressHold(IngressHoldResult {
                    held,
                    max_ms: Some(max_ms),
                }))
            }
            Self::IngressReleaseHold { control_socket } => {
                let target = control_socket.unwrap_or(socket);
                let mut client = IngressClient::connect(&target)
                    .await
                    .map_err(ingress_error)?;
                let held = client.release_hold().await.map_err(ingress_error)?;
                Ok(Output::IngressHold(IngressHoldResult {
                    held,
                    max_ms: None,
                }))
            }
            Self::IngressHandoff {
                target_socket,
                control_socket,
            } => {
                let target = control_socket.unwrap_or(socket);
                let mut client = IngressClient::connect(&target)
                    .await
                    .map_err(ingress_error)?;
                let result = client
                    .handoff_fds(target_socket)
                    .await
                    .map_err(ingress_error)?;
                Ok(Output::IngressHandoff(result))
            }
            Self::TransferStatus {
                supervisor_socket: Some(sup_socket),
            } => {
                let mut client = WorkerSupervisorClient::connect(&sup_socket)
                    .await
                    .map_err(supervisor_error)?;
                let status = client.status().await.map_err(supervisor_error)?;
                Ok(Output::SupervisorStatus(status))
            }
            Self::WorkerSupervisorDrain { supervisor_socket } => {
                let target = supervisor_socket.unwrap_or(socket);
                let mut client = WorkerSupervisorClient::connect(&target)
                    .await
                    .map_err(supervisor_error)?;
                let (draining, active_transfers) =
                    client.begin_drain().await.map_err(supervisor_error)?;
                Ok(Output::WorkerSupervisorDrain(WorkerSupervisorDrainResult {
                    active_transfers: active_transfers as u64,
                    draining,
                }))
            }
            Self::WorkerSupervisorResume { supervisor_socket } => {
                let target = supervisor_socket.unwrap_or(socket);
                let mut client = WorkerSupervisorClient::connect(&target)
                    .await
                    .map_err(supervisor_error)?;
                let (draining, active_transfers) =
                    client.cancel_drain().await.map_err(supervisor_error)?;
                Ok(Output::WorkerSupervisorDrain(WorkerSupervisorDrainResult {
                    active_transfers: active_transfers as u64,
                    draining,
                }))
            }
            other => other.execute_host_rpc(socket).await,
        }
    }

    async fn execute_host_rpc(self, socket: PathBuf) -> Result<Output, ConnectError> {
        let uri: http::Uri = "http://weft.local".parse().expect("constant authority");
        let connection = Http2Connection::connect_unix(socket, uri.clone()).await?;
        let client = api::RolloutClient::new(
            connection.shared(1),
            ClientConfig::new(uri)
                .with_default_max_message_size(MAX_CONTROL_BYTES)
                .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4),
        );
        let plugins = async |operation| {
            let response = client
                .plugins(api::PluginRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Plugins(response.into_owned().try_into()?))
        };
        let drain = async |operation| {
            let renew = matches!(operation, Drain::Renew(_));
            let response = client
                .drain(api::DrainRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            let status = response.into_owned();
            if renew && !status.renewed {
                return Err(ConnectError::failed_precondition(
                    "NAS drain renewal not acknowledged",
                ));
            }
            Ok(Output::Drain(status.into()))
        };
        let executors = async |operation| {
            let response = client
                .executors(api::ExecutorRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Executors(response.into_owned().into()))
        };
        let host = async |operation| {
            let response = client
                .host(api::HostRolloutRequest {
                    operation: Some(operation),
                    ..Default::default()
                })
                .await?;
            Ok(Output::Host(response.into_owned().try_into()?))
        };
        let key = |plugin_id, artifact| api::PluginKey {
            plugin_id,
            artifact,
            ..Default::default()
        };
        match self {
            Self::Activate { release } => plugins(Operation::Activate(release)).await,
            Self::Status => plugins(Operation::Status(Default::default())).await,
            Self::DiscoveryStats {
                plugin_id,
                artifact,
            } => {
                let key = key(plugin_id, artifact);
                let response = client.discovery_stats(key.clone()).await?;
                Ok(Output::DiscoveryStats(decode_discovery_stats(
                    &key,
                    response.into_owned(),
                )?))
            }
            Self::Select {
                plugin_id,
                artifact,
            } => plugins(Operation::Select(key(plugin_id, artifact).into())).await,
            Self::Retire {
                plugin_id,
                artifact,
            } => plugins(Operation::Retire(key(plugin_id, artifact).into())).await,
            Self::DrainBegin { timeout_ms } => drain(Drain::BeginTimeoutMs(timeout_ms)).await,
            Self::DrainStatus { token, renew } => {
                drain(if renew {
                    Drain::Renew(token)
                } else {
                    Drain::Status(token)
                })
                .await
            }
            Self::DrainResume { token } => drain(Drain::Resume(token)).await,
            Self::DrainSeal { token } => drain(Drain::Seal(token)).await,
            Self::ExecutorActivate { version } => executors(Executor::Activate(version)).await,
            Self::ExecutorSelect { version } => executors(Executor::Select(version)).await,
            Self::ExecutorRetire { version } => executors(Executor::Retire(version)).await,
            Self::ExecutorStatus => executors(Executor::Status(Default::default())).await,
            Self::HostStatus => host(HostOp::Status(Default::default())).await,
            Self::HostEpoch => {
                let response = client.host_epoch(api::Status::default()).await?;
                Ok(Output::HostEpoch(response.into_owned().into()))
            }
            Self::HostHandoffPrepare { timeout_ms } => {
                host(HostOp::HandoffPrepareTimeoutMs(timeout_ms)).await
            }
            Self::HostPromote {
                expected_prev_epoch,
                previous_holder_id,
            } => {
                host(HostOp::Promote(
                    api::HostPromoteRequest {
                        expected_prev_epoch,
                        previous_holder_id,
                        ..Default::default()
                    }
                    .into(),
                ))
                .await
            }
            Self::HostDemote { timeout_ms } => {
                host(HostOp::DemoteTimeoutMs(
                    timeout_ms.unwrap_or(DEFAULT_DEMOTE_TIMEOUT_MS),
                ))
                .await
            }
            Self::HostResume => host(HostOp::Resume(Default::default())).await,
            Self::TransferStatus {
                supervisor_socket: None,
            } => {
                let response = client.transfers(api::Status::default()).await?;
                Ok(Output::Transfers(response.into_owned().into()))
            }
            Self::WorkerSupervisorSwitch { socket: target } => {
                let response = client
                    .switch_worker_supervisor(api::SwitchWorkerSupervisorRequest {
                        socket: target.to_string_lossy().into_owned(),
                        ..Default::default()
                    })
                    .await?;
                Ok(Output::WorkerSupervisorSwitch(response.into_owned().into()))
            }
            Self::IngressStatus { .. }
            | Self::IngressSwitch { .. }
            | Self::IngressHold { .. }
            | Self::IngressReleaseHold { .. }
            | Self::IngressHandoff { .. }
            | Self::WorkerSupervisorDrain { .. }
            | Self::WorkerSupervisorResume { .. }
            | Self::TransferStatus {
                supervisor_socket: Some(_),
            } => unreachable!("handled before connecting to host platform socket"),
        }
    }
}

fn ingress_error(error: IngressError) -> ConnectError {
    match error {
        IngressError::Invalid(msg) => ConnectError::invalid_argument(msg),
        IngressError::Remote { code, message } => {
            if code == "invalid" {
                ConnectError::invalid_argument(message)
            } else {
                ConnectError::failed_precondition(message)
            }
        }
        IngressError::Handoff(msg) => ConnectError::failed_precondition(msg),
        IngressError::Io(err) => ConnectError::unavailable(format!("ingress control I/O: {err}")),
        IngressError::Tls(msg) => ConnectError::internal(msg),
        IngressError::Json(err) => ConnectError::data_loss(format!("ingress JSON error: {err}")),
    }
}

fn supervisor_error(error: SupervisorError) -> ConnectError {
    match error {
        SupervisorError::Draining => {
            ConnectError::failed_precondition("worker supervisor is draining")
        }
        SupervisorError::Invalid(msg) => ConnectError::invalid_argument(msg),
        SupervisorError::Remote { code, message } => {
            if code == "invalid" {
                ConnectError::invalid_argument(message)
            } else {
                ConnectError::failed_precondition(message)
            }
        }
        SupervisorError::Io(err) => {
            ConnectError::unavailable(format!("worker supervisor I/O: {err}"))
        }
        SupervisorError::Json(err) => {
            ConnectError::data_loss(format!("worker supervisor JSON error: {err}"))
        }
    }
}

fn invalid_discovery_stats() -> ConnectError {
    ConnectError::data_loss("invalid discovery statistics")
}

fn check_discovery_row(key: &api::PluginKey, row: &DiscoveryStatsRow) -> Result<(), ConnectError> {
    if row.plugin_id != key.plugin_id
        || row.artifact != key.artifact
        || !matches!(
            (row.status.as_str(), row.stats.is_some()),
            ("ok", true) | ("stored" | "unsupported" | "busy" | "failed", false)
        )
    {
        return Err(invalid_discovery_stats());
    }
    Ok(())
}

fn encode_discovery_stats(
    key: &api::PluginKey,
    rows: Vec<DiscoveryStatsRow>,
) -> Result<api::DiscoveryStatsReport, ConnectError> {
    let mut report = api::DiscoveryStatsReport::default();
    for row in rows {
        check_discovery_row(key, &row)?;
        report.rows.push(api::DiscoveryStatsRow {
            plugin_id: row.plugin_id,
            artifact: row.artifact,
            executor: row.executor,
            instance_id: row.instance_id,
            status: row.status,
            stats_json: row
                .stats
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()
                .map_err(|_| invalid_discovery_stats())?,
            ..Default::default()
        });
    }
    Ok(report)
}

fn decode_discovery_stats(
    key: &api::PluginKey,
    report: api::DiscoveryStatsReport,
) -> Result<Vec<DiscoveryStatsRow>, ConnectError> {
    report
        .rows
        .into_iter()
        .map(|wire| {
            let row = DiscoveryStatsRow {
                plugin_id: wire.plugin_id,
                artifact: wire.artifact,
                executor: wire.executor,
                instance_id: wire.instance_id,
                status: wire.status,
                stats: wire
                    .stats_json
                    .as_deref()
                    .map(|bytes| DiscoveryStats::parse(bytes).ok_or_else(invalid_discovery_stats))
                    .transpose()?,
            };
            check_discovery_row(key, &row)?;
            Ok(row)
        })
        .collect()
}

impl From<ExecutorVersions> for api::ExecutorVersions {
    fn from(value: ExecutorVersions) -> Self {
        Self {
            versions: value
                .versions
                .into_iter()
                .map(|v| api::ExecutorVersion {
                    version: v.version,
                    current: v.current,
                    healthy: v.healthy,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    blockers: v.blockers,
                    ..Default::default()
                })
                .collect(),
            retired: value.retired,
            ..Default::default()
        }
    }
}

impl From<api::ExecutorVersions> for ExecutorVersions {
    fn from(value: api::ExecutorVersions) -> Self {
        Self {
            versions: value
                .versions
                .into_iter()
                .map(|v| ExecutorVersion {
                    version: v.version,
                    current: v.current,
                    healthy: v.healthy,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    blockers: v.blockers,
                })
                .collect(),
            retired: value.retired,
        }
    }
}

impl From<DrainStatus> for api::DrainStatus {
    fn from(value: DrainStatus) -> Self {
        Self {
            token: value.token,
            remaining_ms: value.remaining_ms,
            active: value.active,
            queued: value.queued,
            routes: value.routes,
            ready: value.ready,
            renewed: value.renewed,
            ..Default::default()
        }
    }
}

impl From<api::DrainStatus> for DrainStatus {
    fn from(value: api::DrainStatus) -> Self {
        Self {
            token: value.token,
            remaining_ms: value.remaining_ms,
            active: value.active,
            queued: value.queued,
            routes: value.routes,
            ready: value.ready,
            renewed: value.renewed,
        }
    }
}

impl From<PluginVersions> for api::PluginVersions {
    fn from(value: PluginVersions) -> Self {
        let capacity = value.capacity;
        Self {
            retired: value.retired,
            capacity: Some(api::PluginCapacity {
                limit: capacity.limit,
                resident: capacity.resident,
                starting: capacity.starting,
                exiting: capacity.exiting,
                reserved: capacity.reserved,
                executor_replicas: capacity.executor_replicas,
                stored_only: capacity.stored_only,
                reclaimable: capacity.reclaimable,
                processes_per_update: capacity.processes_per_update,
                ..Default::default()
            })
            .into(),
            versions: value
                .versions
                .into_iter()
                .map(|v| api::PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    state: v.state,
                    replicas: v.replicas,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    healthy: v.healthy,
                    blockers: v.blockers,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
}

// Use the domain serializer for CLI JSON. Proto JSON would turn 64-bit numbers
// into strings and omit default values, including empty releases and counts.
impl TryFrom<api::PluginVersions> for PluginVersions {
    type Error = ConnectError;

    fn try_from(value: api::PluginVersions) -> Result<Self, Self::Error> {
        let capacity = value
            .capacity
            .into_option()
            .ok_or_else(|| ConnectError::data_loss("missing plugin capacity"))?;
        if value.versions.iter().any(|v| {
            !matches!(
                v.state.as_str(),
                "resident" | "stored" | "exiting" | "failed" | "missing"
            )
        }) {
            return Err(ConnectError::data_loss("invalid plugin state"));
        }
        Ok(Self {
            retired: value.retired,
            capacity: PluginCapacity {
                limit: capacity.limit,
                resident: capacity.resident,
                starting: capacity.starting,
                exiting: capacity.exiting,
                reserved: capacity.reserved,
                executor_replicas: capacity.executor_replicas,
                stored_only: capacity.stored_only,
                reclaimable: capacity.reclaimable,
                processes_per_update: capacity.processes_per_update,
            },
            versions: value
                .versions
                .into_iter()
                .map(|v| PluginVersion {
                    plugin_id: v.plugin_id,
                    artifact: v.artifact,
                    release: v.release,
                    current: v.current,
                    state: v.state,
                    replicas: v.replicas,
                    active: v.active,
                    pending: v.pending,
                    oldest_ms: v.oldest_ms,
                    healthy: v.healthy,
                    blockers: v.blockers,
                })
                .collect(),
        })
    }
}

impl From<HostStatus> for api::HostRolloutStatus {
    fn from(value: HostStatus) -> Self {
        Self {
            slot: value.slot,
            role: value.role,
            holds_root_lock: value.holds_root_lock,
            writer_epoch: value.writer_epoch,
            instance_id: value.instance_id,
            build_digest: value.build_digest,
            pid: value.pid,
            standby_ready: value.standby_ready,
            active_transfers: value.active_transfers,
            adopted_transfers: value.adopted_transfers,
            drained_cleanly: value.drained_cleanly,
            inflight_requests: value.inflight_requests,
            active_connections: value.active_connections,
            db_writer_epoch: value.db_writer_epoch,
            db_writer_holder_id: value.db_writer_holder_id,
            binary_sha256: value.binary_sha256,
            active_supervisor_socket: value.active_supervisor_socket,
            ..Default::default()
        }
    }
}

impl From<HostEpochReport> for api::HostEpochReport {
    fn from(value: HostEpochReport) -> Self {
        Self {
            writer_epoch: value.writer_epoch,
            writer_holder_id: value.writer_holder_id,
            ..Default::default()
        }
    }
}

impl From<api::HostEpochReport> for HostEpochReport {
    fn from(value: api::HostEpochReport) -> Self {
        Self {
            writer_epoch: value.writer_epoch,
            writer_holder_id: value.writer_holder_id,
        }
    }
}

impl TryFrom<api::HostRolloutStatus> for HostStatus {
    type Error = ConnectError;

    fn try_from(value: api::HostRolloutStatus) -> Result<Self, Self::Error> {
        if !matches!(value.slot.as_str(), "blue" | "green" | "primary") {
            return Err(ConnectError::data_loss("invalid host slot"));
        }
        if !matches!(value.role.as_str(), "active" | "standby" | "demoted") {
            return Err(ConnectError::data_loss("invalid host role"));
        }
        if value.instance_id.is_empty() || value.build_digest.is_empty() || value.pid == 0 {
            return Err(ConnectError::data_loss("incomplete host rollout status"));
        }
        Ok(Self {
            slot: value.slot,
            role: value.role,
            holds_root_lock: value.holds_root_lock,
            writer_epoch: value.writer_epoch,
            instance_id: value.instance_id,
            build_digest: value.build_digest,
            pid: value.pid,
            standby_ready: value.standby_ready,
            active_transfers: value.active_transfers,
            adopted_transfers: value.adopted_transfers,
            drained_cleanly: value.drained_cleanly,
            inflight_requests: value.inflight_requests,
            active_connections: value.active_connections,
            db_writer_epoch: value.db_writer_epoch,
            db_writer_holder_id: value.db_writer_holder_id,
            binary_sha256: value.binary_sha256,
            active_supervisor_socket: value.active_supervisor_socket.filter(|s| !s.is_empty()),
        })
    }
}

impl From<TransferStatusReport> for api::TransferStatusReport {
    fn from(value: TransferStatusReport) -> Self {
        Self {
            healthy: value.healthy,
            active_transfers: value.active_transfers,
            transfers: value
                .transfers
                .into_iter()
                .map(|entry| api::TransferStatusEntry {
                    transfer_id: entry.transfer_id,
                    command_id: entry.command_id,
                    plugin_id: entry.plugin_id,
                    artifact: entry.artifact,
                    executor: entry.executor,
                    run_kind: entry.run_kind,
                    worker_pid: entry.worker_pid,
                    state: entry.state,
                    bytes_received: entry.bytes_received,
                    staged_bytes: entry.staged_bytes,
                    expected_bytes: entry.expected_bytes,
                    owner_epoch: entry.owner_epoch,
                    updated_at_ms: entry.updated_at_ms,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
}

impl From<api::TransferStatusReport> for TransferStatusReport {
    fn from(value: api::TransferStatusReport) -> Self {
        Self {
            healthy: value.healthy,
            active_transfers: value.active_transfers,
            transfers: value
                .transfers
                .into_iter()
                .map(|entry| TransferStatusEntry {
                    transfer_id: entry.transfer_id,
                    command_id: entry.command_id,
                    plugin_id: entry.plugin_id,
                    artifact: entry.artifact,
                    executor: entry.executor,
                    run_kind: entry.run_kind,
                    worker_pid: entry.worker_pid,
                    state: entry.state,
                    bytes_received: entry.bytes_received,
                    staged_bytes: entry.staged_bytes,
                    expected_bytes: entry.expected_bytes,
                    owner_epoch: entry.owner_epoch,
                    updated_at_ms: entry.updated_at_ms,
                })
                .collect(),
        }
    }
}

impl From<WorkerSupervisorSwitchResult> for api::SwitchWorkerSupervisorResponse {
    fn from(value: WorkerSupervisorSwitchResult) -> Self {
        Self {
            socket: value.socket,
            switched: value.switched,
            ..Default::default()
        }
    }
}

impl From<api::SwitchWorkerSupervisorResponse> for WorkerSupervisorSwitchResult {
    fn from(value: api::SwitchWorkerSupervisorResponse) -> Self {
        Self {
            socket: value.socket,
            switched: value.switched,
        }
    }
}

#[test]
fn discovery_stats_preserves_numeric_samples_and_unobserved_instances() {
    use buffa::Message;
    use serde_json::json;
    let key = api::PluginKey {
        plugin_id: "trove.fixture".into(),
        artifact: "ab".repeat(32),
        ..Default::default()
    };
    let counters = json!({
        "requests": u64::MAX, "parsed": 1, "parse_errors": 0, "limited": 0,
        "network_errors": 0, "other_errors": 0, "instructions": 0, "entries": 0,
        "empty_lists": 0, "modules": 0, "empty_modules": 0, "cursors": 0,
        "promoted": 0, "pinned": 0, "retweets": 0, "unsupported": 0, "unavailable": 0,
        "posts": 0, "author_mismatch": 0, "out_of_range": 0, "no_assets": 0,
        "assets": 0, "filtered": 0, "excluded": 0, "duplicates": 0, "emitted": 0,
        "confirmed_empty": 0, "partial": 0, "continued": 0, "stopped": 0, "delayed": 0,
        "repeated_pages": 1
    });
    let mut second = counters.clone();
    second["requests"] = json!(2);
    let expected = json!([
        {
            "plugin_id": key.plugin_id, "artifact": key.artifact, "executor": "builtin",
            "instance_id": "", "status": "stored", "stats": null
        },
        {
            "plugin_id": key.plugin_id, "artifact": key.artifact, "executor": "cd".repeat(32),
            "instance_id": "instance-1", "status": "ok",
            "stats": {"revision": 1, "sources": [counters, second]}
        }
    ]);
    let rows = serde_json::from_value(expected.clone()).unwrap();
    let encoded = encode_discovery_stats(&key, rows).unwrap().encode_to_vec();
    let mut report = api::DiscoveryStatsReport::decode_from_slice(&encoded).unwrap();
    let output = Output::DiscoveryStats(decode_discovery_stats(&key, report.clone()).unwrap());
    assert_eq!(serde_json::to_value(output).unwrap(), expected);

    let invalid = |report| {
        let Err(error) = decode_discovery_stats(&key, report) else {
            panic!("invalid discovery report accepted");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::DataLoss);
    };
    let mut wrong = report.clone();
    wrong.rows[0].artifact = "de".repeat(32);
    invalid(wrong);
    for status in ["ok", "unknown"] {
        let mut wrong = report.clone();
        wrong.rows[0].status = status.into();
        invalid(wrong);
    }
    report.rows[1].status = "busy".into();
    invalid(report.clone());
    report.rows[1].status = "ok".into();
    report.rows[1]
        .stats_json
        .as_mut()
        .unwrap()
        .resize(4097, b' ');
    invalid(report.clone());
    report.rows[1].stats_json = Some(br#"{"private":"untrusted"}"#.to_vec());
    invalid(report);
}

#[test]
fn status_json_keeps_numeric_counts_empty_values_and_optional_lease_time() {
    use buffa::Message;
    use serde_json::json;
    let expected = json!({
        "capacity": {
            "limit": u64::MAX, "resident": 5, "starting": 2, "exiting": 1,
            "reserved": 5, "executor_replicas": 3, "stored_only": 1,
            "reclaimable": 1, "processes_per_update": 2
        },
        "versions": [
            {
                "plugin_id": "trove.fixture", "artifact": "build-1", "release": "",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "stored", "replicas": 0, "healthy": false, "blockers": []
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-2", "release": "v2",
                "current": true, "active": u64::MAX, "pending": 1, "oldest_ms": 0,
                "state": "resident", "replicas": 3, "healthy": true, "blockers": ["active"]
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-3", "release": "v3",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "resident", "replicas": 0, "healthy": true, "blockers": []
            },
            {
                "plugin_id": "trove.fixture", "artifact": "build-4", "release": "v4",
                "current": false, "active": 0, "pending": 0, "oldest_ms": null,
                "state": "exiting", "replicas": 0, "healthy": false, "blockers": ["exiting"]
            }
        ],
        "retired": ""
    });
    let domain: PluginVersions = serde_json::from_value(expected.clone()).unwrap();
    let encoded = api::PluginVersions::from(domain).encode_to_vec();
    let response = api::PluginVersions::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Plugins(response.try_into().unwrap())).unwrap(),
        expected
    );
}

#[test]
fn plugin_report_requires_capacity_and_a_known_state() {
    let mut report = api::PluginVersions::default();
    assert!(PluginVersions::try_from(report.clone()).is_err());
    report.capacity = Some(api::PluginCapacity {
        limit: 8,
        processes_per_update: 1,
        ..Default::default()
    })
    .into();
    report.versions.push(api::PluginVersion::default());
    assert!(PluginVersions::try_from(report.clone()).is_err());
    for state in ["failed", "missing"] {
        report.versions[0].state = state.into();
        let decoded = PluginVersions::try_from(report.clone()).unwrap();
        assert_eq!(decoded.versions[0].state, state);
    }
}

#[test]
fn executor_json_preserves_versions_retirement_and_lease_counters() {
    use buffa::Message;
    use serde_json::json;
    let digest = "ab01".repeat(16);
    let versions = ExecutorVersions {
        versions: vec![
            ExecutorVersion {
                version: "builtin".into(),
                current: true,
                healthy: true,
                active: 0,
                pending: 0,
                oldest_ms: None,
                blockers: vec![],
            },
            ExecutorVersion {
                version: digest.clone(),
                current: false,
                healthy: false,
                active: 1,
                pending: u64::MAX,
                oldest_ms: Some(0),
                blockers: vec!["pending".into()],
            },
        ],
        retired: "c".repeat(64),
    };
    let encoded = api::ExecutorVersions::from(versions).encode_to_vec();
    let response = api::ExecutorVersions::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Executors(response.into())).unwrap(),
        json!({
            "versions": [
                {
                    "version": "builtin", "current": true, "healthy": true,
                    "active": 0, "pending": 0, "oldest_ms": null, "blockers": []
                },
                {
                    "version": digest, "current": false, "healthy": false,
                    "active": 1, "pending": u64::MAX, "oldest_ms": 0, "blockers": ["pending"]
                }
            ],
            "retired": "c".repeat(64)
        })
    );
}

#[test]
fn drain_json_preserves_numeric_counts_and_false_after_wire_round_trip() {
    use buffa::Message;
    use serde_json::json;
    let status = DrainStatus {
        token: "current".into(),
        remaining_ms: 900_000,
        renewed: false,
        active: u64::MAX,
        queued: 0,
        routes: 2,
        ready: false,
    };
    let encoded = api::DrainStatus::from(status).encode_to_vec();
    let response = api::DrainStatus::decode_from_slice(&encoded).unwrap();
    assert_eq!(
        serde_json::to_value(Output::Drain(response.into())).unwrap(),
        json!({
            "token": "current", "remaining_ms": 900000, "active": u64::MAX,
            "queued": 0, "routes": 2, "ready": false
        })
    );
}

#[cfg(test)]
async fn with_local_control(test: impl AsyncFnOnce(PathBuf, CancellationToken)) {
    with_test_control(None, test).await;
}

#[cfg(test)]
async fn with_test_control(
    fixture: Option<weft_plugin_host::Registration>,
    test: impl AsyncFnOnce(PathBuf, CancellationToken),
) {
    use std::time::Duration;
    let wait = Duration::from_secs(30);
    tokio::time::timeout(wait, async {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let root = temp.path().canonicalize().unwrap();
        let host = crate::TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: root.join("library"),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: wait,
                    max_staging_bytes: 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        let plugins_file = root.join("plugins.json");
        if let Some(registration) = fixture {
            host.management()
                .register(registration, None)
                .await
                .unwrap();
        } else {
            crate::startup_plugins::Manifest::from_nas_bytes_at(
                &plugins_file,
                br#"{"plugins":[]}"#,
            )
            .unwrap()
            .restore_nas_versions(
                &host.management(),
                root.join("plugin-versions.json"),
                plugins_file.clone(),
            )
            .await
            .unwrap();
        }
        let socket = root.join("platform.sock");
        let stop = CancellationToken::new();
        let platform_stop = weft_core::CancellationToken::new();
        let router = register_local(
            Router::new(),
            host.management(),
            Some(plugins_file),
            stop.clone(),
        );
        let server = tokio::spawn(weft_core::server::serve_unix_service(
            tokio::net::UnixListener::bind(&socket).unwrap(),
            weft_core::rpc::configured_service(router),
            platform_stop.clone(),
        ));
        test(socket, stop).await;
        platform_stop.cancel();
        server.await.unwrap().unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a synthetic provider socket and a numeric snapshot from its process harness"]
async fn discovery_stats_round_trip_with_resident_provider() {
    use std::{env, time::Duration};
    let plugin_id = env::var("TROVE_TEST_DISCOVERY_PLUGIN").unwrap();
    let artifact = env::var("TROVE_TEST_DISCOVERY_ARTIFACT").unwrap();
    let expected =
        DiscoveryStats::parse(env::var("TROVE_TEST_DISCOVERY_SAMPLE").unwrap().as_bytes()).unwrap();
    assert!(expected.revision > 0 && expected.sources.iter().all(|s| s.requests > 0));
    let registration = weft_plugin_host::Registration {
        plugin_id: plugin_id.clone(),
        artifact: artifact.clone(),
        endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(
            env::var_os("TROVE_TEST_DISCOVERY_SOCKET").unwrap().into(),
        ),
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_secs(3),
    };
    with_test_control(Some(registration), async |socket, stop| {
        let command = Command::DiscoveryStats {
            plugin_id: plugin_id.clone(),
            artifact: artifact.clone(),
        };
        let output = command.execute(socket).await.unwrap();
        let rows: Vec<DiscoveryStatsRow> =
            serde_json::from_slice(&serde_json::to_vec(&output).unwrap()).unwrap();
        let [row] = rows.as_slice() else {
            panic!("expected only the registered process")
        };
        assert!(row.plugin_id == plugin_id && row.artifact == artifact);
        assert_eq!(row.status, "ok");
        assert!(!row.instance_id.is_empty());
        assert_eq!(row.stats.as_ref(), Some(&expected));
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn discovery_stats_rejects_forwarding_and_incomplete_keys_over_local_connect() {
    with_local_control(async |socket, stop| {
        let incomplete = Command::DiscoveryStats {
            plugin_id: "trove.fixture".into(),
            artifact: String::new(),
        };
        let Err(error) = incomplete.execute(socket.clone()).await else {
            panic!("discovery without an artifact succeeded");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::InvalidArgument);

        for header in ["x-weft-remote", "x-weft-pair"] {
            let uri: http::Uri = "http://weft.local".parse().unwrap();
            let connection = Http2Connection::connect_unix(socket.clone(), uri.clone())
                .await
                .unwrap();
            let client = api::RolloutClient::new(
                connection.shared(1),
                ClientConfig::new(uri).with_default_header(header, "forwarded"),
            );
            let key = api::PluginKey {
                plugin_id: "trove.fixture".into(),
                artifact: "ab".repeat(32),
                ..Default::default()
            };
            let Err(error) = client.discovery_stats(key).await else {
                panic!("forwarded discovery succeeded");
            };
            assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        }
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_plugin_release_preserves_the_report_over_local_connect() {
    with_local_control(async |socket, stop| {
        let status = async || {
            let output = Command::Status.execute(socket.clone()).await.unwrap();
            serde_json::to_value(output).unwrap()
        };
        let before = status().await;
        assert_eq!(before["versions"], serde_json::json!([]));
        assert_eq!(before["retired"], "");
        assert_eq!(before["capacity"]["stored_only"], 0);
        assert_eq!(before["capacity"]["executor_replicas"], 0);
        let missing = Command::Activate {
            release: "absent".into(),
        };
        let Err(error) = missing.execute(socket.clone()).await else {
            panic!("missing release activated");
        };
        assert_eq!(error.code, connectrpc::ErrorCode::NotFound);
        assert_eq!(status().await, before);
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_executor_release_leaves_builtin_serving() {
    with_local_control(async |socket, stop| {
        let missing = Command::ExecutorActivate {
            version: "a".repeat(64),
        };
        assert!(missing.execute(socket.clone()).await.is_err());
        let Output::Executors(report) = Command::ExecutorStatus.execute(socket).await.unwrap()
        else {
            panic!("unexpected rollout response");
        };
        assert!(report.retired.is_empty());
        let current: Vec<_> = report.versions.iter().filter(|v| v.current).collect();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].version, "builtin");
        assert!(current[0].healthy);
        assert!(!stop.is_cancelled());
    })
    .await;
}

#[test]
fn drain_owner_can_request_renewal() {
    use clap::Parser;

    #[derive(Parser)]
    struct Rollout {
        #[command(subcommand)]
        command: Command,
    }

    let parsed = Rollout::try_parse_from(["rollout", "drain-status", "--renew", "token"]).unwrap();
    assert!(
        matches!(parsed.command, Command::DrainStatus { renew: true, token } if token == "token")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_successful_local_seal_signals_host_shutdown() {
    with_local_control(async |socket, stop| {
        let call = async |command: Command| {
            let Output::Drain(status) = command.execute(socket.clone()).await? else {
                panic!("unexpected plugin response");
            };
            Ok::<_, ConnectError>(status)
        };
        let begin = || Command::DrainBegin {
            timeout_ms: 900_000,
        };
        for timeout_ms in [0, 900_001] {
            assert!(call(Command::DrainBegin { timeout_ms }).await.is_err());
        }
        let first = call(begin()).await.unwrap();
        assert!(!first.token.is_empty());
        call(Command::DrainResume {
            token: first.token.clone(),
        })
        .await
        .unwrap();
        let next = call(begin()).await.unwrap();
        assert_ne!(first.token, next.token);
        assert!(
            call(Command::DrainSeal {
                token: first.token.clone()
            })
            .await
            .is_err()
        );

        for header in ["x-weft-remote", "x-weft-pair"] {
            let uri: http::Uri = "http://weft.local".parse().unwrap();
            let connection = Http2Connection::connect_unix(socket.clone(), uri.clone())
                .await
                .unwrap();
            let client = api::RolloutClient::new(
                connection.shared(1),
                ClientConfig::new(uri).with_default_header(header, "forwarded"),
            );
            let result = client
                .drain(api::DrainRequest {
                    operation: Some(Drain::Seal(next.token.clone())),
                    ..Default::default()
                })
                .await;
            let Err(error) = result else {
                panic!("forwarded seal succeeded");
            };
            assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied);
        }

        let renew = |token| Command::DrainStatus { token, renew: true };
        assert!(call(renew(first.token)).await.is_err());
        let renewed = call(renew(next.token.clone())).await.unwrap();
        assert_eq!(renewed.token, next.token);
        assert_eq!(renewed.remaining_ms, 900_000);
        assert_eq!(
            serde_json::to_value(Output::Drain(renewed)).unwrap()["renewed"],
            true
        );
        let status = call(Command::DrainStatus {
            renew: false,
            token: next.token.clone(),
        })
        .await
        .unwrap();
        assert_eq!(status.token, next.token);
        assert!(!status.renewed);
        assert!((1..=900_000).contains(&status.remaining_ms));
        assert_eq!((status.active, status.queued, status.routes), (0, 0, 0));
        assert!(status.ready);
        assert!(!stop.is_cancelled());
        call(Command::DrainSeal { token: next.token })
            .await
            .unwrap();
        assert!(stop.is_cancelled());
    })
    .await;
}

#[test]
fn host_status_and_transfer_report_json_match_deploy_schema_after_wire_round_trip() {
    use buffa::Message;
    use serde_json::json;

    let status = HostStatus {
        slot: "green".into(),
        role: "standby".into(),
        holds_root_lock: false,
        writer_epoch: 7,
        instance_id: "inst-green-01".into(),
        build_digest: "sha256:abcdef0123456789".into(),
        pid: 4242,
        standby_ready: true,
        active_transfers: 2,
        adopted_transfers: 1,
        drained_cleanly: false,
        inflight_requests: 3,
        active_connections: 4,
        db_writer_epoch: 8,
        db_writer_holder_id: "inst-blue-00".into(),
        binary_sha256: "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            .into(),
        active_supervisor_socket: Some("/slots/worker-supervisor-v2.sock".into()),
    };
    let encoded = api::HostRolloutStatus::from(status.clone()).encode_to_vec();
    let decoded = api::HostRolloutStatus::decode_from_slice(&encoded).unwrap();
    let round_tripped = HostStatus::try_from(decoded).unwrap();
    assert_eq!(round_tripped, status);
    assert_eq!(
        serde_json::to_value(Output::Host(round_tripped)).unwrap(),
        json!({
            "slot": "green",
            "role": "standby",
            "holds_root_lock": false,
            "writer_epoch": 7,
            "instance_id": "inst-green-01",
            "build_digest": "sha256:abcdef0123456789",
            "pid": 4242,
            "standby_ready": true,
            "active_transfers": 2,
            "adopted_transfers": 1,
            "drained_cleanly": false,
            "inflight_requests": 3,
            "active_connections": 4,
            "db_writer_epoch": 8,
            "db_writer_holder_id": "inst-blue-00",
            "binary_sha256": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "active_supervisor_socket": "/slots/worker-supervisor-v2.sock"
        })
    );

    let epoch_report = HostEpochReport {
        writer_epoch: 8,
        writer_holder_id: "inst-blue-00".into(),
    };
    let encoded_ep = api::HostEpochReport::from(epoch_report.clone()).encode_to_vec();
    let decoded_ep = api::HostEpochReport::decode_from_slice(&encoded_ep).unwrap();
    assert_eq!(
        serde_json::to_value(Output::HostEpoch(decoded_ep.into())).unwrap(),
        json!({
            "writer_epoch": 8,
            "writer_holder_id": "inst-blue-00"
        })
    );

    // Invalid slot, role, empty instance/build, or pid 0 must be rejected.
    let mut bad = api::HostRolloutStatus::from(status.clone());
    bad.slot = "yellow".into();
    assert!(HostStatus::try_from(bad).is_err());

    let mut bad = api::HostRolloutStatus::from(status.clone());
    bad.role = "unknown".into();
    assert!(HostStatus::try_from(bad).is_err());

    let mut bad = api::HostRolloutStatus::from(status.clone());
    bad.instance_id.clear();
    assert!(HostStatus::try_from(bad).is_err());

    let mut bad = api::HostRolloutStatus::from(status);
    bad.pid = 0;
    assert!(HostStatus::try_from(bad).is_err());

    let report = TransferStatusReport {
        healthy: true,
        active_transfers: 1,
        transfers: vec![TransferStatusEntry {
            transfer_id: "xfer-1".into(),
            command_id: "cmd-1".into(),
            plugin_id: "fixture.plugin".into(),
            artifact: "v1".into(),
            executor: "builtin".into(),
            run_kind: "history".into(),
            worker_pid: 9001,
            state: "running".into(),
            bytes_received: 65_536,
            staged_bytes: 65_536,
            expected_bytes: Some(131_072),
            owner_epoch: 7,
            updated_at_ms: 1_700_000_000_000,
        }],
    };
    let encoded_t = api::TransferStatusReport::from(report.clone()).encode_to_vec();
    let decoded_t = api::TransferStatusReport::decode_from_slice(&encoded_t).unwrap();
    let round_tripped_t: TransferStatusReport = decoded_t.into();
    assert_eq!(round_tripped_t, report);
    assert_eq!(
        serde_json::to_value(Output::Transfers(round_tripped_t)).unwrap(),
        json!({
            "healthy": true,
            "active_transfers": 1,
            "transfers": [
                {
                    "transfer_id": "xfer-1",
                    "command_id": "cmd-1",
                    "plugin_id": "fixture.plugin",
                    "artifact": "v1",
                    "executor": "builtin",
                    "run_kind": "history",
                    "worker_pid": 9001,
                    "state": "running",
                    "bytes_received": 65536,
                    "staged_bytes": 65536,
                    "expected_bytes": 131072,
                    "owner_epoch": 7,
                    "updated_at_ms": 1_700_000_000_000i64
                }
            ]
        })
    );

    let switched = WorkerSupervisorSwitchResult {
        socket: "/slots/worker-supervisor-next.sock".into(),
        switched: true,
    };
    let encoded_s = api::SwitchWorkerSupervisorResponse::from(switched.clone()).encode_to_vec();
    let decoded_s = api::SwitchWorkerSupervisorResponse::decode_from_slice(&encoded_s).unwrap();
    assert_eq!(
        serde_json::to_value(Output::WorkerSupervisorSwitch(decoded_s.into())).unwrap(),
        json!({
            "socket": "/slots/worker-supervisor-next.sock",
            "switched": true
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_rollout_rpcs_require_local_socket_and_round_trip_controller() {
    use std::sync::Mutex;
    struct FakeHost {
        status: Mutex<HostStatus>,
    }
    impl HostRolloutController for FakeHost {
        fn host_status(&self) -> HostRolloutFuture<'_, HostStatus> {
            let st = self.status.lock().unwrap().clone();
            Box::pin(async move { Ok(st) })
        }
        fn host_epoch(&self) -> HostRolloutFuture<'_, HostEpochReport> {
            let st = self.status.lock().unwrap();
            let report = HostEpochReport {
                writer_epoch: st.db_writer_epoch,
                writer_holder_id: st.db_writer_holder_id.clone(),
            };
            Box::pin(async move { Ok(report) })
        }
        fn handoff_prepare(&self, _timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
            let mut st = self.status.lock().unwrap();
            st.role = "demoted".into();
            st.holds_root_lock = false;
            st.drained_cleanly = true;
            let out = st.clone();
            Box::pin(async move { Ok(out) })
        }
        fn promote(
            &self,
            expected_prev_epoch: u64,
            _previous_holder_id: String,
        ) -> HostRolloutFuture<'_, HostStatus> {
            let mut st = self.status.lock().unwrap();
            st.role = "active".into();
            st.holds_root_lock = true;
            st.writer_epoch = expected_prev_epoch + 1;
            st.db_writer_epoch = expected_prev_epoch + 1;
            st.db_writer_holder_id = st.instance_id.clone();
            let out = st.clone();
            Box::pin(async move { Ok(out) })
        }
        fn demote(&self, _timeout_ms: u64) -> HostRolloutFuture<'_, HostStatus> {
            let mut st = self.status.lock().unwrap();
            st.role = "demoted".into();
            st.holds_root_lock = false;
            let out = st.clone();
            Box::pin(async move { Ok(out) })
        }
        fn resume(&self) -> HostRolloutFuture<'_, HostStatus> {
            let mut st = self.status.lock().unwrap();
            st.role = "active".into();
            st.holds_root_lock = true;
            let out = st.clone();
            Box::pin(async move { Ok(out) })
        }
        fn transfer_status(&self) -> HostRolloutFuture<'_, TransferStatusReport> {
            Box::pin(async {
                Ok(TransferStatusReport {
                    healthy: true,
                    active_transfers: 0,
                    transfers: Vec::new(),
                })
            })
        }
        fn switch_worker_supervisor(
            &self,
            socket: PathBuf,
        ) -> HostRolloutFuture<'_, WorkerSupervisorSwitchResult> {
            let sock = socket.to_string_lossy().into_owned();
            self.status.lock().unwrap().active_supervisor_socket = Some(sock.clone());
            Box::pin(async move {
                Ok(WorkerSupervisorSwitchResult {
                    socket: sock,
                    switched: true,
                })
            })
        }
    }

    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path().canonicalize().unwrap();
    let host = crate::TroveHost::initialize(crate::Config {
        files: weft_file_host::Config {
            data_root: root.join("library"),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: std::time::Duration::from_secs(30),
                max_staging_bytes: 1024 * 1024,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let controller = Arc::new(FakeHost {
        status: Mutex::new(HostStatus {
            slot: "blue".into(),
            role: "standby".into(),
            holds_root_lock: false,
            writer_epoch: 0,
            instance_id: "inst-blue-1".into(),
            build_digest: "sha256:test".into(),
            pid: std::process::id(),
            standby_ready: true,
            active_transfers: 0,
            adopted_transfers: 0,
            drained_cleanly: false,
            inflight_requests: 0,
            active_connections: 0,
            db_writer_epoch: 4,
            db_writer_holder_id: "inst-old".into(),
            binary_sha256: compute_current_exe_build_digest(),
            active_supervisor_socket: Some("/slots/worker-supervisor.sock".into()),
        }),
    });
    let socket = root.join("platform.sock");
    let stop = CancellationToken::new();
    let platform_stop = weft_core::CancellationToken::new();
    let router = register_local_with_host(
        Router::new(),
        host.management(),
        None,
        stop.clone(),
        Some(controller),
    );
    let server = tokio::spawn(weft_core::server::serve_unix_service(
        tokio::net::UnixListener::bind(&socket).unwrap(),
        weft_core::rpc::configured_service(router),
        platform_stop.clone(),
    ));

    // Reject forwarded headers on Host, Transfers, SwitchWorkerSupervisor.
    for header in ["x-weft-remote", "x-weft-pair"] {
        let uri: http::Uri = "http://weft.local".parse().unwrap();
        let conn = Http2Connection::connect_unix(socket.clone(), uri.clone())
            .await
            .unwrap();
        let client = api::RolloutClient::new(
            conn.shared(1),
            ClientConfig::new(uri).with_default_header(header, "forwarded"),
        );
        let err = client
            .host(api::HostRolloutRequest {
                operation: Some(HostOp::Status(Default::default())),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::PermissionDenied);

        let err = client.transfers(api::Status::default()).await.unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::PermissionDenied);

        let err = client.host_epoch(api::Status::default()).await.unwrap_err();
        assert_eq!(err.code, connectrpc::ErrorCode::PermissionDenied);
    }

    let Output::Host(st0) = Command::HostStatus.execute(socket.clone()).await.unwrap() else {
        panic!("expected Host output");
    };
    assert_eq!(st0.role, "standby");
    assert!(st0.standby_ready);
    assert_eq!(st0.db_writer_epoch, 4);
    assert_eq!(st0.db_writer_holder_id, "inst-old");
    assert_eq!(st0.binary_sha256, compute_current_exe_build_digest());
    assert!(st0.binary_sha256.starts_with("sha256:"));
    assert_eq!(st0.binary_sha256.len(), 7 + 64);
    assert_eq!(
        st0.active_supervisor_socket.as_deref(),
        Some("/slots/worker-supervisor.sock")
    );

    let Output::HostEpoch(ep0) = Command::HostEpoch.execute(socket.clone()).await.unwrap() else {
        panic!("expected HostEpoch output");
    };
    assert_eq!(ep0.writer_epoch, 4);
    assert_eq!(ep0.writer_holder_id, "inst-old");

    let Output::Host(promoted) = (Command::HostPromote {
        expected_prev_epoch: 4,
        previous_holder_id: "inst-old".into(),
    })
    .execute(socket.clone())
    .await
    .unwrap() else {
        panic!("expected Host output");
    };
    assert_eq!(promoted.role, "active");
    assert!(promoted.holds_root_lock);
    assert_eq!(promoted.writer_epoch, 5);

    let Output::Host(prepared) = (Command::HostHandoffPrepare { timeout_ms: 5_000 })
        .execute(socket.clone())
        .await
        .unwrap()
    else {
        panic!("expected Host output");
    };
    assert_eq!(prepared.role, "demoted");
    assert!(!prepared.holds_root_lock);
    assert!(prepared.drained_cleanly);

    let Output::Host(resumed) = Command::HostResume.execute(socket.clone()).await.unwrap() else {
        panic!("expected Host output");
    };
    assert_eq!(resumed.role, "active");
    assert!(resumed.holds_root_lock);

    let Output::Transfers(transfers) = (Command::TransferStatus {
        supervisor_socket: None,
    })
    .execute(socket.clone())
    .await
    .unwrap() else {
        panic!("expected Transfers output");
    };
    assert!(transfers.healthy);
    assert_eq!(transfers.active_transfers, 0);

    let Output::WorkerSupervisorSwitch(sw) = (Command::WorkerSupervisorSwitch {
        socket: PathBuf::from("/slots/worker-supervisor-2.sock"),
    })
    .execute(socket.clone())
    .await
    .unwrap() else {
        panic!("expected WorkerSupervisorSwitch output");
    };
    assert!(sw.switched);
    assert_eq!(sw.socket, "/slots/worker-supervisor-2.sock");
    let Output::Host(st_after_sw) = Command::HostStatus.execute(socket.clone()).await.unwrap()
    else {
        panic!("expected Host output");
    };
    assert_eq!(
        st_after_sw.active_supervisor_socket.as_deref(),
        Some("/slots/worker-supervisor-2.sock")
    );

    platform_stop.cancel();
    server.await.unwrap().unwrap();
    host.close().await.unwrap();
}
