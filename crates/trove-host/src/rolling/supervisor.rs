//! Replaceable `WorkerSupervisor` UDS service for spawning and reaping detached
//! transfer workers, cross-process proxy route engines, and multi-file job-scoped
//! ref-counted route ownership.
//!
//! In Docker Compose (or standalone multi-process deployments), `WorkerSupervisor`
//! runs outside the `nas-blue` / `nas-green` host containers in the shared
//! `worker-net` network namespace so stopping Host A never terminates active
//! `TransferWorker` processes OR their loopback proxy engines. During supervisor
//! self-replacement, `BeginDrain` rejects new spawns while keeping the draining
//! supervisor alive until all workers AND all route engines finish (`active_transfers == 0`).

use super::{
    common::{
        ensure_private_dir, probe_process_start_id, read_frame,
        record_detached_worker_pidfile_with_id, verify_pinned_executable, write_frame,
        write_frame_sync,
    },
    transfer::{TransferPhase, TransferSpec, TransferState},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    future::Future,
    io::{self, Read},
    os::unix::net::UnixStream as StdUnixStream,
    path::{Component, Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::UnixStream,
    process::{Child, Command},
    sync::{oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use weft_host::BoundSocket;
use weft_route::{
    CancellationToken as RouteCancellationToken, DetachedRouteLease, LaunchEngineRequest,
    LaunchedEngine, RemoteRouteEngineHandle, RouteEngineLauncher, RouteError,
};

const GENERATION_MARKER_FILE: &str = ".weft-route-generation.json";
const MAX_MARKER_BYTES: u64 = 16 * 1024;
const MAX_RECENTLY_EXITED: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct GenerationMarker {
    marker_token: String,
    trusted_root: PathBuf,
    directory: PathBuf,
}

/// Wire request mirroring [`weft_route::LaunchEngineRequest`] for cross-process
/// proxy engine validation and spawn inside `worker-supervisor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteEngineLaunchSpec {
    pub executable: PathBuf,
    pub directory: PathBuf,
    #[serde(default)]
    pub extra_socket_dir: Option<PathBuf>,
    pub trusted_root: PathBuf,
    pub marker_token: String,
    #[serde(default)]
    pub validation_only: bool,
}

impl From<&LaunchEngineRequest> for RouteEngineLaunchSpec {
    fn from(req: &LaunchEngineRequest) -> Self {
        Self {
            executable: req.executable.clone(),
            directory: req.directory.clone(),
            extra_socket_dir: req.extra_socket_dir.clone(),
            trusted_root: req.trusted_root.clone(),
            marker_token: req.marker_token.clone(),
            validation_only: req.validation_only,
        }
    }
}

/// Result returned when `WorkerSupervisor` starts a proxy route engine subprocess.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnedRouteEngine {
    pub engine_id: String,
    pub engine_pid: Option<u32>,
    pub engine_pgid: Option<u32>,
    pub process_start_id: Option<String>,
}

/// Result returned when `WorkerSupervisor` launches a transfer worker subprocess.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpawnResult {
    pub transfer_id: String,
    pub pid: u32,
    pub socket_path: PathBuf,
}

/// Summary of one live child transfer worker tracked by `WorkerSupervisor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferSummary {
    pub transfer_id: String,
    pub command_id: String,
    pub pid: u32,
    pub socket_path: PathBuf,
    pub state: TransferPhase,
}

/// Health and active-worker snapshot reported by `WorkerSupervisor`.
///
/// Field layout matches deploy's `validate_transfer_status` contract
/// (`{"active_transfers": int, "healthy": bool, ...}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupervisorStatus {
    pub healthy: bool,
    pub pid: u32,
    pub active_transfers: usize,
    pub transfers: Vec<TransferSummary>,
    pub draining: bool,
    #[serde(default)]
    pub active_route_engines: usize,
}

/// Length-prefixed JSON RPC request accepted by `WorkerSupervisor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SupervisorRequest {
    SpawnTransfer(Box<TransferSpec>),
    Status,
    BeginDrain,
    CancelDrain,
    CheckRouteConfig(RouteEngineLaunchSpec),
    SpawnRouteEngine(RouteEngineLaunchSpec),
    StopRouteEngine {
        engine_id: String,
    },
    RouteEngineAlive {
        engine_id: String,
    },
    AttachJobRoute {
        namespace: String,
        command_id: String,
        lease: Box<DetachedRouteLease>,
        transfer_ids: Vec<String>,
    },
    ReleaseJobRouteRef {
        namespace: String,
        command_id: String,
        transfer_id: String,
    },
}

/// Length-prefixed JSON RPC response returned by `WorkerSupervisor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SupervisorResponse {
    Spawned(SpawnResult),
    Status(SupervisorStatus),
    Draining {
        draining: bool,
        active_transfers: usize,
    },
    RouteEngineSpawned(SpawnedRouteEngine),
    RouteEngineAlive {
        alive: bool,
    },
    Ok,
    Error {
        code: String,
        message: String,
    },
}

/// Typed error returned by `WorkerSupervisor` and `WorkerSupervisorClient`.
#[derive(Debug, thiserror::Error)]
pub enum SupervisorError {
    #[error("worker supervisor is draining and rejecting new transfers")]
    Draining,
    #[error("supervisor RPC error ({code}): {message}")]
    Remote { code: String, message: String },
    #[error("invalid supervisor request: {0}")]
    Invalid(String),
    #[error("supervisor I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("supervisor JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

impl SupervisorError {
    pub fn is_draining(&self) -> bool {
        matches!(self, Self::Draining)
    }
}

/// Optional launch configuration for `WorkerSupervisor`.
#[derive(Clone, Debug, Default)]
pub struct WorkerSupervisorConfig {
    /// Trusted prefix arguments passed before `transfer-worker --transfer-id <id> --spec-stdin`
    /// (for example `["--config", "/config/nas.json"]` when launching `trove-nas`).
    pub extra_prefix_args: Vec<String>,
}

struct TrackedWorker {
    command_id: String,
    pid: u32,
    socket_path: PathBuf,
    manifest_path: PathBuf,
}

#[derive(Clone)]
struct RouteEngineCleanupSpec {
    directory: PathBuf,
    extra_socket_dir: Option<PathBuf>,
    trusted_root: PathBuf,
    marker_token: String,
}

struct ManagedRouteEngine {
    stop_tx: Option<oneshot::Sender<oneshot::Sender<Result<(), String>>>>,
    alive: Arc<AtomicBool>,
    done_rx: watch::Receiver<bool>,
    cleanup: RouteEngineCleanupSpec,
}

struct JobRouteOwner {
    lease: DetachedRouteLease,
    active_transfer_ids: BTreeSet<String>,
}

struct SupervisorState {
    draining: bool,
    pending: BTreeSet<String>,
    workers: BTreeMap<String, TrackedWorker>,
    recently_exited: VecDeque<String>,
    route_engines: BTreeMap<String, ManagedRouteEngine>,
    job_routes: BTreeMap<(String, String, String), JobRouteOwner>,
}

impl SupervisorState {
    fn active_count(&self) -> usize {
        self.workers
            .len()
            .saturating_add(self.pending.len())
            .saturating_add(self.route_engines.len())
            .saturating_add(self.job_routes.len())
    }

    fn record_exited_worker(&mut self, transfer_id: String) {
        if self.recently_exited.len() >= MAX_RECENTLY_EXITED {
            self.recently_exited.pop_front();
        }
        self.recently_exited.push_back(transfer_id);
    }

    fn was_recently_exited(&self, transfer_id: &str) -> bool {
        self.recently_exited.iter().any(|id| id == transfer_id)
    }

    fn release_transfer_from_job_routes(
        &mut self,
        namespace: Option<&str>,
        command_id: Option<&str>,
        transfer_id: &str,
    ) -> Vec<DetachedRouteLease> {
        let mut to_remove = Vec::new();
        for (key, owner) in &mut self.job_routes {
            if let Some(ns) = namespace
                && key.0 != ns
            {
                continue;
            }
            if let Some(cmd) = command_id
                && key.1 != cmd
            {
                continue;
            }
            owner.active_transfer_ids.remove(transfer_id);
            if owner.active_transfer_ids.is_empty() {
                to_remove.push(key.clone());
            }
        }
        let mut expired = Vec::with_capacity(to_remove.len());
        for key in to_remove {
            if let Some(owner) = self.job_routes.remove(&key) {
                expired.push(owner.lease);
            }
        }
        expired
    }

    fn snapshot(&self) -> SupervisorStatus {
        let transfers = self
            .workers
            .iter()
            .map(|(transfer_id, entry)| {
                let state =
                    read_manifest_phase(&entry.manifest_path).unwrap_or(TransferPhase::Starting);
                TransferSummary {
                    transfer_id: transfer_id.clone(),
                    command_id: entry.command_id.clone(),
                    pid: entry.pid,
                    socket_path: entry.socket_path.clone(),
                    state,
                }
            })
            .collect::<Vec<_>>();
        SupervisorStatus {
            healthy: true,
            pid: std::process::id(),
            active_transfers: self.active_count(),
            transfers,
            draining: self.draining,
            active_route_engines: self.route_engines.len(),
        }
    }
}

fn publish_active_count(
    state: &Arc<Mutex<SupervisorState>>,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) {
    if let Some(tx) = active_tx.as_ref() {
        let count = state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_count();
        let _ = tx.send(count);
    }
}

fn read_manifest_phase(path: &Path) -> Option<TransferPhase> {
    let bytes = fs::read(path).ok()?;
    let state: TransferState = serde_json::from_slice(&bytes).ok()?;
    Some(state.state)
}

/// Decoupled UDS process supervisor owning `TransferWorker` and proxy route engine
/// subprocess lifetimes.
pub struct WorkerSupervisor;

impl WorkerSupervisor {
    /// Serve the `WorkerSupervisor` RPC protocol on `socket_path` until `stop` is cancelled.
    pub async fn serve(
        socket_path: impl AsRef<Path>,
        data_root: impl AsRef<Path>,
        cas_root: impl AsRef<Path>,
        stop: CancellationToken,
    ) -> Result<(), SupervisorError> {
        Self::serve_with_config(
            socket_path,
            data_root,
            cas_root,
            WorkerSupervisorConfig::default(),
            None,
            stop,
        )
        .await
    }

    /// Serve `WorkerSupervisor` with explicit supervisor-side launch prefix arguments and an
    /// optional watch channel publishing live `active_transfers` counts.
    pub async fn serve_with_config(
        socket_path: impl AsRef<Path>,
        data_root: impl AsRef<Path>,
        cas_root: impl AsRef<Path>,
        config: WorkerSupervisorConfig,
        active_tx: Option<watch::Sender<usize>>,
        stop: CancellationToken,
    ) -> Result<(), SupervisorError> {
        let socket_path = socket_path.as_ref();
        let data_root = data_root.as_ref().to_path_buf();
        let cas_root = cas_root.as_ref().to_path_buf();

        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            ensure_private_dir(parent)?;
        }
        ensure_private_dir(&data_root.join("transfers"))?;
        ensure_private_dir(&data_root.join("staging").join("transfers"))?;
        if !cas_root.exists() {
            ensure_private_dir(&cas_root)?;
        }

        let (_bound, listener) = BoundSocket::bind(socket_path)?;
        let state = Arc::new(Mutex::new(SupervisorState {
            draining: false,
            pending: BTreeSet::new(),
            workers: BTreeMap::new(),
            recently_exited: VecDeque::new(),
            route_engines: BTreeMap::new(),
            job_routes: BTreeMap::new(),
        }));
        let config = Arc::new(config);
        let active_tx = Arc::new(active_tx);

        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                Some(_) = connections.join_next() => {},
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    let state = state.clone();
                    let data_root = data_root.clone();
                    let cas_root = cas_root.clone();
                    let config = config.clone();
                    let active_tx = active_tx.clone();
                    let conn_stop = stop.clone();
                    connections.spawn(async move {
                        handle_connection(
                            stream,
                            state,
                            data_root,
                            cas_root,
                            config,
                            active_tx,
                            conn_stop,
                        )
                        .await;
                    });
                }
            }
        }
        drop(listener);
        let _ = tokio::time::timeout(Duration::from_secs(2), async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        Ok(())
    }
}

async fn handle_connection(
    mut stream: UnixStream,
    state: Arc<Mutex<SupervisorState>>,
    data_root: PathBuf,
    cas_root: PathBuf,
    config: Arc<WorkerSupervisorConfig>,
    active_tx: Arc<Option<watch::Sender<usize>>>,
    stop: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame::<SupervisorRequest>(&mut stream) => {
                match frame {
                    Ok(Some(req)) => req,
                    Ok(None) | Err(_) => break,
                }
            }
        };

        let response = match request {
            SupervisorRequest::Status => {
                let snapshot = state.lock().unwrap_or_else(|e| e.into_inner()).snapshot();
                SupervisorResponse::Status(snapshot)
            }
            SupervisorRequest::BeginDrain => {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                guard.draining = true;
                SupervisorResponse::Draining {
                    draining: true,
                    active_transfers: guard.active_count(),
                }
            }
            SupervisorRequest::CancelDrain => {
                let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                guard.draining = false;
                SupervisorResponse::Draining {
                    draining: false,
                    active_transfers: guard.active_count(),
                }
            }
            SupervisorRequest::SpawnTransfer(spec) => {
                spawn_worker(*spec, &state, &data_root, &cas_root, &config, &active_tx).await
            }
            SupervisorRequest::CheckRouteConfig(spec) => check_route_config(spec).await,
            SupervisorRequest::SpawnRouteEngine(spec) => {
                spawn_route_engine(spec, &state, &active_tx).await
            }
            SupervisorRequest::StopRouteEngine { engine_id } => {
                stop_route_engine_by_id(&engine_id, &state, &active_tx).await
            }
            SupervisorRequest::RouteEngineAlive { engine_id } => {
                let alive = state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .route_engines
                    .get(&engine_id)
                    .is_some_and(|engine| engine.alive.load(Ordering::Acquire));
                SupervisorResponse::RouteEngineAlive { alive }
            }
            SupervisorRequest::AttachJobRoute {
                namespace,
                command_id,
                lease,
                transfer_ids,
            } => {
                attach_job_route(
                    namespace,
                    command_id,
                    *lease,
                    transfer_ids,
                    &state,
                    &active_tx,
                )
                .await
            }
            SupervisorRequest::ReleaseJobRouteRef {
                namespace,
                command_id,
                transfer_id,
            } => {
                let expired = {
                    let mut guard = state.lock().unwrap_or_else(|e| e.into_inner());
                    guard.release_transfer_from_job_routes(
                        Some(&namespace),
                        Some(&command_id),
                        &transfer_id,
                    )
                };
                for lease in expired {
                    cleanup_supervisor_detached_lease(&lease, &state, &active_tx).await;
                }
                publish_active_count(&state, &active_tx);
                SupervisorResponse::Ok
            }
        };

        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }
    }
}

async fn spawn_worker(
    mut spec: TransferSpec,
    state: &Arc<Mutex<SupervisorState>>,
    data_root: &Path,
    cas_root: &Path,
    config: &WorkerSupervisorConfig,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) -> SupervisorResponse {
    if let Err(error) = spec.validate() {
        return SupervisorResponse::Error {
            code: "invalid".into(),
            message: error.to_string(),
        };
    }

    // Bind worker paths inside this supervisor's configured data/CAS roots if unset.
    if spec.data_root.as_os_str().is_empty() {
        spec.data_root = data_root.to_path_buf();
    }
    if spec.cas_root.as_os_str().is_empty() {
        spec.cas_root = cas_root.to_path_buf();
    }

    let binary = match verify_pinned_executable(&spec.worker_binary) {
        Ok(path) => path,
        Err(error) => {
            return SupervisorResponse::Error {
                code: "invalid_binary".into(),
                message: error.to_string(),
            };
        }
    };

    let transfers_dir = spec.data_root.join("transfers");
    if let Err(error) = ensure_private_dir(&transfers_dir) {
        return SupervisorResponse::Error {
            code: "io".into(),
            message: format!("failed to prepare transfers directory: {error}"),
        };
    }

    // Atomically check draining/duplicate and reserve a pending slot before spawning
    // so BeginDrain and concurrent SpawnTransfer calls cannot race.
    {
        let mut guard = state.lock().expect("supervisor state lock");
        if guard.draining {
            return SupervisorResponse::Error {
                code: "draining".into(),
                message: "worker supervisor is draining and rejecting new transfers".into(),
            };
        }
        if guard.workers.contains_key(&spec.transfer_id)
            || guard.pending.contains(&spec.transfer_id)
        {
            return SupervisorResponse::Error {
                code: "already_exists".into(),
                message: format!("transfer {} is already active", spec.transfer_id),
            };
        }
        guard.pending.insert(spec.transfer_id.clone());
    }
    let release_pending = |id: &str| {
        let mut guard = state.lock().expect("supervisor state lock");
        guard.pending.remove(id);
        let remaining = guard.active_count();
        drop(guard);
        if let Some(tx) = active_tx.as_ref() {
            let _ = tx.send(remaining);
        }
    };

    // P0 #1: Deliver credential-bearing TransferSpec exclusively in memory over
    // the inherited anonymous stdin pipe FD; NEVER persist `*.spec.json` on disk.
    let mut cmd = Command::new(&binary);
    cmd.args(&config.extra_prefix_args)
        .arg("transfer-worker")
        .arg("--transfer-id")
        .arg(&spec.transfer_id)
        .arg("--spec-stdin")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            release_pending(&spec.transfer_id);
            return SupervisorResponse::Error {
                code: "spawn_failed".into(),
                message: format!("failed to spawn transfer worker: {error}"),
            };
        }
    };

    let Some(stdin) = child.stdin.take() else {
        let _ = child.start_kill();
        let _ = child.wait().await;
        release_pending(&spec.transfer_id);
        return SupervisorResponse::Error {
            code: "spawn_failed".into(),
            message: "spawned transfer worker missing stdin pipe".into(),
        };
    };

    if let Err(error) = TransferSpec::write_to_stdin(stdin, &spec).await {
        let _ = child.start_kill();
        let _ = child.wait().await;
        release_pending(&spec.transfer_id);
        return SupervisorResponse::Error {
            code: "spawn_failed".into(),
            message: format!("failed to deliver transfer spec over stdin pipe: {error}"),
        };
    }

    let Some(pid) = child.id() else {
        let _ = child.wait().await;
        release_pending(&spec.transfer_id);
        return SupervisorResponse::Error {
            code: "spawn_failed".into(),
            message: "spawned transfer worker exited immediately without PID".into(),
        };
    };
    if spec.detach_session {
        record_detached_worker_pidfile_with_id(pid, pid, Some(&spec.transfer_id));
    }

    let transfer_id = spec.transfer_id.clone();
    let socket_path = spec.socket_path();
    let manifest_path = spec.manifest_path();

    let active_count = {
        let mut guard = state.lock().expect("supervisor state lock");
        guard.pending.remove(&transfer_id);
        guard.workers.insert(
            transfer_id.clone(),
            TrackedWorker {
                command_id: spec.command_id.clone(),
                pid,
                socket_path: socket_path.clone(),
                manifest_path,
            },
        );
        guard.active_count()
    };
    if let Some(tx) = active_tx.as_ref() {
        let _ = tx.send(active_count);
    }

    // Dedicated reaper task immediately awaits waitpid() on every spawned worker
    // so zero zombie processes can ever accumulate, and automatically releases
    // its refcount from any job-scoped detached proxy route.
    let reaper_state = state.clone();
    let reaper_tx = active_tx.clone();
    let reaper_id = transfer_id.clone();
    tokio::spawn(async move {
        let _ = child.wait().await;
        let expired_routes = {
            let mut guard = reaper_state.lock().expect("supervisor state lock");
            guard.workers.remove(&reaper_id);
            guard.record_exited_worker(reaper_id.clone());
            guard.release_transfer_from_job_routes(None, None, &reaper_id)
        };
        for lease in expired_routes {
            cleanup_supervisor_detached_lease(&lease, &reaper_state, &reaper_tx).await;
        }
        publish_active_count(&reaper_state, &reaper_tx);
    });

    SupervisorResponse::Spawned(SpawnResult {
        transfer_id,
        pid,
        socket_path,
    })
}

fn has_allowed_generation_prefix(name: &str, is_extra_socket_dir: bool) -> bool {
    if is_extra_socket_dir {
        name.starts_with("weft-route-")
    } else {
        name.starts_with("generation-")
            || name.starts_with("val-")
            || name.starts_with("weft-route-")
    }
}

fn validate_route_generation_dir(
    dir: &Path,
    trusted_root: &Path,
    marker_token: &str,
    is_extra_socket_dir: bool,
) -> Result<PathBuf, String> {
    if trusted_root.as_os_str().is_empty() || marker_token.is_empty() {
        return Err("missing trusted_root or marker_token".into());
    }
    if dir.as_os_str().is_empty()
        || dir
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err("route generation directory contains invalid path components".into());
    }
    let dir_name = dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| "invalid route generation directory name".to_owned())?;
    if !has_allowed_generation_prefix(dir_name, is_extra_socket_dir) {
        return Err("route generation directory prefix not allowed".into());
    }
    let meta = fs::symlink_metadata(dir)
        .map_err(|err| format!("inspect route generation directory failed: {err}"))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err("route generation directory must be a non-symlink directory".into());
    }
    let canonical_dir = fs::canonicalize(dir)
        .map_err(|err| format!("canonicalize route generation directory failed: {err}"))?;
    let canonical_name = canonical_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| "invalid canonical route generation directory name".to_owned())?;
    if !has_allowed_generation_prefix(canonical_name, is_extra_socket_dir) {
        return Err("canonical route generation directory prefix not allowed".into());
    }
    let canonical_parent = canonical_dir
        .parent()
        .ok_or_else(|| "route generation directory has no parent".to_owned())?;
    let canonical_trusted_root = fs::canonicalize(trusted_root)
        .map_err(|err| format!("canonicalize trusted_root failed: {err}"))?;
    let expected_marker_root = if is_extra_socket_dir {
        let mut allowed = vec![canonical_trusted_root];
        if let Ok(base) = fs::canonicalize(Path::new("/tmp")) {
            allowed.push(base);
        }
        if let Ok(tmp) = fs::canonicalize(std::env::temp_dir()) {
            allowed.push(tmp);
        }
        allowed
            .into_iter()
            .find(|root| root.as_path() == canonical_parent)
            .ok_or_else(|| "extra socket dir outside trusted roots".to_owned())?
    } else {
        if canonical_parent != canonical_trusted_root.as_path() {
            return Err("route generation directory outside trusted_root".into());
        }
        canonical_trusted_root
    };

    let marker_path = canonical_dir.join(GENERATION_MARKER_FILE);
    use std::os::unix::fs::OpenOptionsExt;
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(&marker_path)
        .map_err(|err| format!("open generation marker failed: {err}"))?;
    let file_meta = file
        .metadata()
        .map_err(|err| format!("stat generation marker failed: {err}"))?;
    if !file_meta.is_file() || file_meta.len() > MAX_MARKER_BYTES {
        return Err("invalid generation marker file".into());
    }
    let mut raw = Vec::new();
    file.take(MAX_MARKER_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|err| format!("read generation marker failed: {err}"))?;
    if raw.len() as u64 > MAX_MARKER_BYTES {
        return Err("generation marker exceeds size limit".into());
    }
    let marker: GenerationMarker = serde_json::from_slice(&raw)
        .map_err(|err| format!("parse generation marker failed: {err}"))?;
    if marker.marker_token.is_empty()
        || marker.marker_token != marker_token
        || marker.trusted_root != expected_marker_root
        || marker.directory != canonical_dir
    {
        return Err("generation marker ownership mismatch".into());
    }
    Ok(canonical_dir)
}

fn route_engine_command(executable: &Path, directory: &Path) -> Command {
    let mut cmd = Command::new(executable);
    cmd.arg("-d")
        .arg(directory)
        .arg("-f")
        .arg(directory.join("config.yaml"))
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false)
        .process_group(0);
    cmd
}

async fn terminate_owned_child(child: &mut Child) -> Result<(), String> {
    if child
        .try_wait()
        .map_err(|err| format!("try_wait failed: {err}"))?
        .is_some()
    {
        return Ok(());
    }
    if let Some(id) = child.id() {
        use nix::{
            errno::Errno,
            sys::signal::{Signal, kill},
            unistd::Pid,
        };
        match kill(Pid::from_raw(id as i32), Signal::SIGTERM) {
            Ok(()) | Err(Errno::ESRCH) => {}
            Err(_) => {
                child
                    .start_kill()
                    .map_err(|err| format!("start_kill failed: {err}"))?;
            }
        }
    }
    match tokio::time::timeout(Duration::from_secs(3), child.wait()).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(err)) => Err(format!("wait after SIGTERM failed: {err}")),
        Err(_) => {
            child
                .start_kill()
                .map_err(|err| format!("SIGKILL failed: {err}"))?;
            tokio::time::timeout(Duration::from_secs(3), child.wait())
                .await
                .map_err(|_| "timed out waiting for route engine after SIGKILL".to_owned())?
                .map_err(|err| format!("wait after SIGKILL failed: {err}"))?;
            Ok(())
        }
    }
}

async fn remove_validated_route_dirs(cleanup: &RouteEngineCleanupSpec) {
    if let Ok(dir) = validate_route_generation_dir(
        &cleanup.directory,
        &cleanup.trusted_root,
        &cleanup.marker_token,
        false,
    ) {
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
    if let Some(extra) = cleanup.extra_socket_dir.as_deref()
        && let Ok(dir) =
            validate_route_generation_dir(extra, &cleanup.trusted_root, &cleanup.marker_token, true)
    {
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}

async fn check_route_config(spec: RouteEngineLaunchSpec) -> SupervisorResponse {
    let executable = match verify_pinned_executable(&spec.executable) {
        Ok(path) => path,
        Err(error) => {
            return SupervisorResponse::Error {
                code: "invalid_binary".into(),
                message: error.to_string(),
            };
        }
    };
    if let Err(msg) = validate_route_generation_dir(
        &spec.directory,
        &spec.trusted_root,
        &spec.marker_token,
        false,
    ) {
        return SupervisorResponse::Error {
            code: "invalid".into(),
            message: msg,
        };
    }
    let mut cmd = route_engine_command(&executable, &spec.directory);
    cmd.arg("-t").kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            return SupervisorResponse::Error {
                code: "spawn_failed".into(),
                message: format!("failed to spawn route config check: {error}"),
            };
        }
    };
    match tokio::time::timeout(Duration::from_secs(10), child.wait()).await {
        Ok(Ok(status)) if status.success() => SupervisorResponse::Ok,
        Ok(Ok(status)) => SupervisorResponse::Error {
            code: "engine".into(),
            message: format!("route config check exited with {status}"),
        },
        Ok(Err(error)) => SupervisorResponse::Error {
            code: "engine".into(),
            message: format!("route config check wait failed: {error}"),
        },
        Err(_) => {
            let _ = terminate_owned_child(&mut child).await;
            SupervisorResponse::Error {
                code: "engine".into(),
                message: "route config check timed out".into(),
            }
        }
    }
}

async fn spawn_route_engine(
    spec: RouteEngineLaunchSpec,
    state: &Arc<Mutex<SupervisorState>>,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) -> SupervisorResponse {
    let executable = match verify_pinned_executable(&spec.executable) {
        Ok(path) => path,
        Err(error) => {
            return SupervisorResponse::Error {
                code: "invalid_binary".into(),
                message: error.to_string(),
            };
        }
    };
    if let Err(msg) = validate_route_generation_dir(
        &spec.directory,
        &spec.trusted_root,
        &spec.marker_token,
        false,
    ) {
        return SupervisorResponse::Error {
            code: "invalid".into(),
            message: msg,
        };
    }
    if let Some(extra) = spec.extra_socket_dir.as_deref()
        && let Err(msg) =
            validate_route_generation_dir(extra, &spec.trusted_root, &spec.marker_token, true)
    {
        return SupervisorResponse::Error {
            code: "invalid".into(),
            message: msg,
        };
    }

    let engine_id = format!("reng-{}", uuid::Uuid::now_v7());
    {
        let mut guard = state.lock().expect("supervisor state lock");
        if guard.draining && !spec.validation_only {
            return SupervisorResponse::Error {
                code: "draining".into(),
                message: "worker supervisor is draining and rejecting new route engines".into(),
            };
        }
        guard.pending.insert(engine_id.clone());
    }

    let mut child = match route_engine_command(&executable, &spec.directory).spawn() {
        Ok(child) => child,
        Err(error) => {
            {
                let mut guard = state.lock().expect("supervisor state lock");
                guard.pending.remove(&engine_id);
            }
            publish_active_count(state, active_tx);
            return SupervisorResponse::Error {
                code: "spawn_failed".into(),
                message: format!("failed to spawn route engine: {error}"),
            };
        }
    };

    let engine_pid = child.id();
    let engine_pgid = engine_pid;
    let process_start_id = engine_pid.and_then(probe_process_start_id);

    let (stop_tx, stop_rx) = oneshot::channel::<oneshot::Sender<Result<(), String>>>();
    let (done_tx, done_rx) = watch::channel(false);
    let alive = Arc::new(AtomicBool::new(true));
    let cleanup = RouteEngineCleanupSpec {
        directory: spec.directory,
        extra_socket_dir: spec.extra_socket_dir,
        trusted_root: spec.trusted_root,
        marker_token: spec.marker_token,
    };

    let cleanup_for_task = cleanup.clone();
    {
        let mut guard = state.lock().expect("supervisor state lock");
        guard.pending.remove(&engine_id);
        guard.route_engines.insert(
            engine_id.clone(),
            ManagedRouteEngine {
                stop_tx: Some(stop_tx),
                alive: alive.clone(),
                done_rx,
                cleanup,
            },
        );
    }
    publish_active_count(state, active_tx);

    // Dedicated engine owner task holds the live `Child`, immediately reaps
    // unexpected exits (zero zombies), and honors explicit StopRouteEngine calls.
    let task_state = state.clone();
    let task_tx = active_tx.clone();
    let task_engine_id = engine_id.clone();
    let task_alive = alive;
    tokio::spawn(async move {
        let mut cleaned = false;
        tokio::select! {
            biased;
            _ = child.wait() => {}
            req = stop_rx => {
                cleaned = true;
                if let Ok(reply) = req {
                    let res = terminate_owned_child(&mut child).await;
                    if res.is_ok() {
                        remove_validated_route_dirs(&cleanup_for_task).await;
                    }
                    let _ = reply.send(res);
                } else {
                    let _ = terminate_owned_child(&mut child).await;
                    remove_validated_route_dirs(&cleanup_for_task).await;
                }
            }
        }
        if !cleaned {
            remove_validated_route_dirs(&cleanup_for_task).await;
        }
        task_alive.store(false, Ordering::Release);
        {
            let mut guard = task_state.lock().expect("supervisor state lock");
            guard.route_engines.remove(&task_engine_id);
        }
        let _ = done_tx.send(true);
        publish_active_count(&task_state, &task_tx);
    });

    SupervisorResponse::RouteEngineSpawned(SpawnedRouteEngine {
        engine_id,
        engine_pid,
        engine_pgid,
        process_start_id,
    })
}

async fn stop_route_engine_by_id(
    engine_id: &str,
    state: &Arc<Mutex<SupervisorState>>,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) -> SupervisorResponse {
    let entry = {
        let mut guard = state.lock().expect("supervisor state lock");
        guard.route_engines.get_mut(engine_id).map(|engine| {
            (
                engine.stop_tx.take(),
                engine.done_rx.clone(),
                engine.cleanup.clone(),
            )
        })
    };
    let Some((stop_tx, mut done_rx, cleanup)) = entry else {
        // Idempotent if already stopped/exited.
        return SupervisorResponse::Ok;
    };
    if let Some(stop_tx) = stop_tx {
        let (reply_tx, reply_rx) = oneshot::channel();
        if stop_tx.send(reply_tx).is_ok()
            && let Ok(Err(msg)) = reply_rx.await
        {
            return SupervisorResponse::Error {
                code: "shutdown".into(),
                message: msg,
            };
        }
    }
    let _ = done_rx.wait_for(|&done| done).await;
    remove_validated_route_dirs(&cleanup).await;
    publish_active_count(state, active_tx);
    SupervisorResponse::Ok
}

async fn attach_job_route(
    namespace: String,
    command_id: String,
    lease: DetachedRouteLease,
    transfer_ids: Vec<String>,
    state: &Arc<Mutex<SupervisorState>>,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) -> SupervisorResponse {
    if namespace.is_empty() || command_id.is_empty() {
        return SupervisorResponse::Error {
            code: "invalid".into(),
            message: "namespace and command_id must be non-empty".into(),
        };
    }
    let mut should_cleanup_now = false;
    {
        let mut guard = state.lock().expect("supervisor state lock");
        let live_refs: BTreeSet<String> = transfer_ids
            .into_iter()
            .filter(|id| !id.is_empty() && !guard.was_recently_exited(id))
            .collect();
        let key = (namespace, command_id, lease.lease.lease_id.clone());
        if live_refs.is_empty() {
            if let Some(existing) = guard.job_routes.get(&key) {
                if existing.active_transfer_ids.is_empty() {
                    guard.job_routes.remove(&key);
                    should_cleanup_now = true;
                }
            } else {
                should_cleanup_now = true;
            }
        } else {
            guard
                .job_routes
                .entry(key)
                .and_modify(|owner| owner.active_transfer_ids.extend(live_refs.iter().cloned()))
                .or_insert(JobRouteOwner {
                    lease: lease.clone(),
                    active_transfer_ids: live_refs,
                });
        }
    }
    if should_cleanup_now {
        cleanup_supervisor_detached_lease(&lease, state, active_tx).await;
    }
    publish_active_count(state, active_tx);
    SupervisorResponse::Ok
}

async fn cleanup_supervisor_detached_lease(
    lease: &DetachedRouteLease,
    state: &Arc<Mutex<SupervisorState>>,
    active_tx: &Arc<Option<watch::Sender<usize>>>,
) {
    if let Some(remote) = lease.remote_engine.as_ref() {
        let managed_locally = state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .route_engines
            .contains_key(&remote.engine_id);
        if managed_locally {
            let _ = stop_route_engine_by_id(&remote.engine_id, state, active_tx).await;
            return;
        }
        let launcher = SupervisorRouteEngineLauncher::for_socket(remote.supervisor_socket.clone());
        lease.cleanup_with_launcher(Some(&launcher)).await;
    } else {
        lease.cleanup().await;
    }
}

/// Async UDS client for controlling a running `WorkerSupervisor`.
pub struct WorkerSupervisorClient {
    stream: UnixStream,
}

impl WorkerSupervisorClient {
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, SupervisorError> {
        let stream = UnixStream::connect(socket_path.as_ref()).await?;
        Ok(Self { stream })
    }

    async fn call(
        &mut self,
        request: &SupervisorRequest,
    ) -> Result<SupervisorResponse, SupervisorError> {
        write_frame(&mut self.stream, request).await?;
        let response: SupervisorResponse = read_frame(&mut self.stream)
            .await?
            .ok_or_else(|| SupervisorError::Io(io::Error::from(io::ErrorKind::UnexpectedEof)))?;
        if let SupervisorResponse::Error { code, message } = response {
            if code == "draining" {
                return Err(SupervisorError::Draining);
            }
            return Err(SupervisorError::Remote { code, message });
        }
        Ok(response)
    }

    pub async fn spawn_transfer(
        &mut self,
        spec: TransferSpec,
    ) -> Result<SpawnResult, SupervisorError> {
        match self
            .call(&SupervisorRequest::SpawnTransfer(Box::new(spec)))
            .await?
        {
            SupervisorResponse::Spawned(result) => Ok(result),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected spawn response: {other:?}"
            ))),
        }
    }

    pub async fn status(&mut self) -> Result<SupervisorStatus, SupervisorError> {
        match self.call(&SupervisorRequest::Status).await? {
            SupervisorResponse::Status(status) => Ok(status),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected status response: {other:?}"
            ))),
        }
    }

    pub async fn begin_drain(&mut self) -> Result<(bool, usize), SupervisorError> {
        match self.call(&SupervisorRequest::BeginDrain).await? {
            SupervisorResponse::Draining {
                draining,
                active_transfers,
            } => Ok((draining, active_transfers)),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected drain response: {other:?}"
            ))),
        }
    }

    pub async fn cancel_drain(&mut self) -> Result<(bool, usize), SupervisorError> {
        match self.call(&SupervisorRequest::CancelDrain).await? {
            SupervisorResponse::Draining {
                draining,
                active_transfers,
            } => Ok((draining, active_transfers)),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected cancel_drain response: {other:?}"
            ))),
        }
    }

    pub async fn check_route_config(
        &mut self,
        spec: RouteEngineLaunchSpec,
    ) -> Result<(), SupervisorError> {
        match self
            .call(&SupervisorRequest::CheckRouteConfig(spec))
            .await?
        {
            SupervisorResponse::Ok => Ok(()),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected check_route_config response: {other:?}"
            ))),
        }
    }

    pub async fn spawn_route_engine(
        &mut self,
        spec: RouteEngineLaunchSpec,
    ) -> Result<SpawnedRouteEngine, SupervisorError> {
        match self
            .call(&SupervisorRequest::SpawnRouteEngine(spec))
            .await?
        {
            SupervisorResponse::RouteEngineSpawned(spawned) => Ok(spawned),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected spawn_route_engine response: {other:?}"
            ))),
        }
    }

    pub async fn stop_route_engine(&mut self, engine_id: &str) -> Result<(), SupervisorError> {
        match self
            .call(&SupervisorRequest::StopRouteEngine {
                engine_id: engine_id.to_owned(),
            })
            .await?
        {
            SupervisorResponse::Ok => Ok(()),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected stop_route_engine response: {other:?}"
            ))),
        }
    }

    pub async fn route_engine_alive(&mut self, engine_id: &str) -> Result<bool, SupervisorError> {
        match self
            .call(&SupervisorRequest::RouteEngineAlive {
                engine_id: engine_id.to_owned(),
            })
            .await?
        {
            SupervisorResponse::RouteEngineAlive { alive } => Ok(alive),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected route_engine_alive response: {other:?}"
            ))),
        }
    }

    pub async fn attach_job_route(
        &mut self,
        namespace: String,
        command_id: String,
        lease: DetachedRouteLease,
        transfer_ids: Vec<String>,
    ) -> Result<(), SupervisorError> {
        match self
            .call(&SupervisorRequest::AttachJobRoute {
                namespace,
                command_id,
                lease: Box::new(lease),
                transfer_ids,
            })
            .await?
        {
            SupervisorResponse::Ok => Ok(()),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected attach_job_route response: {other:?}"
            ))),
        }
    }

    pub async fn release_job_route_ref(
        &mut self,
        namespace: &str,
        command_id: &str,
        transfer_id: &str,
    ) -> Result<(), SupervisorError> {
        match self
            .call(&SupervisorRequest::ReleaseJobRouteRef {
                namespace: namespace.to_owned(),
                command_id: command_id.to_owned(),
                transfer_id: transfer_id.to_owned(),
            })
            .await?
        {
            SupervisorResponse::Ok => Ok(()),
            other => Err(SupervisorError::Invalid(format!(
                "unexpected release_job_route_ref response: {other:?}"
            ))),
        }
    }
}

/// Cross-process [`weft_route::RouteEngineLauncher`] backed by `WorkerSupervisor`.
///
/// Spawns proxy engines inside the supervisor's container PID & shared
/// `worker-net` network namespace (matching detached `TransferWorker` processes)
/// and tracks dynamically switched supervisor sockets for new launches while
/// always stopping/checking existing engines on their originating supervisor.
pub struct SupervisorRouteEngineLauncher {
    active_socket: Arc<RwLock<Option<PathBuf>>>,
}

impl SupervisorRouteEngineLauncher {
    pub fn new(active_socket: Arc<RwLock<Option<PathBuf>>>) -> Self {
        Self { active_socket }
    }

    pub fn for_socket(socket: PathBuf) -> Self {
        Self {
            active_socket: Arc::new(RwLock::new(Some(socket))),
        }
    }

    fn current_socket(&self) -> Result<PathBuf, RouteError> {
        self.active_socket
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or(RouteError::Unavailable)
    }
}

impl RouteEngineLauncher for SupervisorRouteEngineLauncher {
    fn check_config<'a>(
        &'a self,
        request: &'a LaunchEngineRequest,
        stop: &'a RouteCancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>> {
        Box::pin(async move {
            if stop.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            let sock = self.current_socket()?;
            let spec = RouteEngineLaunchSpec::from(request);
            let run = async {
                let mut client = WorkerSupervisorClient::connect(&sock)
                    .await
                    .map_err(|_| RouteError::Engine)?;
                client
                    .check_route_config(spec)
                    .await
                    .map_err(|_| RouteError::Engine)
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(RouteError::Cancelled),
                res = run => res,
            }
        })
    }

    fn start_engine<'a>(
        &'a self,
        request: &'a LaunchEngineRequest,
        stop: &'a RouteCancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<LaunchedEngine, RouteError>> + Send + 'a>> {
        Box::pin(async move {
            if stop.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            let sock = self.current_socket()?;
            let spec = RouteEngineLaunchSpec::from(request);
            let run = async {
                let mut client = WorkerSupervisorClient::connect(&sock)
                    .await
                    .map_err(|_| RouteError::Engine)?;
                let spawned = client
                    .spawn_route_engine(spec)
                    .await
                    .map_err(|_| RouteError::Engine)?;
                Ok(LaunchedEngine {
                    remote: RemoteRouteEngineHandle {
                        supervisor_socket: sock.clone(),
                        engine_id: spawned.engine_id,
                    },
                    engine_pid: spawned.engine_pid,
                    engine_pgid: spawned.engine_pgid,
                    process_start_id: spawned.process_start_id,
                })
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(RouteError::Cancelled),
                res = run => res,
            }
        })
    }

    fn is_exited<'a>(
        &'a self,
        handle: &'a RemoteRouteEngineHandle,
    ) -> Pin<Box<dyn Future<Output = Result<bool, RouteError>> + Send + 'a>> {
        Box::pin(async move {
            let mut client = WorkerSupervisorClient::connect(&handle.supervisor_socket)
                .await
                .map_err(|_| RouteError::Engine)?;
            let alive = client
                .route_engine_alive(&handle.engine_id)
                .await
                .map_err(|_| RouteError::Engine)?;
            Ok(!alive)
        })
    }

    fn stop_engine<'a>(
        &'a self,
        handle: &'a RemoteRouteEngineHandle,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>> {
        Box::pin(async move {
            match WorkerSupervisorClient::connect(&handle.supervisor_socket).await {
                Ok(mut client) => client
                    .stop_route_engine(&handle.engine_id)
                    .await
                    .map_err(|_| RouteError::Shutdown),
                Err(SupervisorError::Io(err))
                    if matches!(
                        err.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    // Supervisor process already exited; its children are gone too.
                    Ok(())
                }
                Err(_) => Err(RouteError::Shutdown),
            }
        })
    }

    fn start_stop(&self, handle: &RemoteRouteEngineHandle) {
        let socket = handle.supervisor_socket.clone();
        let engine_id = handle.engine_id.clone();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                if let Ok(mut client) = WorkerSupervisorClient::connect(&socket).await {
                    let _ = client.stop_route_engine(&engine_id).await;
                }
            });
        } else {
            std::thread::spawn(move || {
                if let Ok(mut stream) = StdUnixStream::connect(&socket) {
                    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                    let _ = write_frame_sync(
                        &mut stream,
                        &SupervisorRequest::StopRouteEngine { engine_id },
                    );
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rolling::{
        common::is_pid_alive,
        transfer::{TransferOperation, TransferPluginEndpoint},
    };
    use std::os::unix::fs::{PermissionsExt, symlink};
    use weft_route::{RouteEndpoint, RouteLease};

    fn make_spec(
        id: &str,
        data_root: &Path,
        cas_root: &Path,
        worker_binary: PathBuf,
    ) -> TransferSpec {
        TransferSpec {
            transfer_id: id.into(),
            namespace: "trove".into(),
            command_id: format!("cmd-{id}"),
            attempt: 1,
            claim_worker_id: "supervisor-test".into(),
            claim_token: Some("secret-claim-token".into()),
            plugin_id: "fixture.worker".into(),
            artifact: "v1".into(),
            executor: "builtin".into(),
            executor_binary: None,
            account_id: None,
            subscription_item_id: None,
            branch_id: None,
            policy_bridge_socket: None,
            policy_slots_dir: None,
            run_kind: "file".into(),
            data_root: data_root.to_path_buf(),
            cas_root: cas_root.to_path_buf(),
            capacity_ledger_dir: None,
            capacity_limit: 64,
            slot_count: 1,
            worker_binary,
            plugin: TransferPluginEndpoint::DevelopmentSocket {
                socket_path: data_root.join("unused.sock"),
            },
            operation: TransferOperation::Read {
                target_id: "t1".into(),
                display_name: None,
                version: "v1".into(),
                offset: 0,
                length: 0,
                expected_bytes: Some(16),
                context_b64: Some("c2VjcmV0".into()),
                target_metadata_json: None,
            },
            owner_epoch: 1,
            call_timeout_ms: 5_000,
            startup_timeout_ms: 2_000,
            shutdown_timeout_ms: 1_000,
            detach_session: false,
        }
    }

    fn create_route_gen_dir(root: &Path, name: &str, token: &str) -> (PathBuf, PathBuf) {
        let canonical_root = fs::canonicalize(root).unwrap();
        let dir = canonical_root.join(name);
        ensure_private_dir(&dir).unwrap();
        let canonical_dir = fs::canonicalize(&dir).unwrap();
        fs::write(canonical_dir.join("config.yaml"), b"mixed-port: 0\n").unwrap();
        let marker = GenerationMarker {
            marker_token: token.to_owned(),
            trusted_root: canonical_root.clone(),
            directory: canonical_dir.clone(),
        };
        fs::write(
            canonical_dir.join(GENERATION_MARKER_FILE),
            serde_json::to_vec(&marker).unwrap(),
        )
        .unwrap();
        (canonical_root, canonical_dir)
    }

    #[tokio::test]
    async fn supervisor_spawns_via_stdin_without_spec_file_drains_and_reaps_without_zombies() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let slots_dir = dir.path().join("slots");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&slots_dir).unwrap();

        let ready_fifo = dir.path().join("ready.fifo");
        let gate_fifo = dir.path().join("gate.fifo");
        nix::unistd::mkfifo(&ready_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
        nix::unistd::mkfifo(&gate_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();

        // Worker validates CLI `--transfer-id <id> --spec-stdin` AND reads piped stdin frame!
        let stdin_capture = dir.path().join("captured-stdin.bin");
        let worker_bin = dir.path().join("fake-transfer-worker");
        let script = format!(
            "#!/bin/sh\n\
             set -eu\n\
             [ \"$1\" = \"transfer-worker\" ] || exit 11\n\
             [ \"$2\" = \"--transfer-id\" ] || exit 12\n\
             [ \"$3\" = \"xfer-sup-1\" ] || exit 13\n\
             [ \"$4\" = \"--spec-stdin\" ] || exit 14\n\
             cat > '{}'\n\
             printf 'ready\\n' > '{}'\n\
             read _line < '{}'\n\
             exit 0\n",
            stdin_capture.display(),
            ready_fifo.display(),
            gate_fifo.display(),
        );
        fs::write(&worker_bin, script).unwrap();
        fs::set_permissions(&worker_bin, fs::Permissions::from_mode(0o700)).unwrap();

        let sock = slots_dir.join("worker-supervisor.sock");
        let (active_tx, mut active_rx) = watch::channel(0usize);
        let stop = CancellationToken::new();
        let sup_task = tokio::spawn({
            let sock = sock.clone();
            let data_root = data_root.clone();
            let cas_root = cas_root.clone();
            let stop = stop.clone();
            async move {
                WorkerSupervisor::serve_with_config(
                    &sock,
                    &data_root,
                    &cas_root,
                    WorkerSupervisorConfig::default(),
                    Some(active_tx),
                    stop,
                )
                .await
            }
        });

        let mut client = loop {
            match WorkerSupervisorClient::connect(&sock).await {
                Ok(c) => break c,
                Err(_) => tokio::task::yield_now().await,
            }
        };

        let st0 = client.status().await.unwrap();
        assert!(st0.healthy);
        assert_eq!(st0.active_transfers, 0);
        assert!(!st0.draining);

        // Verify symlinked binary and non-executable binary are rejected before spawn.
        let symlink_bin = dir.path().join("symlink-worker");
        symlink(&worker_bin, &symlink_bin).unwrap();
        let err = client
            .spawn_transfer(make_spec("bad-sym", &data_root, &cas_root, symlink_bin))
            .await
            .unwrap_err();
        assert!(
            matches!(err, SupervisorError::Remote { ref code, .. } if code == "invalid_binary")
        );

        let nonexec_bin = dir.path().join("nonexec-worker");
        fs::write(&nonexec_bin, b"#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&nonexec_bin, fs::Permissions::from_mode(0o600)).unwrap();
        let err = client
            .spawn_transfer(make_spec("bad-mode", &data_root, &cas_root, nonexec_bin))
            .await
            .unwrap_err();
        assert!(
            matches!(err, SupervisorError::Remote { ref code, .. } if code == "invalid_binary")
        );

        let ready_reader = tokio::task::spawn_blocking({
            let ready_fifo = ready_fifo.clone();
            move || fs::read_to_string(&ready_fifo).unwrap()
        });

        let spawned = client
            .spawn_transfer(make_spec(
                "xfer-sup-1",
                &data_root,
                &cas_root,
                worker_bin.clone(),
            ))
            .await
            .unwrap();
        assert_eq!(spawned.transfer_id, "xfer-sup-1");
        assert!(is_pid_alive(spawned.pid));
        assert_eq!(ready_reader.await.unwrap().trim(), "ready");

        // P0 #1: Verify ZERO `*.spec.json` files exist on disk AND stdin carried the full spec.
        let transfers_dir = data_root.join("transfers");
        for entry in fs::read_dir(&transfers_dir).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with(".spec.json"),
                "credential-bearing spec file must never exist on disk: {name}"
            );
        }
        let captured = fs::read(&stdin_capture).unwrap();
        let decoded =
            TransferSpec::read_from_reader(&mut std::io::Cursor::new(captured), "xfer-sup-1")
                .unwrap();
        assert_eq!(decoded.claim_token.as_deref(), Some("secret-claim-token"));

        let st1 = client.status().await.unwrap();
        assert_eq!(st1.active_transfers, 1);
        assert_eq!(st1.transfers.len(), 1);
        assert_eq!(st1.transfers[0].pid, spawned.pid);
        assert!(!st1.draining);

        let (draining, count) = client.begin_drain().await.unwrap();
        assert!(draining);
        assert_eq!(count, 1);

        let err = client
            .spawn_transfer(make_spec("xfer-sup-2", &data_root, &cas_root, worker_bin))
            .await
            .unwrap_err();
        assert!(err.is_draining(), "expected Draining error, got {err:?}");

        tokio::task::spawn_blocking(move || fs::write(&gate_fifo, b"go\n").unwrap())
            .await
            .unwrap();
        active_rx.wait_for(|&n| n == 0).await.unwrap();

        let st_final = client.status().await.unwrap();
        assert_eq!(st_final.active_transfers, 0);
        assert!(st_final.transfers.is_empty());
        assert!(st_final.draining);
        assert!(!is_pid_alive(spawned.pid));

        drop(client);
        stop.cancel();
        sup_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn supervisor_cancel_drain_restores_spawn_while_active_transfer_continues() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let slots_dir = dir.path().join("slots");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&slots_dir).unwrap();

        let make_gated_worker = |tag: &str| -> (PathBuf, PathBuf, PathBuf) {
            let ready_fifo = dir.path().join(format!("ready-{tag}.fifo"));
            let gate_fifo = dir.path().join(format!("gate-{tag}.fifo"));
            nix::unistd::mkfifo(&ready_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600))
                .unwrap();
            nix::unistd::mkfifo(&gate_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600))
                .unwrap();
            let bin = dir.path().join(format!("fake-worker-{tag}"));
            let script = format!(
                "#!/bin/sh\n\
                 set -eu\n\
                 cat > /dev/null\n\
                 printf 'ready-{tag}\\n' > '{}'\n\
                 read _line < '{}'\n\
                 exit 0\n",
                ready_fifo.display(),
                gate_fifo.display(),
            );
            fs::write(&bin, script).unwrap();
            fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
            (bin, ready_fifo, gate_fifo)
        };

        let (bin1, ready1, gate1) = make_gated_worker("w1");
        let (bin2, ready2, gate2) = make_gated_worker("w2");

        let sock = slots_dir.join("worker-supervisor.sock");
        let (active_tx, mut active_rx) = watch::channel(0usize);
        let stop = CancellationToken::new();
        let sup_task = tokio::spawn({
            let sock = sock.clone();
            let data_root = data_root.clone();
            let cas_root = cas_root.clone();
            let stop = stop.clone();
            async move {
                WorkerSupervisor::serve_with_config(
                    &sock,
                    &data_root,
                    &cas_root,
                    WorkerSupervisorConfig::default(),
                    Some(active_tx),
                    stop,
                )
                .await
            }
        });

        let mut client = loop {
            match WorkerSupervisorClient::connect(&sock).await {
                Ok(c) => break c,
                Err(_) => tokio::task::yield_now().await,
            }
        };

        let ready1_reader =
            tokio::task::spawn_blocking(move || fs::read_to_string(&ready1).unwrap());
        let w1 = client
            .spawn_transfer(make_spec("xfer-resume-1", &data_root, &cas_root, bin1))
            .await
            .unwrap();
        assert_eq!(ready1_reader.await.unwrap().trim(), "ready-w1");
        assert!(is_pid_alive(w1.pid));

        let (draining, active) = client.begin_drain().await.unwrap();
        assert!(draining);
        assert_eq!(active, 1);

        let err = client
            .spawn_transfer(make_spec(
                "xfer-resume-2",
                &data_root,
                &cas_root,
                bin2.clone(),
            ))
            .await
            .unwrap_err();
        assert!(err.is_draining(), "expected Draining error, got {err:?}");

        let (draining, active) = client.cancel_drain().await.unwrap();
        assert!(!draining);
        assert_eq!(active, 1);
        assert!(is_pid_alive(w1.pid));

        let st_mid = client.status().await.unwrap();
        assert!(!st_mid.draining);
        assert_eq!(st_mid.active_transfers, 1);

        let ready2_reader =
            tokio::task::spawn_blocking(move || fs::read_to_string(&ready2).unwrap());
        let w2 = client
            .spawn_transfer(make_spec("xfer-resume-2", &data_root, &cas_root, bin2))
            .await
            .unwrap();
        assert_eq!(ready2_reader.await.unwrap().trim(), "ready-w2");
        assert!(is_pid_alive(w1.pid));
        assert!(is_pid_alive(w2.pid));

        let st_both = client.status().await.unwrap();
        assert!(!st_both.draining);
        assert_eq!(st_both.active_transfers, 2);

        tokio::task::spawn_blocking(move || {
            fs::write(&gate1, b"go\n").unwrap();
            fs::write(&gate2, b"go\n").unwrap();
        })
        .await
        .unwrap();
        active_rx.wait_for(|&n| n == 0).await.unwrap();

        assert!(!is_pid_alive(w1.pid));
        assert!(!is_pid_alive(w2.pid));
        let st_done = client.status().await.unwrap();
        assert!(!st_done.draining);
        assert_eq!(st_done.active_transfers, 0);

        drop(client);
        stop.cancel();
        sup_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn supervisor_manages_route_engines_and_refcounted_multi_file_job_routes() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let slots_dir = dir.path().join("slots");
        let routes_root = data_root.join("routes");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&slots_dir).unwrap();
        ensure_private_dir(&routes_root).unwrap();

        // Fake proxy engine: exits 0 on `-t`, sleeps indefinitely otherwise.
        let fake_engine = dir.path().join("fake-mihomo");
        fs::write(
            &fake_engine,
            "#!/bin/sh\n\
             for arg in \"$@\"; do\n\
               if [ \"$arg\" = \"-t\" ]; then exit 0; fi\n\
             done\n\
             exec /bin/sleep 60\n",
        )
        .unwrap();
        fs::set_permissions(&fake_engine, fs::Permissions::from_mode(0o700)).unwrap();

        let make_worker = |tag: &str| -> (PathBuf, PathBuf, PathBuf) {
            let ready_fifo = dir.path().join(format!("r-{tag}.fifo"));
            let gate_fifo = dir.path().join(format!("g-{tag}.fifo"));
            nix::unistd::mkfifo(&ready_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600))
                .unwrap();
            nix::unistd::mkfifo(&gate_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600))
                .unwrap();
            let bin = dir.path().join(format!("worker-{tag}"));
            let script = format!(
                "#!/bin/sh\n\
                 set -eu\n\
                 cat > /dev/null\n\
                 printf 'ready\\n' > '{}'\n\
                 read _line < '{}'\n\
                 exit 0\n",
                ready_fifo.display(),
                gate_fifo.display(),
            );
            fs::write(&bin, script).unwrap();
            fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
            (bin, ready_fifo, gate_fifo)
        };
        let (w1_bin, ready1, gate1) = make_worker("rf1");
        let (w2_bin, ready2, gate2) = make_worker("rf2");

        let sock = slots_dir.join("worker-supervisor.sock");
        let (active_tx, mut active_rx) = watch::channel(0usize);
        let stop = CancellationToken::new();
        let sup_task = tokio::spawn({
            let sock = sock.clone();
            let data_root = data_root.clone();
            let cas_root = cas_root.clone();
            let stop = stop.clone();
            async move {
                WorkerSupervisor::serve_with_config(
                    &sock,
                    &data_root,
                    &cas_root,
                    WorkerSupervisorConfig::default(),
                    Some(active_tx),
                    stop,
                )
                .await
            }
        });

        let mut client = loop {
            match WorkerSupervisorClient::connect(&sock).await {
                Ok(c) => break c,
                Err(_) => tokio::task::yield_now().await,
            }
        };

        // 1) Launch a route engine through `SupervisorRouteEngineLauncher` (weft-route trait!).
        let launcher = SupervisorRouteEngineLauncher::for_socket(sock.clone());
        let token = "tok-route-engine-1";
        let (trusted_root, gen_dir) = create_route_gen_dir(&routes_root, "generation-1", token);
        let launch_req = LaunchEngineRequest {
            executable: fake_engine.clone(),
            directory: gen_dir.clone(),
            extra_socket_dir: None,
            trusted_root: trusted_root.clone(),
            marker_token: token.into(),
            validation_only: false,
        };
        let route_stop = RouteCancellationToken::new();
        launcher
            .check_config(&launch_req, &route_stop)
            .await
            .unwrap();
        let launched = launcher
            .start_engine(&launch_req, &route_stop)
            .await
            .unwrap();
        let engine_pid = launched.engine_pid.expect("engine pid");
        assert!(is_pid_alive(engine_pid));
        assert!(!launcher.is_exited(&launched.remote).await.unwrap());

        // Supervisor active count includes the managed route engine while draining!
        let st_engine = client.status().await.unwrap();
        assert_eq!(st_engine.active_route_engines, 1);
        assert!(st_engine.active_transfers >= 1);

        // 2) Spawn 2 workers for the same multi-file job and attach the shared route to BOTH.
        let r1 = tokio::task::spawn_blocking(move || fs::read_to_string(&ready1).unwrap());
        let r2 = tokio::task::spawn_blocking(move || fs::read_to_string(&ready2).unwrap());
        client
            .spawn_transfer(make_spec("xfer-multi-1", &data_root, &cas_root, w1_bin))
            .await
            .unwrap();
        client
            .spawn_transfer(make_spec("xfer-multi-2", &data_root, &cas_root, w2_bin))
            .await
            .unwrap();
        assert_eq!(r1.await.unwrap().trim(), "ready");
        assert_eq!(r2.await.unwrap().trim(), "ready");

        let detached_lease = DetachedRouteLease {
            lease: RouteLease {
                plugin_id: "fixture.worker".into(),
                request_id: "req-multi".into(),
                attempt: 1,
                lease_id: "lease-multi-1".into(),
                node_id: "node-1".into(),
                node_revision: "rev-1".into(),
                engine_generation: 1,
                endpoint: RouteEndpoint::Direct,
            },
            engine_pid: launched.engine_pid,
            engine_pgid: launched.engine_pgid,
            directory: Some(gen_dir.clone()),
            extra_socket_dir: None,
            trusted_root: Some(trusted_root),
            marker_token: Some(token.into()),
            process_start_id: launched.process_start_id,
            remote_engine: Some(launched.remote.clone()),
        };

        client
            .attach_job_route(
                "trove".into(),
                "cmd-multi".into(),
                detached_lease,
                vec!["xfer-multi-1".into(), "xfer-multi-2".into()],
            )
            .await
            .unwrap();

        // Enter drain mode while both workers and the shared route engine are live.
        let (draining, active) = client.begin_drain().await.unwrap();
        assert!(draining);
        assert!(active >= 3);

        // Worker 1 exits: shared proxy MUST stay alive for Worker 2!
        tokio::task::spawn_blocking(move || fs::write(&gate1, b"go\n").unwrap())
            .await
            .unwrap();
        active_rx
            .wait_for(|_| {
                true // wait below via status polling for worker 1 removal
            })
            .await
            .unwrap();
        loop {
            let st = client.status().await.unwrap();
            if st.transfers.len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            is_pid_alive(engine_pid),
            "shared proxy engine MUST stay alive after worker 1 exits while worker 2 is streaming"
        );
        assert!(!launcher.is_exited(&launched.remote).await.unwrap());
        assert!(gen_dir.exists());

        // Worker 2 exits: last ref drops -> supervisor automatically stops, reaps, and cleans up proxy!
        tokio::task::spawn_blocking(move || fs::write(&gate2, b"go\n").unwrap())
            .await
            .unwrap();
        active_rx.wait_for(|&n| n == 0).await.unwrap();

        assert!(
            !is_pid_alive(engine_pid),
            "proxy engine must be reaped once last worker exits"
        );
        assert!(launcher.is_exited(&launched.remote).await.unwrap());
        assert!(
            !gen_dir.exists(),
            "validated route generation directory must be cleaned up"
        );
        let st_done = client.status().await.unwrap();
        assert_eq!(st_done.active_transfers, 0);
        assert_eq!(st_done.active_route_engines, 0);

        drop(client);
        stop.cancel();
        sup_task.await.unwrap().unwrap();
    }
}
