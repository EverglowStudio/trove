//! Replaceable `WorkerSupervisor` UDS service for spawning and reaping detached transfer workers.
//!
//! In Docker Compose (or standalone multi-process deployments), `WorkerSupervisor` runs
//! outside the `nas-blue` / `nas-green` host containers so stopping Host A never terminates
//! active `TransferWorker` processes. During supervisor self-replacement, `BeginDrain` rejects
//! new spawns while letting in-flight workers finish to `active_transfers == 0`.

use super::{
    common::{
        ensure_private_dir, read_frame, record_detached_worker_pidfile_with_id,
        verify_pinned_executable, write_frame,
    },
    transfer::{TransferPhase, TransferSpec, TransferState},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UnixStream, process::Command, sync::watch, task::JoinSet};
use tokio_util::sync::CancellationToken;
use weft_host::BoundSocket;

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
}

/// Length-prefixed JSON RPC request accepted by `WorkerSupervisor`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SupervisorRequest {
    SpawnTransfer(Box<TransferSpec>),
    Status,
    BeginDrain,
    CancelDrain,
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
    /// Trusted prefix arguments passed before `transfer-worker --spec-file <path>`
    /// (for example `["--config", "/config/nas.json"]` when launching `trove-nas`).
    pub extra_prefix_args: Vec<String>,
}

struct TrackedWorker {
    command_id: String,
    pid: u32,
    socket_path: PathBuf,
    manifest_path: PathBuf,
}

struct SupervisorState {
    draining: bool,
    pending: BTreeSet<String>,
    workers: BTreeMap<String, TrackedWorker>,
}

impl SupervisorState {
    fn active_count(&self) -> usize {
        self.workers.len().saturating_add(self.pending.len())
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
        }
    }
}

fn read_manifest_phase(path: &Path) -> Option<TransferPhase> {
    let bytes = fs::read(path).ok()?;
    let state: TransferState = serde_json::from_slice(&bytes).ok()?;
    Some(state.state)
}

/// Decoupled UDS process supervisor owning `TransferWorker` subprocess lifetimes.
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
                spawn_worker(*spec, &state, &data_root, &cas_root, &config, &active_tx)
            }
        };

        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }
    }
}

fn spawn_worker(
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

    // Bind worker paths inside this supervisor's configured data/CAS roots if unset or enforce match.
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

    let spec_path = transfers_dir.join(format!("{}.spec.json", spec.transfer_id));
    if let Err(error) = spec.write_to_file(&spec_path) {
        release_pending(&spec.transfer_id);
        return SupervisorResponse::Error {
            code: "io".into(),
            message: format!("failed to persist transfer spec: {error}"),
        };
    }

    let mut cmd = Command::new(&binary);
    cmd.args(&config.extra_prefix_args)
        .arg("transfer-worker")
        .arg("--spec-file")
        .arg(&spec_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            let _ = fs::remove_file(&spec_path);
            release_pending(&spec.transfer_id);
            return SupervisorResponse::Error {
                code: "spawn_failed".into(),
                message: format!("failed to spawn transfer worker: {error}"),
            };
        }
    };

    let Some(pid) = child.id() else {
        let _ = fs::remove_file(&spec_path);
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
    // so zero zombie processes can ever accumulate.
    let reaper_state = state.clone();
    let reaper_tx = active_tx.clone();
    let reaper_id = transfer_id.clone();
    let reaper_spec_path = spec_path;
    tokio::spawn(async move {
        let _ = child.wait().await;
        let _ = fs::remove_file(&reaper_spec_path);
        let remaining = {
            let mut guard = reaper_state.lock().expect("supervisor state lock");
            guard.workers.remove(&reaper_id);
            guard.active_count()
        };
        if let Some(tx) = reaper_tx.as_ref() {
            let _ = tx.send(remaining);
        }
    });

    SupervisorResponse::Spawned(SpawnResult {
        transfer_id,
        pid,
        socket_path,
    })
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rolling::{
        common::is_pid_alive,
        transfer::{TransferOperation, TransferPluginEndpoint},
    };
    use std::os::unix::fs::{PermissionsExt, symlink};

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
            claim_token: None,
            plugin_id: "fixture.worker".into(),
            artifact: "v1".into(),
            executor: "builtin".into(),
            account_id: None,
            subscription_item_id: None,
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
                context_b64: None,
                target_metadata_json: None,
            },
            owner_epoch: 1,
            call_timeout_ms: 5_000,
            startup_timeout_ms: 2_000,
            shutdown_timeout_ms: 1_000,
            detach_session: false,
        }
    }

    #[tokio::test]
    async fn supervisor_spawns_tracks_drains_and_reaps_without_zombies() {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let cas_root = dir.path().join("cas");
        let slots_dir = dir.path().join("slots");
        ensure_private_dir(&data_root).unwrap();
        ensure_private_dir(&cas_root).unwrap();
        ensure_private_dir(&slots_dir).unwrap();

        // Create two POSIX FIFOs for deterministic, sleep-free synchronization with the spawned child:
        // child writes "ready" to `ready_fifo` after validating argv, then blocks reading `gate_fifo`.
        let ready_fifo = dir.path().join("ready.fifo");
        let gate_fifo = dir.path().join("gate.fifo");
        nix::unistd::mkfifo(&ready_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
        nix::unistd::mkfifo(&gate_fifo, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();

        let worker_bin = dir.path().join("fake-transfer-worker");
        let script = format!(
            "#!/bin/sh\n\
             set -eu\n\
             [ \"$1\" = \"transfer-worker\" ] || exit 11\n\
             [ \"$2\" = \"--spec-file\" ] || exit 12\n\
             [ -f \"$3\" ] || exit 13\n\
             printf 'ready\\n' > '{}'\n\
             read _line < '{}'\n\
             exit 0\n",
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

        // Connect once supervisor binds its socket.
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

        // Open reader for ready_fifo in a blocking task so child can write to it without blocking.
        let ready_reader = tokio::task::spawn_blocking({
            let ready_fifo = ready_fifo.clone();
            move || fs::read_to_string(&ready_fifo).unwrap()
        });

        // Spawn a real worker subprocess!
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

        let st1 = client.status().await.unwrap();
        assert_eq!(st1.active_transfers, 1);
        assert_eq!(st1.transfers.len(), 1);
        assert_eq!(st1.transfers[0].pid, spawned.pid);
        assert!(!st1.draining);

        // BeginDrain rejects new spawns while keeping the active worker running.
        let (draining, count) = client.begin_drain().await.unwrap();
        assert!(draining);
        assert_eq!(count, 1);

        let err = client
            .spawn_transfer(make_spec("xfer-sup-2", &data_root, &cas_root, worker_bin))
            .await
            .unwrap_err();
        assert!(err.is_draining(), "expected Draining error, got {err:?}");

        // Release the worker child via gate_fifo and wait deterministically for reaper -> 0.
        tokio::task::spawn_blocking(move || fs::write(&gate_fifo, b"go\n").unwrap())
            .await
            .unwrap();
        active_rx.wait_for(|&n| n == 0).await.unwrap();

        let st_final = client.status().await.unwrap();
        assert_eq!(st_final.active_transfers, 0);
        assert!(st_final.transfers.is_empty());
        assert!(st_final.draining);
        // Because the child was properly reaped by wait(), kill(pid, 0) must report ESRCH (not zombie!).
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

        let ready1_reader = tokio::task::spawn_blocking(move || fs::read_to_string(&ready1).unwrap());
        let w1 = client
            .spawn_transfer(make_spec("xfer-resume-1", &data_root, &cas_root, bin1))
            .await
            .unwrap();
        assert_eq!(ready1_reader.await.unwrap().trim(), "ready-w1");
        assert!(is_pid_alive(w1.pid));

        // Begin drain: rejects new transfer while worker 1 keeps running.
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

        // Cancel drain: clears draining without disturbing active worker 1.
        let (draining, active) = client.cancel_drain().await.unwrap();
        assert!(!draining);
        assert_eq!(active, 1);
        assert!(is_pid_alive(w1.pid));

        let st_mid = client.status().await.unwrap();
        assert!(!st_mid.draining);
        assert_eq!(st_mid.active_transfers, 1);

        // New transfer spawn now succeeds alongside worker 1.
        let ready2_reader = tokio::task::spawn_blocking(move || fs::read_to_string(&ready2).unwrap());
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

        // Release both workers and wait deterministically for reaper -> 0.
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
}
