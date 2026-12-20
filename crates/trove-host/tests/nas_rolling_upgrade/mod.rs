//! Shared harness, child process reaper, rollout CLI helpers, and deterministic
//! synthetic fixtures for the whole-host rolling-upgrade acceptance suite.

pub mod http_source;
pub mod probes;
pub mod provider;
pub mod test_continuous_upgrade;
pub mod test_fencing_matrix;
pub mod test_media_analyzer;
pub mod test_multi_item_proxy_service;
pub mod test_rotations_capacity;

use crate::{NasHost, RollingOptions, config};
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    io::{Read as _, Write as _},
    net::SocketAddr,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, ChildStdout, Command},
};
use trove_host::{
    nas_rollout::{Command as RolloutCmd, HostStatus, Output as RolloutOutput},
    rolling::TransferRegistry,
};
use weft_core::{files::FileStore, items::ItemSpaceKey};

pub const WAIT: Duration = Duration::from_secs(45);
pub const TOKEN: &str = "rolling-acceptance-private-token-0123456789abcdef";
pub const WORKSPACE_ID: &str = "rolling-acceptance";

pub fn uuid() -> String {
    uuid::Uuid::now_v7().to_string()
}

pub fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WORKSPACE_ID.into(),
    }
}

pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    !matches!(
        kill(Pid::from_raw(raw), None),
        Err(nix::errno::Errno::ESRCH)
    )
}

pub fn write_private(path: &Path, bytes: &[u8], mode: u32) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent dir");
    }
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("open private file");
    file.write_all(bytes).expect("write private file");
    drop(file);
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("chmod private file");
}

/// Owned child process handle that always terminates and reaps its child on `Drop`
/// so zero leaked processes can ever survive test failure or panic.
pub struct ManagedChild {
    label: String,
    child: Option<Child>,
    stdout: Option<BufReader<ChildStdout>>,
    pid: u32,
}

impl ManagedChild {
    pub fn spawn(label: impl Into<String>, mut cmd: Command) -> Self {
        let label = label.into();
        cmd.stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("failed to spawn {label}: {e}"));
        let pid = child.id().expect("spawned child PID");
        let stdout = child.stdout.take().map(BufReader::new);
        Self {
            label,
            child: Some(child),
            stdout,
            pid,
        }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Send SIGTERM without waiting so callers can concurrently verify active stream drain.
    pub fn send_sigterm(&self) {
        if let Ok(raw) = i32::try_from(self.pid) {
            let _ = kill(Pid::from_raw(raw), Signal::SIGTERM);
        }
    }

    /// Read stdout lines until a JSON object line is emitted (ignoring Rust test harness banner lines).
    pub async fn read_json_line(&mut self, timeout: Duration) -> Value {
        let reader = self
            .stdout
            .as_mut()
            .unwrap_or_else(|| panic!("{} stdout already consumed", self.label));
        let label = self.label.clone();
        tokio::time::timeout(timeout, async {
            loop {
                let mut line = String::new();
                let n = reader
                    .read_line(&mut line)
                    .await
                    .unwrap_or_else(|e| panic!("{label} stdout read error: {e}"));
                assert!(
                    n > 0,
                    "{label} exited before emitting expected JSON readiness line"
                );
                let trimmed = line.trim();
                if trimmed.starts_with('{')
                    && let Ok(val) = serde_json::from_str::<Value>(trimmed)
                {
                    return val;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{label} timed out waiting for JSON readiness line"))
    }

    /// Wait for the process to exit on its own (e.g. after `ingress-handoff` drain).
    pub async fn wait_exit(mut self, timeout: Duration) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("child handle");
        let label = self.label.clone();
        let status = tokio::time::timeout(timeout, child.wait())
            .await
            .unwrap_or_else(|_| panic!("{label} timed out waiting for clean exit"))
            .unwrap_or_else(|e| panic!("{label} wait failed: {e}"));
        assert!(
            !is_pid_alive(self.pid),
            "{label} pid {} still alive after wait()",
            self.pid
        );
        status
    }

    /// Send SIGTERM and await clean exit (status 0), falling back to SIGKILL if needed.
    pub async fn stop_graceful(self, timeout: Duration) {
        self.stop_graceful_inner(timeout, true).await;
    }

    /// Send SIGTERM and reap cleanly, allowing a non-zero exit when a test intentionally
    /// force-demoted the host with an unconfirmed hung paid external dispatch.
    pub async fn stop_graceful_allow_fault(self, timeout: Duration) {
        self.stop_graceful_inner(timeout, false).await;
    }

    async fn stop_graceful_inner(mut self, timeout: Duration, require_zero_exit: bool) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if let Ok(raw) = i32::try_from(self.pid) {
            let _ = kill(Pid::from_raw(raw), Signal::SIGTERM);
        }
        let status = match tokio::time::timeout(timeout, child.wait()).await {
            Ok(Ok(status)) => Some(status),
            _ => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                None
            }
        };
        assert!(
            !is_pid_alive(self.pid),
            "{} pid {} still alive after stop_graceful",
            self.label,
            self.pid
        );
        if require_zero_exit {
            assert!(
                status.is_some_and(|s| s.success()),
                "{} pid {} did not exit cleanly on stop_graceful: {:?}",
                self.label,
                self.pid,
                status
            );
        }
    }

    /// Immediately terminate with SIGKILL and reap via `wait()` (simulating crash).
    pub async fn kill_hard(mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let _ = child.kill().await;
        let _ = child.wait().await;
        assert!(
            !is_pid_alive(self.pid),
            "{} pid {} still alive after kill_hard",
            self.label,
            self.pid
        );
    }

    /// Immediately terminate this host process AND any direct child processes (such as
    /// host-resident plugins) with SIGKILL, simulating container OOMKill / `docker kill`
    /// without touching `WorkerSupervisor`'s detached `TransferWorker` sessions.
    pub async fn kill_hard_with_children(mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        let children = direct_child_pids(self.pid);
        let _ = child.kill().await;
        for cpid in &children {
            if let Ok(raw) = i32::try_from(*cpid) {
                let _ = kill(Pid::from_raw(raw), Signal::SIGKILL);
            }
        }
        let _ = child.wait().await;
        for cpid in &children {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while is_pid_alive(*cpid) && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        assert!(
            !is_pid_alive(self.pid),
            "{} pid {} still alive after kill_hard_with_children",
            self.label,
            self.pid
        );
    }
}

fn direct_child_pids(parent_pid: u32) -> Vec<u32> {
    let Ok(out) = std::process::Command::new("ps")
        .args(["-eo", "pid=,ppid="])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut children = Vec::new();
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let (Some(pid_s), Some(ppid_s)) = (parts.next(), parts.next()) else {
            continue;
        };
        if let (Ok(pid), Ok(ppid)) = (pid_s.parse::<u32>(), ppid_s.parse::<u32>())
            && ppid == parent_pid
            && pid > 1
        {
            children.push(pid);
        }
    }
    children
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if let Ok(raw) = i32::try_from(self.pid) {
                let _ = kill(Pid::from_raw(raw), Signal::SIGKILL);
            }
            let _ = child.start_kill();
            // Reap synchronously when possible so no zombie lingers on panic unwind.
            for _ in 0..50 {
                match child.try_wait() {
                    Ok(Some(_)) | Err(_) => break,
                    Ok(None) => std::thread::sleep(Duration::from_millis(5)),
                }
            }
        }
    }
}

/// Panic-safe guard that kills any stray detached `TransferWorker` processes recorded under
/// `<data_root>/transfers` if a test unwinds early.
pub struct TransferCleanupGuard {
    data_root: PathBuf,
}

impl TransferCleanupGuard {
    pub fn new(data_root: PathBuf) -> Self {
        Self { data_root }
    }
}

impl Drop for TransferCleanupGuard {
    fn drop(&mut self) {
        let dir = self.data_root.join("transfers");
        if let Ok(live) = TransferRegistry::scan_live(&dir) {
            for entry in live {
                if let Ok(raw) = i32::try_from(entry.worker_pid) {
                    // Kill the detached worker's entire process group (session) so its child
                    // SDK provider process is also terminated immediately on panic unwind.
                    let _ = kill(Pid::from_raw(-raw), Signal::SIGKILL);
                    let _ = kill(Pid::from_raw(raw), Signal::SIGKILL);
                }
            }
        }
    }
}

/// Provisioned isolated filesystem + PostgreSQL test environment.
/// NOTE: `_transfer_guard` MUST be declared before `_temp` so Rust drops it FIRST
/// (killing any stray detached `TransferWorker` sessions while `<data_root>/transfers`
/// still exists on disk).
pub struct IsolatedEnv {
    pub _transfer_guard: TransferCleanupGuard,
    _temp: tempfile::TempDir,
    pub root: PathBuf,
    pub data_root: PathBuf,
    pub slots_dir: PathBuf,
    pub analyzer_sockets_dir: PathBuf,
    pub client_sockets_dir: PathBuf,
    pub config_path: PathBuf,
    pub database_url: String,
    pub tls_cert_pem: Vec<u8>,
    pub tls_cert_string: String,
}

impl IsolatedEnv {
    pub async fn create(plugins_file: Option<PathBuf>, staging_bytes: u64) -> Self {
        let temp = tempfile::tempdir_in("/tmp").expect("create isolated tempdir");
        let root = temp.path().to_path_buf();
        let data_root = root.join("nas");
        let slots_dir = root.join("slots");
        let analyzer_sockets_dir = root.join("analyzer-sockets");
        let client_sockets_dir = root.join("client-sockets");
        fs::create_dir_all(&slots_dir).expect("create slots_dir");
        fs::create_dir_all(&analyzer_sockets_dir).expect("create analyzer_sockets_dir");
        fs::create_dir_all(&client_sockets_dir).expect("create client_sockets_dir");
        fs::set_permissions(&slots_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&analyzer_sockets_dir, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&client_sockets_dir, fs::Permissions::from_mode(0o700)).unwrap();

        let database_url_file = PathBuf::from(
            std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
                .expect("isolated TROVE_TEST_DATABASE_URL_FILE required"),
        );
        let database_url = fs::read_to_string(&database_url_file)
            .expect("read TROVE_TEST_DATABASE_URL_FILE")
            .trim()
            .to_owned();
        assert!(
            database_url.starts_with("postgres://postgres@127.0.0.1:")
                && database_url.contains("/quality_"),
            "refusing non-isolated database URL: {database_url}"
        );

        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()])
                .expect("generate self-signed TLS cert");
        let tls_cert_string = cert.pem();
        let tls_cert_pem = tls_cert_string.as_bytes().to_vec();
        let tls_cert_file = root.join("certificate.pem");
        let tls_key_file = root.join("key.pem");
        let token_file = root.join("token");
        write_private(&tls_cert_file, &tls_cert_pem, 0o600);
        write_private(&tls_key_file, signing_key.serialize_pem().as_bytes(), 0o600);
        write_private(&token_file, format!("{TOKEN}\n").as_bytes(), 0o400);

        let volume_id = uuid::Uuid::now_v7();
        fs::write(root.join(".trove-volume-id"), format!("{volume_id}\n"))
            .expect("write volume id");

        let config_path = root.join("nas-config.json");
        let mut cfg_json = json!({
            "workspace_id": WORKSPACE_ID,
            "health_listen": "127.0.0.1:0",
            "volume": { "id": volume_id },
            "data_root": data_root,
            "database_url_file": database_url_file,
            "listen": "127.0.0.1:0",
            "tls_cert_file": tls_cert_file,
            "tls_key_file": tls_key_file,
            "token_file": token_file,
            "staging_bytes": staging_bytes,
            "log_filter": "info",
            "routes": null,
        });
        if let Some(p) = plugins_file {
            cfg_json["plugins_file"] = json!(p);
        }
        write_private(
            &config_path,
            serde_json::to_string_pretty(&cfg_json).unwrap().as_bytes(),
            0o600,
        );

        // Initialize PG + CAS via the REAL `trove-nas init` binary!
        let init_out = Command::new(env!("CARGO_BIN_EXE_trove-nas"))
            .arg("--config")
            .arg(&config_path)
            .arg("init")
            .output()
            .await
            .expect("spawn trove-nas init");
        assert!(
            init_out.status.success(),
            "trove-nas init failed: {}",
            String::from_utf8_lossy(&init_out.stderr)
        );

        let guard = TransferCleanupGuard::new(data_root.clone());
        Self {
            _temp: temp,
            root,
            data_root,
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            config_path,
            database_url,
            tls_cert_pem,
            tls_cert_string,
            _transfer_guard: guard,
        }
    }

    pub fn slot_platform_socket(&self, slot: &str) -> PathBuf {
        self.slots_dir.join(slot).join("platform.sock")
    }

    pub fn worker_supervisor_socket(&self) -> PathBuf {
        self.slots_dir.join("worker-supervisor.sock")
    }

    /// Copy an executable into `<root>/builds/<name>/<basename>` (mode 0o500) to simulate
    /// distinct release builds on disk.
    pub fn stage_build_binary(&self, build_name: &str, src: &Path) -> PathBuf {
        let dir = self.root.join("builds").join(build_name);
        fs::create_dir_all(&dir).expect("create build dir");
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let file_name = src.file_name().expect("binary filename");
        let dst = dir.join(file_name);
        fs::copy(src, &dst).expect("copy build binary");
        fs::set_permissions(&dst, fs::Permissions::from_mode(0o500)).unwrap();
        dst
    }

    /// Spawn the REAL `trove-nas ingress` binary and wait for its bound endpoints JSON.
    pub async fn spawn_ingress(&self, initial_slot: &str) -> (ManagedChild, IngressEndpoints) {
        self.spawn_ingress_with_drain_grace(initial_slot, 5).await
    }

    /// Spawn the REAL `trove-nas ingress` binary with an explicit drain grace budget.
    pub async fn spawn_ingress_with_drain_grace(
        &self,
        initial_slot: &str,
        drain_grace_secs: u64,
    ) -> (ManagedChild, IngressEndpoints) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
        cmd.arg("--config")
            .arg(&self.config_path)
            .arg("ingress")
            .arg("--slots-dir")
            .arg(&self.slots_dir)
            .arg("--analyzer-sockets-dir")
            .arg(&self.analyzer_sockets_dir)
            .arg("--client-sockets-dir")
            .arg(&self.client_sockets_dir)
            .arg("--initial-slot")
            .arg(initial_slot)
            .arg("--drain-grace-secs")
            .arg(drain_grace_secs.to_string());
        let mut child = ManagedChild::spawn("trove-nas-ingress", cmd);
        let ready = child.read_json_line(WAIT).await;
        assert_eq!(ready["ingress"], json!(true));
        let endpoints = IngressEndpoints {
            listen: ready["listen"]
                .as_str()
                .expect("ingress listen")
                .parse()
                .expect("ingress listen addr"),
            platform_socket: PathBuf::from(
                ready["platform_socket"]
                    .as_str()
                    .expect("ingress platform_socket"),
            ),
            management_socket: PathBuf::from(
                ready["management_socket"]
                    .as_str()
                    .expect("ingress management_socket"),
            ),
            control_socket: PathBuf::from(
                ready["control_socket"]
                    .as_str()
                    .expect("ingress control_socket"),
            ),
        };
        (child, endpoints)
    }

    /// Spawn a candidate `trove-nas ingress --handoff-receive` process and wait until it
    /// binds `ingress-handoff.sock`.
    pub async fn spawn_ingress_handoff_receive(&self) -> (ManagedChild, PathBuf) {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
        cmd.arg("--config")
            .arg(&self.config_path)
            .arg("ingress")
            .arg("--slots-dir")
            .arg(&self.slots_dir)
            .arg("--analyzer-sockets-dir")
            .arg(&self.analyzer_sockets_dir)
            .arg("--client-sockets-dir")
            .arg(&self.client_sockets_dir)
            .arg("--handoff-receive")
            .arg("--drain-grace-secs")
            .arg("5");
        let mut child = ManagedChild::spawn("trove-nas-ingress-next", cmd);
        let ready = child.read_json_line(WAIT).await;
        assert_eq!(ready["handoff_receive"], json!(true));
        let handoff_sock = PathBuf::from(
            ready["handoff_socket"]
                .as_str()
                .expect("handoff_socket path"),
        );
        (child, handoff_sock)
    }

    /// Spawn the REAL `trove-nas worker-supervisor` binary and wait until its UDS accepts RPCs.
    pub async fn spawn_worker_supervisor(&self) -> ManagedChild {
        let sock = self.worker_supervisor_socket();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
        cmd.arg("--config")
            .arg(&self.config_path)
            .arg("worker-supervisor")
            .arg("--socket")
            .arg(&sock);
        let child = ManagedChild::spawn("trove-nas-worker-supervisor", cmd);
        tokio::time::timeout(WAIT, async {
            loop {
                if let Ok(mut client) =
                    trove_host::rolling::WorkerSupervisorClient::connect(&sock).await
                    && let Ok(st) = client.status().await
                    && st.healthy
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("worker-supervisor did not become healthy");
        child
    }

    /// Spawn a REAL separate rolling NAS host OS process (using the self-exec `rolling_host_proc`
    /// binary so `config.volume.test_reserve = Some(1)` enables full Management downloads on dev/CI disks).
    pub async fn spawn_test_rolling_host(
        &self,
        binary: &Path,
        slot: &str,
        standby: bool,
        build_digest: &str,
        supervisor_socket: Option<&Path>,
    ) -> (ManagedChild, Value) {
        self.spawn_test_rolling_host_with_drain_grace(
            binary,
            slot,
            standby,
            build_digest,
            supervisor_socket,
            5,
        )
        .await
    }

    pub async fn spawn_test_rolling_host_with_drain_grace(
        &self,
        binary: &Path,
        slot: &str,
        standby: bool,
        build_digest: &str,
        supervisor_socket: Option<&Path>,
        drain_grace_secs: u64,
    ) -> (ManagedChild, Value) {
        self.spawn_test_rolling_host_with_extra_env(
            binary,
            slot,
            standby,
            build_digest,
            supervisor_socket,
            drain_grace_secs,
            &[],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_test_rolling_host_with_extra_env(
        &self,
        binary: &Path,
        slot: &str,
        standby: bool,
        build_digest: &str,
        supervisor_socket: Option<&Path>,
        drain_grace_secs: u64,
        extra_env: &[(&str, &str)],
    ) -> (ManagedChild, Value) {
        let mut cmd = Command::new(binary);
        cmd.arg("--exact")
            .arg("rolling_host_proc")
            .arg("--ignored")
            .arg("--nocapture")
            .env("ROLLING_HOST_CONFIG", &self.config_path)
            .env("ROLLING_HOST_SLOT", slot)
            .env("ROLLING_HOST_STANDBY", if standby { "1" } else { "0" })
            .env("ROLLING_HOST_SLOTS_DIR", &self.slots_dir)
            .env("ROLLING_HOST_BUILD_DIGEST", build_digest)
            .env(
                "ROLLING_HOST_DRAIN_GRACE_SECS",
                drain_grace_secs.to_string(),
            )
            .env("TROVE_NAS_WORKER_BINARY", env!("CARGO_BIN_EXE_trove-nas"));
        if let Some(sup) = supervisor_socket {
            cmd.env("ROLLING_HOST_SUPERVISOR_SOCKET", sup);
        }
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        let mut child = ManagedChild::spawn(format!("rolling-host-{slot}"), cmd);
        let ready = child.read_json_line(WAIT).await;
        (child, ready)
    }

    /// Spawn the REAL `trove-nas run --slot ...` product executable directly!
    pub async fn spawn_real_trove_nas_host(
        &self,
        binary: &Path,
        slot: &str,
        standby: bool,
        build_digest: &str,
        supervisor_socket: Option<&Path>,
    ) -> (ManagedChild, Value) {
        self.spawn_real_trove_nas_host_with_drain_grace(
            binary,
            slot,
            standby,
            build_digest,
            supervisor_socket,
            5,
        )
        .await
    }

    /// Spawn the REAL `trove-nas run --slot ...` product executable with an explicit drain grace.
    pub async fn spawn_real_trove_nas_host_with_drain_grace(
        &self,
        binary: &Path,
        slot: &str,
        standby: bool,
        build_digest: &str,
        supervisor_socket: Option<&Path>,
        drain_grace_secs: u64,
    ) -> (ManagedChild, Value) {
        let mut cmd = Command::new(binary);
        cmd.arg("--config")
            .arg(&self.config_path)
            .arg("run")
            .arg("--slot")
            .arg(slot)
            .arg("--slots-dir")
            .arg(&self.slots_dir)
            .arg("--build-digest")
            .arg(build_digest)
            .arg("--drain-grace-secs")
            .arg(drain_grace_secs.to_string())
            .arg("--volume-reserve-bytes")
            .arg("1048576");
        if standby {
            cmd.arg("--standby");
        }
        if let Some(sup) = supervisor_socket {
            cmd.arg("--worker-supervisor-socket").arg(sup);
        }
        let mut child = ManagedChild::spawn(format!("trove-nas-{slot}"), cmd);
        let ready = child.read_json_line(WAIT).await;
        (child, ready)
    }

    /// Spawn a host process for a resolved [`BuildArtifact`] (real `trove-nas` or fallback test host).
    pub async fn spawn_build_host(
        &self,
        artifact: &BuildArtifact,
        slot: &str,
        standby: bool,
        build_digest_override: Option<&str>,
        supervisor_socket: Option<&Path>,
        drain_grace_secs: u64,
    ) -> (ManagedChild, Value) {
        let digest = build_digest_override.unwrap_or(&artifact.label);
        match artifact.kind {
            BuildKind::RealTroveNas => {
                self.spawn_real_trove_nas_host_with_drain_grace(
                    &artifact.path,
                    slot,
                    standby,
                    digest,
                    supervisor_socket,
                    drain_grace_secs,
                )
                .await
            }
            BuildKind::TestRollingHost => {
                self.spawn_test_rolling_host_with_drain_grace(
                    &artifact.path,
                    slot,
                    standby,
                    digest,
                    supervisor_socket,
                    drain_grace_secs,
                )
                .await
            }
        }
    }

    /// Execute the REAL `trove-nas --config ... rollout ...` CLI subcommand and assert success/failure.
    pub async fn rollout_cli(
        &self,
        socket: Option<&Path>,
        args: &[&str],
        expect_success: bool,
    ) -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
        cmd.arg("--config")
            .arg(&self.config_path)
            .arg("rollout")
            .arg("--slots-dir")
            .arg(&self.slots_dir);
        if let Some(sock) = socket {
            cmd.arg("--socket").arg(sock);
        }
        cmd.args(args);
        let started = std::time::Instant::now();
        let output = tokio::time::timeout(WAIT, cmd.output())
            .await
            .unwrap_or_else(|_| panic!("rollout CLI timed out: {args:?}"))
            .expect("spawn rollout CLI");
        let elapsed_ms = started.elapsed().as_millis();
        if output.status.success() != expect_success {
            let mut log_diag = String::new();
            if let Ok(entries) = fs::read_dir(self.data_root.join("logs")) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                        && let Ok(text) = fs::read_to_string(&path)
                    {
                        let lines: Vec<&str> = text.lines().collect();
                        if !lines.is_empty() {
                            log_diag.push_str(&format!("\n--- {} ---\n", path.display()));
                            for l in lines.iter().rev().take(20).rev() {
                                log_diag.push_str(l);
                                log_diag.push('\n');
                            }
                        }
                    }
                }
            }
            let status_diag = if let Some(sock) = socket {
                match RolloutCmd::HostStatus.execute(sock.to_path_buf()).await {
                    Ok(RolloutOutput::Host(st)) => format!("\nhost_status={st:?}"),
                    Ok(_) => "\nhost_status=unexpected_output".into(),
                    Err(err) => format!("\nhost_status_err={err:?}"),
                }
            } else {
                String::new()
            };
            panic!(
                "rollout {args:?} expected success={expect_success} (elapsed={elapsed_ms}ms), got exit={} stdout={} stderr={}{status_diag}{log_diag}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        if expect_success {
            serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
                panic!(
                    "invalid rollout JSON for {args:?}: {e} raw={}",
                    String::from_utf8_lossy(&output.stdout)
                )
            })
        } else {
            Value::Null
        }
    }

    /// Fast typed in-process ConnectRPC call against a host slot's `platform.sock`.
    pub async fn host_rpc(
        &self,
        slot: &str,
        cmd: RolloutCmd,
    ) -> Result<RolloutOutput, weft_core::ConnectError> {
        cmd.execute(self.slot_platform_socket(slot)).await
    }

    pub async fn host_status(&self, slot: &str) -> HostStatus {
        match self
            .host_rpc(slot, RolloutCmd::HostStatus)
            .await
            .expect("host-status RPC")
        {
            RolloutOutput::Host(st) => st,
            _ => panic!("unexpected host-status output variant"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildKind {
    RealTroveNas,
    TestRollingHost,
}

#[derive(Clone, Debug)]
pub struct BuildArtifact {
    pub path: PathBuf,
    pub kind: BuildKind,
    pub sha256_digest: String,
    pub label: String,
}

/// Compute the `"sha256:<64-hex>"` digest of a file on disk matching `HostStatus::binary_sha256`.
pub fn file_sha256_digest(path: &Path) -> String {
    let (_, sha_hex, _) = stream_file_hashes(path);
    format!("sha256:{sha_hex}")
}

/// Verify that two hosts are genuinely running distinct compiled executables based on
/// their unspoofable `binary_sha256` digests (ignoring overridable `--build-digest` labels).
pub fn verify_distinct_binary(host_a: &HostStatus, host_b: &HostStatus) -> Result<(), String> {
    for (name, st) in [("host_a", host_a), ("host_b", host_b)] {
        if !st.binary_sha256.starts_with("sha256:") || st.binary_sha256.len() != 7 + 64 {
            return Err(format!(
                "{name} has invalid binary_sha256 digest: {:?}",
                st.binary_sha256
            ));
        }
    }
    if host_a.binary_sha256 == host_b.binary_sha256 {
        return Err(format!(
            "hosts share identical binary_sha256 {} despite labels {:?} vs {:?}",
            host_a.binary_sha256, host_a.build_digest, host_b.build_digest
        ));
    }
    Ok(())
}

/// Resolve two genuinely distinct compiled executables for Build A and Build B.
///
/// When `TROVE_ROLLING_BUILD_A_BIN` and `TROVE_ROLLING_BUILD_B_BIN` are provided (e.g.
/// via `rollout_check.py`), both builds are real `trove-nas` executables compiled with
/// distinct `TROVE_NAS_BUILD_VARIANT` values. In standalone `cargo test`, falls back to
/// real `CARGO_BIN_EXE_trove-nas` for Build A and the distinct compiled contract binary
/// (`rolling_host_proc`) for Build B so `binary_sha256` is always strictly distinct.
pub fn resolve_two_distinct_builds(env: &IsolatedEnv) -> (BuildArtifact, BuildArtifact, bool) {
    let env_a = std::env::var_os("TROVE_ROLLING_BUILD_A_BIN")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let env_b = std::env::var_os("TROVE_ROLLING_BUILD_B_BIN")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);

    if let (Some(path_a), Some(path_b)) = (env_a, env_b) {
        let sha_a = file_sha256_digest(&path_a);
        let sha_b = file_sha256_digest(&path_b);
        assert_ne!(
            sha_a, sha_b,
            "TROVE_ROLLING_BUILD_A_BIN and TROVE_ROLLING_BUILD_B_BIN must have distinct SHA-256 digests"
        );
        return (
            BuildArtifact {
                path: path_a,
                kind: BuildKind::RealTroveNas,
                sha256_digest: sha_a,
                label: "sha256:build-a-trove-nas-1111111111111111".into(),
            },
            BuildArtifact {
                path: path_b,
                kind: BuildKind::RealTroveNas,
                sha256_digest: sha_b,
                label: "sha256:build-b-trove-nas-2222222222222222".into(),
            },
            true,
        );
    }

    let nas_bin = PathBuf::from(env!("CARGO_BIN_EXE_trove-nas"));
    let test_exe = std::env::current_exe().expect("current test binary");
    let build_a_path = env.stage_build_binary("build-a-trove-nas", &nas_bin);
    let build_b_path = env.stage_build_binary("build-b-test-host", &test_exe);
    let sha_a = file_sha256_digest(&build_a_path);
    let sha_b = file_sha256_digest(&build_b_path);
    assert_ne!(
        sha_a, sha_b,
        "fallback build-a (trove-nas) and build-b (contract binary) must have distinct SHA-256 digests"
    );
    (
        BuildArtifact {
            path: build_a_path,
            kind: BuildKind::RealTroveNas,
            sha256_digest: sha_a,
            label: "sha256:build-a-trove-nas-1111111111111111".into(),
        },
        BuildArtifact {
            path: build_b_path,
            kind: BuildKind::TestRollingHost,
            sha256_digest: sha_b,
            label: "sha256:build-b-test-host-2222222222222222".into(),
        },
        false,
    )
}

#[derive(Clone, Debug)]
pub struct IngressEndpoints {
    pub listen: SocketAddr,
    pub platform_socket: PathBuf,
    pub management_socket: PathBuf,
    pub control_socket: PathBuf,
}

/// Entrypoint for the self-exec `rolling_host_proc` subprocess.
pub async fn run_rolling_host_process() {
    let config_path = PathBuf::from(
        std::env::var_os("ROLLING_HOST_CONFIG").expect("ROLLING_HOST_CONFIG required"),
    );
    let slot = std::env::var("ROLLING_HOST_SLOT").expect("ROLLING_HOST_SLOT required");
    let standby = std::env::var("ROLLING_HOST_STANDBY").as_deref() == Ok("1");
    let slots_dir = PathBuf::from(
        std::env::var_os("ROLLING_HOST_SLOTS_DIR").expect("ROLLING_HOST_SLOTS_DIR required"),
    );
    let build_digest = std::env::var("ROLLING_HOST_BUILD_DIGEST").ok();
    let worker_supervisor_socket = std::env::var_os("ROLLING_HOST_SUPERVISOR_SOCKET")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let drain_grace_secs: u64 = std::env::var("ROLLING_HOST_DRAIN_GRACE_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);

    let mut cfg = config::Config::read(&config_path).expect("read rolling host config");
    cfg.volume.test_reserve = Some(1);
    let mut signals = weft_host::Signals::install().expect("install rolling host signals");

    let options = RollingOptions {
        slot,
        standby,
        slots_dir,
        build_digest,
        worker_supervisor_socket,
        drain_grace: Duration::from_secs(drain_grace_secs.max(1)),
        shared_capacity_limit: None,
        volume_reserve_bytes: None,
    };

    let host = NasHost::open_rolling(cfg, options, None, None)
        .await
        .unwrap_or_else(|err| panic!("open rolling NAS host: {err:?}"));
    host.management()
        .routes()
        .await
        .expect("initial routes query");
    let endpoints = host.endpoints().expect("rolling host endpoints");
    let ready = json!({
        "management_socket": endpoints.management_socket,
        "platform_socket": endpoints.platform_socket,
        "backend_http_socket": endpoints.backend_http_socket,
        "slot": endpoints.slot,
        "health": endpoints.health,
        "pid": std::process::id(),
    });
    println!("{ready}");
    let _ = std::io::stdout().flush();

    tokio::select! {
        stopped = host.wait_stopped() => {
            stopped.unwrap_or_else(|err| panic!("rolling host stopped with error: {err:?}"));
        }
        _ = signals.wait() => {}
    }
    host.close().await.unwrap_or_else(|err| {
        let mut chain = vec![err.to_string()];
        let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(&err);
        while let Some(src) = cur {
            chain.push(format!("{src} ({src:?})"));
            cur = src.source();
        }
        panic!("rolling host close cleanly: {}", chain.join(" -> "));
    });
}

/// Assert that ZERO `*.spec.json` credential-bearing transfer spec files exist anywhere
/// under `data_root` (P0 #1: specs are streamed exclusively over stdin pipe, never persisted).
pub fn assert_no_spec_json_files(data_root: &Path) {
    let mut stack = vec![data_root.to_path_buf()];
    let mut found = Vec::new();
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Some(name) = path.file_name().and_then(|n| n.to_str())
                && name.ends_with(".spec.json")
            {
                found.push(path);
            }
        }
    }
    assert!(
        found.is_empty(),
        "P0 #1 violation: credential-bearing .spec.json files must NEVER exist on disk under {}: {found:?}",
        data_root.display()
    );
}

/// Assert that a live detached `TransferWorker` process was launched with
/// `--transfer-id <id> --spec-stdin` and NEVER `--spec-file` (P0 #1).
pub fn assert_worker_uses_spec_stdin(pid: u32, expected_transfer_id: &str) {
    let out = std::process::Command::new("ps")
        .args(["-ww", "-o", "command=", "-p", &pid.to_string()])
        .output()
        .expect("inspect transfer worker command line via ps");
    assert!(
        out.status.success(),
        "ps failed for live worker pid {pid}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cmdline = String::from_utf8_lossy(&out.stdout);
    assert!(
        cmdline.contains("--spec-stdin") && cmdline.contains(expected_transfer_id),
        "P0 #1 violation: live worker pid {pid} must use `--transfer-id {expected_transfer_id} --spec-stdin`, got: {cmdline}"
    );
    assert!(
        !cmdline.contains("--spec-file"),
        "P0 #1 violation: live worker pid {pid} must NOT use deprecated `--spec-file`, got: {cmdline}"
    );
}

/// Compute streaming SHA-256 and BLAKE3 of a file on disk without buffering the file in RAM.
pub fn stream_file_hashes(path: &Path) -> (u64, String, String) {
    let mut file = fs::File::open(path).expect("open CAS object for hashing");
    let mut buf = vec![0u8; 256 * 1024];
    let mut sha = Sha256::new();
    let mut b3 = blake3::Hasher::new();
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf).expect("read CAS object");
        if n == 0 {
            break;
        }
        sha.update(&buf[..n]);
        b3.update(&buf[..n]);
        total += n as u64;
    }
    (
        total,
        http_source::hex_lower(&sha.finalize()),
        b3.finalize().to_hex().to_string(),
    )
}

/// Generate a valid uncompressed 24-bit textured BMP pair (original + horizontally flipped mirror)
/// and import both into `cas_root` via `FileStore::import_file`, returning `((hash_a, size_a), (hash_b, size_b))`.
pub fn write_bmp_cas_pair(
    tmp: &Path,
    cas_root: &Path,
    name: &str,
    seed: usize,
) -> ((String, u64), (String, u64)) {
    let w = 256usize;
    let h = 192usize;
    let luma = make_textured_scene_luma(w, h, seed);
    let variant = perturb_luma_near_duplicate(&luma);

    let path_a = tmp.join(format!("{name}_a.bmp"));
    let path_b = tmp.join(format!("{name}_b_var.bmp"));
    fs::write(&path_a, encode_rgb24_bmp(w, h, &luma)).expect("write bmp a");
    fs::write(&path_b, encode_rgb24_bmp(w, h, &variant)).expect("write bmp b");

    let store = FileStore::open(cas_root).expect("open FileStore for BMP import");
    let m_a = store.import_file(&path_a).expect("import bmp a into CAS");
    let m_b = store.import_file(&path_b).expect("import bmp b into CAS");
    ((m_a.hash, m_a.size), (m_b.hash, m_b.size))
}

fn make_textured_scene_luma(w: usize, h: usize, seed: usize) -> Vec<u8> {
    // 8x6 macro-blocks (32x32 px each) filled via deterministic splitmix64 per seed so
    // every scene has high PDQ low-frequency DCT quality (~100) and orthogonal ~128-bit
    // Hamming distance from all other seeds, while horizontal flip matches dihedrally.
    let mut out = vec![0u8; w * h];
    let s = (seed as u64)
        .wrapping_add(1)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15);
    for y in 0..h {
        let by = (y / 24) as u64;
        for x in 0..w {
            let bx = (x / 32) as u64;
            let mut z =
                s ^ bx.wrapping_mul(0xbf58_476d_1ce4_e5b9) ^ by.wrapping_mul(0x94d0_49bb_1331_11eb);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            let coarse = (z & 0xff) as i32;
            let fine = (((x % 32) as i32 - 16).abs() + ((y % 24) as i32 - 12).abs()) * 2;
            out[y * w + x] = (coarse / 2 + fine + 32).clamp(0, 255) as u8;
        }
    }
    out
}

fn perturb_luma_near_duplicate(src: &[u8]) -> Vec<u8> {
    src.iter()
        .enumerate()
        .map(|(i, &v)| if i % 2 == 0 { v.saturating_add(3) } else { v })
        .collect()
}

fn encode_rgb24_bmp(w: usize, h: usize, luma: &[u8]) -> Vec<u8> {
    let row_stride = (w * 3).div_ceil(4) * 4;
    let pixel_bytes = row_stride * h;
    let file_size = 54 + pixel_bytes;
    let mut out = Vec::with_capacity(file_size);

    // BITMAPFILEHEADER (14 bytes)
    out.extend_from_slice(b"BM");
    out.extend_from_slice(&(file_size as u32).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&54u32.to_le_bytes());

    // BITMAPINFOHEADER (40 bytes)
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(&(w as i32).to_le_bytes());
    out.extend_from_slice(&(h as i32).to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&24u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&(pixel_bytes as u32).to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&2835i32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());

    // Bottom-up BGR rows
    let pad = row_stride - w * 3;
    for y in (0..h).rev() {
        for x in 0..w {
            let v = luma[y * w + x];
            out.push(v);
            out.push(v);
            out.push(v);
        }
        out.resize(out.len() + pad, 0);
    }
    out
}

/// Idempotently initialize Catalog v4 schema, retrying `Aborted` if the host's
/// background subscription discovery loop is concurrently installing the identical
/// initial schema commands on first startup.
pub async fn ensure_catalog_initialized(library: &trove_core::library::Library) {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match library.catalog().initialize().await {
            Ok(_) => return,
            Err(err)
                if err.code == connectrpc::ErrorCode::Aborted
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!("initialize catalog: {err:?}"),
        }
    }
}
