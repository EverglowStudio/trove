#![cfg(all(unix, not(target_os = "ios")))]
//! Real daemon/SDK startup contracts; no provider jobs or external services.
use std::{
    collections::BTreeMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    process::{Child, ChildStdout, Command},
};
use trove_management::{api::Empty, rpc};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, DiscoverResponse, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, ResolveRequest, ResolveResponse, Server,
};

const WAIT: Duration = Duration::from_secs(30);
const ARTIFACT: &str = "startup-fixture-v1";
const FIRST: &str = "startup-first";

struct SdkFixture(String);
impl Plugin for SdkFixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            plugin_id: self.0.clone(),
            artifact: ARTIFACT.into(),
            protocol_version: PROTOCOL_VERSION,
            capabilities: vec!["resolve".into()],
            ..Default::default()
        }
    }
    async fn resolve(&self, _: Call, _: ResolveRequest) -> Result<ResolveResponse, ConnectError> {
        Err(ConnectError::unimplemented("startup contract has no jobs"))
    }
    async fn discover(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        Err(ConnectError::unimplemented("startup contract has no jobs"))
    }
    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("startup contract has no jobs"))
    }
}

#[tokio::test]
#[ignore = "actual SDK fixture subprocess entrypoint"]
async fn startup_sdk_fixture() {
    let id = std::env::var("TROVE_STARTUP_FIXTURE_ID").unwrap();
    let socket = PathBuf::from(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap());
    let closed = PathBuf::from(std::env::var_os("TROVE_STARTUP_CLOSED_DIR").unwrap())
        .join(format!("{}.closed", std::process::id()));
    let listener = UnixListener::bind(&socket).unwrap();
    let server = Server::new(SdkFixture(id)).unwrap();
    let mut witness = UnixStream::connect(std::env::var_os("TROVE_STARTUP_WITNESS").unwrap())
        .await
        .unwrap();
    let ready = serde_json::json!({"pid": std::process::id(), "socket": socket});
    witness
        .write_all(format!("{ready}\n").as_bytes())
        .await
        .unwrap();
    server
        .serve(listener, CancellationToken::new())
        .await
        .unwrap();
    // Only the SDK's completed shutdown writes this marker. Kill/drop cannot.
    std::fs::write(closed, b"SDK serve closed\n").unwrap();
    drop(witness);
}

struct Fixture {
    entry: serde_json::Value,
    witness: UnixListener,
    closed_directory: PathBuf,
}
struct Observed {
    stream: BufReader<UnixStream>,
    pid: u32,
    socket: PathBuf,
}
impl Fixture {
    fn new(directory: &Path, executable: &Path, id: &str, artifact: &str) -> Self {
        let path = directory.join(format!("{id}.sock"));
        let witness = UnixListener::bind(&path).unwrap();
        let env = BTreeMap::from([
            ("TROVE_STARTUP_FIXTURE_ID", id.to_owned()),
            ("TROVE_STARTUP_WITNESS", path.to_str().unwrap().to_owned()),
            (
                "TROVE_STARTUP_CLOSED_DIR",
                directory.to_str().unwrap().to_owned(),
            ),
        ]);
        Self {
            entry: serde_json::json!({
                "plugin_id": id, "artifact": artifact, "executable": executable,
                "env": env, "browser_credentials": null,
            }),
            witness,
            closed_directory: directory.to_owned(),
        }
    }
    async fn observe(&self) -> Observed {
        let (stream, _) = tokio::time::timeout(WAIT, self.witness.accept())
            .await
            .unwrap()
            .unwrap();
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        assert!(
            tokio::time::timeout(WAIT, stream.read_line(&mut line))
                .await
                .unwrap()
                .unwrap()
                > 0
        );
        let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
        Observed {
            stream,
            pid: u32::try_from(ready["pid"].as_u64().unwrap()).unwrap(),
            socket: PathBuf::from(ready["socket"].as_str().unwrap()),
        }
    }
    async fn assert_stopped(&self, mut observed: Observed, graceful: bool) {
        let mut tail = Vec::new();
        tokio::time::timeout(WAIT, observed.stream.read_to_end(&mut tail))
            .await
            .unwrap()
            .unwrap();
        assert!(tail.is_empty(), "fixture witness must reach EOF");
        if graceful {
            assert_eq!(
                std::fs::read(
                    self.closed_directory
                        .join(format!("{}.closed", observed.pid))
                )
                .unwrap(),
                b"SDK serve closed\n",
            );
        }
        assert!(
            !observed.socket.exists(),
            "Host must remove its owned socket directory"
        );
        let alive = tokio::time::timeout(
            WAIT,
            Command::new("kill")
                .arg("-0")
                .arg(observed.pid.to_string())
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !alive.status.success(),
            "fixture process must have exited and been reaped"
        );
    }
}

fn launcher(directory: &Path) -> PathBuf {
    let executable = std::env::current_exe().unwrap();
    let quoted = executable.to_str().unwrap().replace('\'', "'\\''");
    let path = directory.join("startup-provider");
    // Manifest intentionally has no args. Exec preserves the SDK child's PID;
    // the existing placement fixture uses this same libtest subprocess entry.
    std::fs::write(
        &path,
        format!("#!/bin/sh\nexec '{quoted}' --exact startup_sdk_fixture --ignored --nocapture\n"),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}
fn manifest(directory: &Path, name: &str, fixtures: &[&Fixture]) -> PathBuf {
    let path = directory.join(name);
    let entries: Vec<_> = fixtures.iter().map(|fixture| &fixture.entry).collect();
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({"plugins": entries})).unwrap(),
    )
    .unwrap();
    path
}
fn daemon(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_trove-daemon"));
    command
        .arg("--data-root")
        .arg(root)
        .env(
            "TROVE_BROWSER_NATIVE_DIR",
            root.parent().unwrap().join("native"),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}
async fn initialize(root: &Path) {
    let native = root.parent().unwrap().join("native");
    std::fs::create_dir(&native).unwrap();
    std::fs::set_permissions(native, std::fs::Permissions::from_mode(0o700)).unwrap();
    let output = tokio::time::timeout(WAIT, daemon(root).arg("init").output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn run(root: &Path, manifest: &Path) -> Child {
    daemon(root)
        .arg("run")
        .arg("--plugins")
        .arg(manifest)
        .spawn()
        .unwrap()
}
async fn exited(child: Child) -> Output {
    tokio::time::timeout(WAIT, child.wait_with_output())
        .await
        .unwrap()
        .unwrap()
}

struct Running {
    child: Child,
    stdout: BufReader<ChildStdout>,
    transport: UnixStream,
    instance: String,
}
impl Running {
    async fn start(root: &Path, manifest: &Path) -> Self {
        let mut child = run(root, manifest);
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        assert!(
            tokio::time::timeout(WAIT, stdout.read_line(&mut line))
                .await
                .unwrap()
                .unwrap()
                > 0
        );
        let endpoints: serde_json::Value = serde_json::from_str(&line).unwrap();
        let management = endpoints["management_socket"].as_str().unwrap();
        assert_eq!(Path::new(management), root.join("management.sock"));
        let client = tokio::time::timeout(WAIT, rpc::connect(management))
            .await
            .unwrap()
            .unwrap();
        let registered = tokio::time::timeout(WAIT, client.list_plugins(Empty::default()))
            .await
            .unwrap()
            .unwrap()
            .into_owned();
        assert_eq!(registered.plugins.len(), 1);
        let plugin = &registered.plugins[0];
        assert_eq!(plugin.plugin_id, FIRST);
        assert_eq!(plugin.artifact, ARTIFACT);
        assert!(!plugin.instance_id.is_empty());
        let transport = UnixStream::connect(management).await.unwrap();
        Self {
            child,
            stdout,
            transport,
            instance: plugin.instance_id.clone(),
        }
    }
    async fn stop(mut self) {
        let signal = tokio::time::timeout(
            WAIT,
            Command::new("kill")
                .arg("-TERM")
                .arg(self.child.id().unwrap().to_string())
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(signal.status.success());
        let output = exited(self.child).await;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let mut tail = Vec::new();
        tokio::time::timeout(WAIT, self.stdout.read_to_end(&mut tail))
            .await
            .unwrap()
            .unwrap();
        assert!(
            tail.is_empty(),
            "stdout is only the startup endpoint record"
        );
        // An independently held product UDS must close, not just the RPC observer.
        tokio::time::timeout(WAIT, self.transport.read_to_end(&mut Vec::new()))
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_restores_registered_plugins_after_close_and_same_root_reopen() {
    let directory = tempfile::tempdir_in("/tmp").unwrap();
    let root = directory.path().join("host");
    let executable = launcher(directory.path());
    let fixture = Fixture::new(directory.path(), &executable, FIRST, ARTIFACT);
    let manifest = manifest(directory.path(), "plugins.json", &[&fixture]);
    initialize(&root).await;

    let first = Running::start(&root, &manifest).await;
    let first_instance = first.instance.clone();
    let observed = fixture.observe().await;
    first.stop().await;
    fixture.assert_stopped(observed, true).await;

    // No second init: the same manifest must recreate a real runtime registration.
    let reopened = Running::start(&root, &manifest).await;
    assert_ne!(reopened.instance, first_instance);
    let observed = fixture.observe().await;
    reopened.stop().await;
    fixture.assert_stopped(observed, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_closes_first_registration_after_second_handshake_fails_then_reopens() {
    let directory = tempfile::tempdir_in("/tmp").unwrap();
    let root = directory.path().join("host");
    let executable = launcher(directory.path());
    let first = Fixture::new(directory.path(), &executable, FIRST, ARTIFACT);
    let second = Fixture::new(
        directory.path(),
        &executable,
        "startup-second",
        "wrong-artifact",
    );
    let failing = manifest(directory.path(), "failing.json", &[&first, &second]);
    initialize(&root).await;

    let child = run(&root, &failing);
    let first_observed = first.observe().await;
    let second_observed = second.observe().await;
    let output = exited(child).await;
    assert_eq!(output.status.code(), Some(1));
    assert!(
        output.stdout.is_empty(),
        "failed restoration must not advertise listeners"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("Trove management operation failed"));
    // Identity rejection never installs the second client's handle. It may be
    // forcibly reaped; the successfully registered first must close via SDK.
    first.assert_stopped(first_observed, true).await;
    second.assert_stopped(second_observed, false).await;

    let corrected = manifest(directory.path(), "corrected.json", &[&first]);
    let reopened = Running::start(&root, &corrected).await;
    let observed = first.observe().await;
    reopened.stop().await;
    first.assert_stopped(observed, true).await;
}
