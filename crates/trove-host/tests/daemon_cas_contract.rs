#![cfg(all(unix, not(target_os = "ios")))]
//! Real CLI contracts over temporary SQLite/CAS; no plugins or external services.

use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Output, Stdio},
    time::Duration,
};
use tempfile::{NamedTempFile, TempDir};
use trove_host::{Config, TroveHost};
use trove_management::{api::Empty, rpc};

const WAIT: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(20);

struct Fixture {
    temporary: TempDir,
    root: PathBuf,
    cas: PathBuf,
    native: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        // Short paths also fit Darwin's Unix socket limit.
        let temporary = tempfile::tempdir_in("/tmp").unwrap();
        let root = temporary.path().join("secret-library-root");
        let cas = temporary.path().join("secret-external-cas");
        let native = temporary.path().join("native");
        fs::create_dir(&native).unwrap();
        fs::set_permissions(&native, fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            temporary,
            root,
            cas,
            native,
        }
    }

    fn spawn(&self, operation: &str, cas: Option<&Path>) -> Daemon {
        let mut command = Command::new(env!("CARGO_BIN_EXE_trove-daemon"));
        command
            .arg("--data-root")
            .arg(&self.root)
            .arg(operation)
            .env("TROVE_BROWSER_NATIVE_DIR", &self.native);
        if let Some(cas) = cas {
            // Exercise the global option after both init and run.
            command.arg("--cas-root").arg(cas);
        }
        Daemon::spawn(command, self.temporary.path())
    }

    async fn initialize(&self, cas: Option<&Path>) {
        let output = self.spawn("init", cas).wait().await;
        assert_success(&output);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            serde_json::json!({"initialized": true}),
        );
        assert!(
            fs::metadata(self.root.join("library.sqlite"))
                .unwrap()
                .len()
                > 0
        );
    }

    fn config(&self) -> Config {
        Config {
            files: weft_file_host::Config {
                data_root: self.root.clone(),
                log_filter: "off".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: WAIT,
                    max_staging_bytes: 8 * 1024 * 1024,
                },
            },
            routes: None,
        }
    }

    async fn assert_reopens(&self, cas: Option<&Path>) -> String {
        let host = match cas {
            Some(cas) => TroveHost::open_with_cas(self.config(), cas.to_owned()).await,
            None => TroveHost::open(self.config()).await,
        }
        .unwrap();
        let actual_cas = host.files().cas_root().to_owned();
        let identity = host.files().owner().identity().to_owned();
        // Finish the owned lifetime before assertions can unwind.
        host.close().await.unwrap();
        assert_eq!(
            actual_cas,
            cas.map(Path::to_owned)
                .unwrap_or_else(|| self.root.join("cas")),
        );
        assert_eq!(self.root.join("cas").exists(), cas.is_none());
        identity
    }

    async fn run_then_stop(&self, cas: Option<&Path>, signal: &str) {
        let mut daemon = self.spawn("run", cas);
        let endpoints = daemon.ready().await;
        assert_eq!(
            endpoints["management_socket"],
            serde_json::json!(self.root.join("management.sock")),
        );
        assert_eq!(
            endpoints["platform_socket"],
            serde_json::json!(self.root.join("platform.sock")),
        );
        let client = tokio::time::timeout(WAIT, rpc::connect(self.root.join("management.sock")))
            .await
            .unwrap()
            .unwrap();
        let plugins = tokio::time::timeout(WAIT, client.list_plugins(Empty::default()))
            .await
            .unwrap()
            .unwrap();
        assert!(plugins.into_owned().plugins.is_empty());
        drop(client);

        assert!(daemon.child.try_wait().unwrap().is_none());
        assert!(daemon.signal(signal).unwrap().success());
        let output = daemon.wait().await;
        assert_success(&output);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
            endpoints,
            "stdout contains only the startup endpoint record",
        );
        for socket in ["management.sock", "platform.sock"] {
            assert!(
                tokio::net::UnixStream::connect(self.root.join(socket))
                    .await
                    .is_err(),
                "the listener must stop before successful exit",
            );
        }
    }
}

struct Daemon {
    child: Child,
    // Files cannot fill a pipe while readiness, RPC or cleanup is being awaited.
    stdout: NamedTempFile,
    stderr: NamedTempFile,
}

impl Daemon {
    fn spawn(mut command: Command, directory: &Path) -> Self {
        let stdout = NamedTempFile::new_in(directory).unwrap();
        let stderr = NamedTempFile::new_in(directory).unwrap();
        let child = command
            .stdin(Stdio::null())
            .stdout(stdout.as_file().try_clone().unwrap())
            .stderr(stderr.as_file().try_clone().unwrap())
            .spawn()
            .unwrap();
        Self {
            child,
            stdout,
            stderr,
        }
    }

    fn signal(&self, signal: &str) -> io::Result<ExitStatus> {
        Command::new("kill")
            .arg(signal)
            .arg(self.child.id().to_string())
            .output()
            .map(|output| output.status)
    }

    async fn ready(&mut self) -> serde_json::Value {
        tokio::time::timeout(WAIT, async {
            loop {
                let stdout = fs::read_to_string(self.stdout.path()).unwrap();
                if let Some((line, _)) = stdout.split_once('\n') {
                    return serde_json::from_str(line).unwrap();
                }
                if let Some(status) = self.child.try_wait().unwrap() {
                    panic!(
                        "daemon exited before readiness: {status}; {}",
                        fs::read_to_string(self.stderr.path()).unwrap(),
                    );
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .expect("daemon startup deadline")
    }

    async fn wait(&mut self) -> Output {
        let status = tokio::time::timeout(WAIT, async {
            loop {
                if self.child.try_wait().unwrap().is_some() {
                    // try_wait reaps the child; wait returns the cached status.
                    return self.child.wait().unwrap();
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .expect("daemon exit deadline");
        Output {
            status,
            stdout: fs::read(self.stdout.path()).unwrap(),
            stderr: fs::read(self.stderr.path()).unwrap(),
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
        // Assertion/timeout cleanup follows the daemon's normal close path too.
        // Keep its output files alive until wait has reaped it; never SIGKILL.
        let signal = self.signal("-TERM");
        let waited = self.child.wait();
        if !matches!(signal, Ok(status) if status.success()) || waited.is_err() {
            eprintln!("daemon cleanup: signal={signal:?}, wait={waited:?}");
        }
    }
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "daemon status={}; stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr),
    );
}

#[tokio::test]
async fn external_cas_init_run_and_both_signals_preserve_the_selected_store() {
    let fixture = Fixture::new();
    let input = fixture.temporary.path().join("input");
    let bytes = b"external CAS contract bytes";
    fs::write(&input, bytes).unwrap();
    // Use the current manifest writer, not a hand-written historical CAS format.
    let manifest = weft_core::files::FileStore::open(&fixture.cas)
        .unwrap()
        .import_file(&input)
        .unwrap();

    fixture.initialize(Some(&fixture.cas)).await;
    let identity = fixture.assert_reopens(Some(&fixture.cas)).await;
    for signal in ["-TERM", "-INT"] {
        fixture.run_then_stop(Some(&fixture.cas), signal).await;
        assert_eq!(fixture.assert_reopens(Some(&fixture.cas)).await, identity);
    }

    let host = TroveHost::open_with_cas(fixture.config(), fixture.cas.clone())
        .await
        .unwrap();
    let ready = host.files().files().ready_path(&manifest.hash).await;
    host.close().await.unwrap();
    let ready = ready.unwrap();
    assert!(ready.starts_with(fs::canonicalize(&fixture.cas).unwrap()));
    assert_eq!(fs::read(ready).unwrap(), bytes);
}

#[tokio::test]
async fn missing_or_invalid_external_cas_fails_without_fallback_or_path_disclosure() {
    let fixture = Fixture::new();
    fixture.initialize(Some(&fixture.cas)).await;
    let identity = fixture.assert_reopens(Some(&fixture.cas)).await;
    let wrong = fixture.temporary.path().join("secret-wrong-cas");
    fs::write(&wrong, b"not a CAS directory").unwrap();

    // External roots are explicit per open, not persisted bindings. A different
    // valid CAS is allowed; this wrong root is deliberately not a directory.
    for cas in [None, Some(wrong.as_path())] {
        let output = fixture.spawn("run", cas).wait().await;
        assert_eq!(output.status.code(), Some(1));
        assert!(
            output.stdout.is_empty(),
            "failed startup must not publish endpoints"
        );
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.starts_with("Trove host failed:"));
        for secret in [&fixture.root, &fixture.cas, &wrong] {
            assert!(!stderr.contains(secret.to_str().unwrap()));
            assert!(!stderr.contains(secret.file_name().unwrap().to_str().unwrap()));
        }
        assert!(!fixture.root.join("cas").exists());
        assert_eq!(fs::read(&wrong).unwrap(), b"not a CAS directory");
        assert_eq!(fixture.assert_reopens(Some(&fixture.cas)).await, identity);
    }
}

#[tokio::test]
async fn omitted_cas_option_keeps_default_init_and_run_on_the_internal_store() {
    let fixture = Fixture::new();
    fixture.initialize(None).await;
    let identity = fixture.assert_reopens(None).await;
    fixture.run_then_stop(None, "-TERM").await;
    assert_eq!(fixture.assert_reopens(None).await, identity);
    assert!(!fixture.cas.exists());
}
