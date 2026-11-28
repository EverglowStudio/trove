use super::{LIBRARY, MAC_FILES, PROVIDER, Provider, SCOPE, Tls, WAIT, WORKER};
use serde_json::json;
use std::{
    fs::OpenOptions,
    io::Write,
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::process::{Child, Command};
use weft_plugin_sdk::{CancellationToken, Server};

fn write(path: &Path, name: &str, mode: u32, bytes: &[u8]) -> PathBuf {
    let path = path.join(name);
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(&path)
        .unwrap();
    f.write_all(bytes).unwrap();
    path
}

pub async fn run_provider() {
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap();
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let provider = Provider {
        file: std::env::var_os("PULL_FIXTURE_FILE").unwrap().into(),
        execute: true,
        first_read: Some((
            std::env::var_os("PULL_FIXTURE_GATE").unwrap().into(),
            Default::default(),
        )),
    };
    Server::new(provider)
        .unwrap()
        .serve(listener, CancellationToken::new())
        .await
        .unwrap();
}

pub struct Daemon {
    child: Child,
    pub first_read: tokio::net::UnixListener,
}

impl Daemon {
    pub fn launch(
        path: &Path,
        mac: (&Tls, &str, SocketAddr),
        nas: (&Tls, &str, u16),
        source: &Path,
    ) -> Self {
        let (mac_tls, mac_id, listen) = mac;
        let (nas_tls, nas_id, port) = nas;
        let gate = path.join("first-read.sock");
        let first_read = tokio::net::UnixListener::bind(&gate).unwrap();
        let executable = write(path, "provider", 0o700, b"#!/bin/sh\nexec \"$PULL_FIXTURE_DRIVER\" --exact assigned_sdk_provider --ignored --nocapture\n");
        let manifest = json!({"plugins": [{
            "plugin_id": PROVIDER, "artifact":"fixture-v1", "executable": executable,
            "env": {"PULL_FIXTURE_DRIVER": std::env::current_exe().unwrap(),
                    "PULL_FIXTURE_FILE":source, "PULL_FIXTURE_GATE":gate}
        }]});
        let plugins = write(
            path,
            "plugins.json",
            0o600,
            &serde_json::to_vec(&manifest).unwrap(),
        );
        let peer = json!({
            "workspace_id": SCOPE, "pairing_id":"nas", "base_url":format!("https://localhost:{port}"),
            "trusted_cert_file":write(path, "nas.crt", 0o600, nas_tls.cert.as_bytes()),
            "token_file":write(path, "library.token", 0o600, LIBRARY.as_bytes())
        });
        let config = json!({
            "workspace":SCOPE, "expected_mac_id":mac_id, "expected_nas_id":nas_id,
            "nas_peer":write(path, "nas.json", 0o600, &serde_json::to_vec(&peer).unwrap()),
            "listen":listen, "certificate":write(path, "mac.crt", 0o600, mac_tls.cert.as_bytes()),
            "key":write(path, "mac.key", 0o600, mac_tls.key.as_bytes()),
            "worker_token":write(path, "worker.token", 0o600, WORKER.as_bytes()),
            "mac_token":write(path, "mac.token", 0o600, MAC_FILES.as_bytes()),
        });
        let config = write(
            path,
            "pull.json",
            0o600,
            &serde_json::to_vec(&config).unwrap(),
        );
        let native = path.join("native");
        std::fs::create_dir(&native).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_trove-daemon"))
            .arg("--data-root")
            .arg(path.join("mac"))
            .arg("--staging-bytes")
            .arg("1048576")
            .arg("run")
            .arg("--plugins")
            .arg(plugins)
            .arg("--subscription-pull")
            .arg(config)
            .env("TROVE_BROWSER_NATIVE_DIR", native)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self { child, first_read }
    }

    pub async fn close(mut self) {
        use nix::{
            sys::signal::{Signal, kill},
            unistd::Pid,
        };
        kill(
            Pid::from_raw(self.child.id().unwrap() as i32),
            Signal::SIGTERM,
        )
        .unwrap();
        let status = tokio::time::timeout(WAIT, self.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "worker daemon exit {status}");
    }
}
