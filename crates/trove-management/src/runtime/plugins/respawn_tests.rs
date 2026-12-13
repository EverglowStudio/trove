use super::*;
use std::{env, fs, os::unix::fs::PermissionsExt};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};
use weft_plugin_sdk as sdk;

struct Fixture;

impl sdk::Plugin for Fixture {
    fn manifest(&self) -> sdk::Manifest {
        sdk::Manifest {
            protocol_version: sdk::PROTOCOL_VERSION,
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: sdk::Call,
        _: sdk::DiscoverRequest,
    ) -> std::result::Result<sdk::DiscoveryStream, sdk::ConnectError> {
        unreachable!()
    }

    async fn read(
        &self,
        _: sdk::Call,
        _: sdk::ReadRequest,
    ) -> std::result::Result<sdk::PluginStream, sdk::ConnectError> {
        unreachable!()
    }
}

#[tokio::test]
#[ignore = "subprocess entry point for the executor respawn test"]
async fn executor_child() {
    let mut gate = UnixStream::connect(env::var_os("CRASH_GATE").unwrap())
        .await
        .unwrap();
    let listener = UnixListener::bind(env::var_os("WEFT_PLUGIN_SOCKET").unwrap()).unwrap();
    let server = sdk::Server::new(Fixture).unwrap();
    tokio::select! {
        Ok(42) = gate.read_u8() => std::process::exit(42),
        result = server.serve(listener, CancellationToken::new()) => result.unwrap(),
    }
}

async fn crash(gate: &UnixListener, handle: &PluginHandle) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut signal, _) = gate.accept().await.unwrap();
        signal.write_u8(42).await.unwrap();
        assert!(matches!(
            handle.wait_exit().await,
            Err(weft_plugin_host::Error::Crashed(status)) if status.code() == Some(42)
        ));
    })
    .await
    .expect("executor crash");
}

#[tokio::test]
async fn respawn_rechecks_pinned_executor_and_quarantines_replaced_binary() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let gate_path = root.path().join("gate");
    let gate = UnixListener::bind(&gate_path).unwrap();
    // Skip the executor subcommand, provider ID and artifact, then run the fixture.
    let original = b"#!/bin/sh\nshift 3\nexec \"$@\"\n";
    let initial = root.path().join("initial");
    fs::write(&initial, original).unwrap();
    fs::set_permissions(&initial, fs::Permissions::from_mode(0o500)).unwrap();
    let binary = root.path().join("executor");
    let version = format!("{:x}", Sha256::digest(original));
    let path = binary.clone();
    let worker = std::thread::current().id();
    let loader: ExecutorLoader = Arc::new(move |pinned| {
        assert_ne!(worker, std::thread::current().id());
        if format!("{:x}", Sha256::digest(fs::read(&path)?)) != pinned {
            return Err(Error::Invalid("executor digest mismatch"));
        }
        Ok(path.clone())
    });
    let group = PluginRegistry::new(
        Arc::new(Host::new()),
        Arc::new(Logging::open(root.path().join("logs"), "off").unwrap()),
        Default::default(),
        Arc::new(|| 0),
        CancellationToken::new(),
    )
    .group(&version, loader);

    let mut source = RestartSpec::from_registration(&Registration::executable(
        "fixture",
        "v1",
        env::current_exe().unwrap(),
    ))
    .unwrap();
    source
        .env
        .insert("CRASH_GATE".into(), gate_path.into_os_string());
    let module = module_path!().split_once("::").unwrap().1;
    source.args = vec![
        "--exact".into(),
        format!("{module}::executor_child").into(),
        "--ignored".into(),
    ];
    let registration = source.in_executor(&initial);
    let restart_spec = RestartSpec::from_registration(&registration);
    let first = group.launch(registration).await.unwrap();
    group.plugins.lock().await.retained.insert(
        ("fixture".into(), "v1".into()),
        RegisteredPlugin {
            handle: first.clone(),
            restart_spec,
            uses_scratch: false,
            restart_count: 0,
            recent_restarts_ms: Default::default(),
            quarantine_failure: None,
            last_failure_label: None,
            detached_from_host: false,
            per_plugin_lock: Default::default(),
            active_respawn: None,
            browser_credentials: None,
            capture_account_policy: None,
            metadata: Default::default(),
        },
    );

    // Only the loader's freshly verified path can now start the same binary.
    fs::rename(&initial, &binary).unwrap();
    crash(&gate, &first).await;
    let second = group.pinned("fixture", "v1").await.unwrap();
    assert_ne!(first.manifest().instance_id, second.manifest().instance_id);

    let replacement = root.path().join("replacement");
    fs::write(&replacement, b"#!/bin/sh\n: > \"$0.ran\"\n").unwrap();
    fs::set_permissions(&replacement, fs::Permissions::from_mode(0o500)).unwrap();
    let backup = root.path().join("backup");
    fs::copy(&binary, &backup).unwrap();
    fs::rename(replacement, &binary).unwrap();
    crash(&gate, &second).await;
    assert!(matches!(
        group.pinned("fixture", "v1").await,
        Err(Error::Plugin(weft_plugin_host::Error::Identity))
    ));
    assert!(!root.path().join("executor.ran").exists());
    let status = {
        let table = group.plugins.lock().await;
        group.wire(table.version("fixture", "v1").unwrap())
    };
    assert!(status.quarantined);
    assert_eq!(
        status.last_failure_label.as_deref(),
        Some("plugin.identity")
    );
    assert_eq!(status.restart_count, 1);

    // Restoring the file alone must not clear the sticky identity failure.
    fs::rename(backup, &binary).unwrap();
    assert!(matches!(
        group.pinned("fixture", "v1").await,
        Err(Error::Plugin(weft_plugin_host::Error::Identity))
    ));
    group.host.close().await.unwrap();
}
