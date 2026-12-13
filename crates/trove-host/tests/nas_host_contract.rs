#![cfg(all(unix, feature = "nas"))]
//! Real PG/CAS, local-import provider process, Management UDS, TLS/metadata synchronization, SQLite and fixed-version read cache contract.
//! Explicitly scheduled by the central runner; never silently skip missing inputs.
#[path = "host_support/catalog_search.rs"]
mod catalog_search;
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[cfg(target_os = "macos")]
#[path = "host_support/date_history.rs"]
mod date_history;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[cfg(target_os = "macos")]
#[path = "host_support/mount_sync.rs"]
mod mount_sync;
#[cfg(target_os = "macos")]
#[path = "host_support/mount_trash.rs"]
mod mount_trash;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[cfg(target_os = "macos")]
#[allow(dead_code)]
#[path = "../src/cli/remote_read.rs"]
mod remote_read;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "nas/rollout.rs"]
mod rollout;
#[path = "../src/bin/trove-nas/runtime.rs"]
mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "host_support/mod.rs"]
mod support;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

pub use runtime::NasHost;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "only the integrated acceptance runner starts this isolated NAS role"]
async fn joint_acceptance_isolated_nas() {
    let config_path = std::path::PathBuf::from(
        std::env::var_os("TROVE_JOINT_NAS_CONFIG").expect("isolated fixture configuration"),
    );
    let mut config = config::Config::read(&config_path).unwrap();
    assert_eq!(config.workspace_id, "joint-fixture");
    assert!(config.listen.ip().is_loopback() && config.health_listen.ip().is_loopback());
    let root = config_path.parent().unwrap();
    assert_eq!(config.data_root, root.join("nas"));
    assert_eq!(config.database_url_file, root.join("database-url"));
    let database_url = std::fs::read_to_string(&config.database_url_file).unwrap();
    assert!(database_url.starts_with("postgres://postgres@127.0.0.1:"));
    assert!(database_url.contains("/quality_"));
    config.volume.test_reserve = Some(1);
    let mut signals = weft_host::Signals::install().unwrap();
    NasHost::initialize(config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let nas = NasHost::open(config).await.unwrap();
    let endpoints = nas.endpoints().unwrap();
    let ready = serde_json::json!({
        "management_socket": endpoints.management_socket,
        "platform_socket": endpoints.platform_socket,
        "listen": endpoints.listen,
        "node_id": nas.owner().identity(),
        "postgres": true,
    });
    std::fs::write(
        root.join("nas-ready.part"),
        serde_json::to_vec(&ready).unwrap(),
    )
    .unwrap();
    std::fs::rename(root.join("nas-ready.part"), root.join("nas-ready.json")).unwrap();
    tokio::select! {
        result = nas.wait_stopped() => result.unwrap(),
        _ = signals.wait() => {}
    }
    nas.close().await.unwrap();
}
use support::{WAIT, id, space};
use trove_management::{api::*, rpc};
use weft_core::{
    client::Client,
    files::{CHUNK_SIZE, FileClient, FileRemote, Manifest},
    items::*,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an empty isolated TROVE_TEST_DATABASE_URL_FILE and real prebuilt local-import executable/artifact; central runner only"]
async fn pg_nas_publishes_over_authenticated_tls_into_a_cold_sqlite_client_and_recovers() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let input = support::input(temporary.path());
    assert!(NasHost::open(input.config.clone()).await.is_err());
    assert!(!input.config.data_root.exists());

    // Initialization is also exercised through the actual product executable.
    let initialized = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-nas"))
        .arg("--config")
        .arg(&input.path)
        .arg("init")
        .output()
        .await
        .unwrap();
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    assert!(!input.config.data_root.join("library.sqlite").exists());
    assert!(!input.config.data_root.join("management.sock").exists());
    assert!(NasHost::initialize(input.config.clone()).await.is_err());
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    assert!(nas.receiver().is_none());
    assert!(matches!(
        nas.logging().observer().status(),
        weft_host_logging::Status::Running
    ));
    let nas_id = nas.owner().identity().to_owned();
    assert!(NasHost::open(input.config.clone()).await.is_err());
    let endpoints = nas.endpoints().unwrap();
    let url = format!("https://{}", endpoints.listen);
    let platform = Client::unix(endpoints.platform_socket.to_str().unwrap()).unwrap();
    // Management may publish while the UDS request is in flight. Compare the
    // same incarnation and bracket its observed journal head with direct reads.
    let before = nas.owner().item_state(space()).await.unwrap();
    let observed = platform.item_state(space()).await.unwrap();
    let after = nas.owner().item_state(space()).await.unwrap();
    assert_eq!(observed.key, before.key);
    assert_eq!(observed.epoch, before.epoch);
    assert_eq!(observed.peer_id, before.peer_id);
    assert!((before.head..=after.head).contains(&observed.head));
    if before == after {
        assert_eq!(observed, before);
    }

    let source = temporary.path().join("source");
    std::fs::create_dir(&source).unwrap();
    let bytes: Vec<u8> = (0..CHUNK_SIZE * 5 + 73)
        .map(|n| ((n * 13 + n / 251) % 256) as u8)
        .collect();
    support::write(&source.join("clip.bin"), &bytes);
    let mac_root = temporary.path().join("mac");
    let mac = trove_host::TroveHost::initialize(support::mac(&mac_root))
        .await
        .unwrap();
    let peer_path = support::pair_file(temporary.path(), &url);
    let peer = pair::Pair::read(&peer_path, &space().workspace_id).unwrap();
    let scope = weft_core::peer::PeerScope {
        app_id: "trove".into(),
        workspace_id: space().workspace_id,
    };
    let identity = peer.client().peer_identity(scope.clone()).await.unwrap();
    assert_eq!(identity.node_id, nas_id);
    assert_eq!(identity.app_id, scope.app_id);
    assert_eq!(identity.workspace_id, scope.workspace_id);
    assert!(!identity.service_generation.is_empty());
    assert_eq!(
        peer.client().peer_identity(scope.clone()).await.unwrap(),
        identity
    );
    assert_eq!(
        peer.client()
            .peer_identity(weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: id(),
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::PermissionDenied
    );
    peer.save(&mac.files().owner()).await.unwrap();
    let client = peer.client();
    let wrong = Client::peer(
        &url,
        &input.cert,
        "wrong-token-0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    assert_eq!(
        wrong.item_state(space()).await.unwrap_err().code,
        weft_core::ErrorCode::Unauthenticated
    );
    wrong.close().await;
    // metadata synchronization is already connected when weft-ingest publishes genuinely new Items.
    let (command, mappings) = import_local(&nas, &space().workspace_id, &source, bytes.len()).await;
    let file = mappings.mappings.iter().find(|m| !m.directory).unwrap();
    let root = mappings.mappings.iter().find(|m| m.directory).unwrap();
    let root_item = support::wait_item(&mac.files().owner(), &root.item_id).await;
    assert_eq!(root_item.summary.kind, ItemContentKind::Metadata);
    assert!(
        root_item
            .summary
            .types
            .iter()
            .any(|type_id| type_id == weft_core::items::DIRECTORY_TYPE)
    );
    let item = support::wait_item(&mac.files().owner(), &file.item_id).await;
    let metadata = item.summary.file.unwrap();
    assert_eq!(metadata.hash, blake3::hash(&bytes).to_hex().to_string());
    assert_eq!(metadata.size, bytes.len() as u64);
    let ready = nas
        .owner()
        .item_file_state(space(), file.item_id.clone())
        .await
        .unwrap();
    assert_eq!(ready.status, LocalFileStatus::Ready);
    assert_eq!(ready.verified_bytes, metadata.size);
    let cold = mac
        .files()
        .owner()
        .item_file_state(space(), file.item_id.clone())
        .await
        .unwrap();
    assert!(!cold.selected);
    assert_eq!(cold.status, LocalFileStatus::Missing);
    assert_eq!(cold.verified_bytes, 0);
    assert!(
        !mac_root
            .join("cas/objects")
            .join(&metadata.hash[..2])
            .join(&metadata.hash[2..4])
            .join(&metadata.hash)
            .exists()
    );

    let manifest = Manifest {
        hash: metadata.hash.clone(),
        size: metadata.size,
    };
    check_http_range(&client, &url, &manifest, &bytes).await;
    check_cold_cache(temporary.path(), &client, &manifest, &bytes).await;
    assert_eq!(
        mac.files()
            .owner()
            .item_file_state(space(), file.item_id.clone())
            .await
            .unwrap(),
        cold
    );
    // Drop the close observer only after polling has requested close. Repeated
    // close joins the same owned work; it is not a fresh cleanup attempt.
    let mut close = Box::pin(nas.close());
    let _ = futures::poll!(close.as_mut());
    drop(close);
    tokio::time::timeout(WAIT, nas.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::net::TcpStream::connect(endpoints.listen)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(WAIT, client.item_state(space()))
            .await
            .unwrap()
            .is_err()
    );
    platform.close().await;
    mac.close().await.unwrap();
    peer.close().await;

    // Reuse the same listener address so the persisted Pair, without another
    // save, must actually restore its connection after the two host reopens.
    let mut reopened = input.config.clone();
    reopened.listen = endpoints.listen;
    let nas = NasHost::open(reopened).await.unwrap();
    assert_eq!(nas.owner().identity(), nas_id);
    let reopened_peer = pair::Pair::read(&peer_path, &space().workspace_id).unwrap();
    let reopened_identity = reopened_peer.client().peer_identity(scope).await.unwrap();
    assert_eq!(reopened_identity.node_id, identity.node_id);
    assert_ne!(
        reopened_identity.service_generation,
        identity.service_generation
    );
    reopened_peer.close().await;
    assert_eq!(
        nas.management().job(&command).await.unwrap().state,
        "completed"
    );
    let mac = trove_host::TroveHost::open(support::mac(&mac_root))
        .await
        .unwrap();
    let changed = nas
        .owner()
        .item_apply(ApplyItems {
            space: space(),
            command_id: id(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "after-reopen".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Created after both processes reopened".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        support::wait_item(&mac.files().owner(), &changed.created_items["after-reopen"])
            .await
            .summary
            .title,
        "Created after both processes reopened"
    );
    assert_eq!(
        support::wait_item(&mac.files().owner(), &file.item_id)
            .await
            .summary
            .file
            .unwrap()
            .hash,
        metadata.hash
    );
    assert_eq!(
        mac.files()
            .owner()
            .item_file_state(space(), file.item_id.clone())
            .await
            .unwrap(),
        cold
    );
    // A real shared worker shutdown is an unexpected NAS failure, preserved by
    // wait_stopped and every close observer, after listeners have drained.
    nas.owner().close().await.unwrap();
    assert!(
        tokio::time::timeout(WAIT, nas.wait_stopped())
            .await
            .unwrap()
            .is_err()
    );
    assert!(nas.close().await.is_err());
    assert!(nas.close().await.is_err());
    mac.close().await.unwrap();
    failed_abandoned_initialization_retains_partial_root(&input.config, temporary.path()).await;
    product_process_sigterm_drains(&input.path).await;
    reopen_rejects_missing_management(&input.config).await;
    assert_eq!(
        std::fs::read(input.config.token_file).unwrap(),
        format!("{}\n", support::TOKEN).as_bytes()
    );
}

async fn import_local(
    nas: &NasHost,
    workspace: &str,
    source: &std::path::Path,
    byte_length: usize,
) -> (String, Mappings) {
    let rpc = rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    let registration = support::registration();
    let artifact = registration.artifact.clone();
    rpc.register_plugin(registration).await.unwrap();
    let source_id = id();
    rpc.resolve_local_source(ResolveLocal {
        root: source.to_str().unwrap().into(),
        source_id: source_id.clone(),
        command_id: id(),
        workspace_id: workspace.to_owned(),
        entry_name: "NAS import".into(),
        ..Default::default()
    })
    .await
    .unwrap();
    let command = id();
    rpc.submit_job(Submit {
        start: Some(false),
        command_id: command.clone(),
        source_id,
        artifact,
        max_file_bytes: 4 * 1024 * 1024,
        ..Default::default()
    })
    .await
    .unwrap();
    rpc.start_job(Start {
        command_id: command.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Local(true)),
            ..Default::default()
        })
        .into(),
        context_json: serde_json::to_vec(&serde_json::json!({"root":source})).unwrap(),
        ..Default::default()
    })
    .await
    .unwrap();
    let job = tokio::time::timeout(
        WAIT,
        rpc.wait_job(JobKey {
            command_id: command.clone(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_owned();
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_files, 1);
    assert_eq!(job.published_bytes, byte_length as u64);
    let mappings = rpc
        .list_mappings(MappingPage {
            command_id: command.clone(),
            limit: 32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    (command, mappings)
}

async fn reopen_rejects_missing_management(config: &config::Config) {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Table},
    };
    let store = weft_storage::Store::open_existing(&config.database_url().unwrap())
        .await
        .unwrap();
    store
        .connection()
        .execute(
            &Table::rename()
                .table(
                    Alias::new("trove_management_metadata"),
                    Alias::new("p19_saved_management_metadata"),
                )
                .to_owned(),
        )
        .await
        .unwrap();
    assert!(NasHost::open(config.clone()).await.is_err());
    assert!(schema::require_management(&store).await.is_err());
    // Restore only this test's renamed table; never call Management's create branch.
    store
        .connection()
        .execute(
            &Table::rename()
                .table(
                    Alias::new("p19_saved_management_metadata"),
                    Alias::new("trove_management_metadata"),
                )
                .to_owned(),
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    let reopened = NasHost::open(config.clone()).await.unwrap();
    reopened.close().await.unwrap();
}

async fn failed_abandoned_initialization_retains_partial_root(
    config: &config::Config,
    root: &std::path::Path,
) {
    // The actual, now-populated PG must reject a second init. Discarding its
    // opening observer cannot bypass cleanup of the newly owned partial root.
    let mut config = config.clone();
    config.data_root = root.join("abandoned-init");
    let mut observer = Box::pin(NasHost::initialize(config.clone()));
    assert!(futures::poll!(observer.as_mut()).is_pending());
    drop(observer);
    tokio::time::timeout(WAIT, async {
        loop {
            if config.data_root.join("logs/host.jsonl").is_file()
                && let Ok(lock) = std::fs::File::open(config.data_root.join("host.lock"))
                && lock.try_lock().is_ok()
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("abandoned startup must close logging and release its root lock");
    assert!(config.data_root.is_dir());
    assert!(!config.data_root.join("nas.json").exists());
    assert!(NasHost::open(config).await.is_err());
}

async fn product_process_sigterm_drains(config: &std::path::Path) {
    use tokio::io::AsyncBufReadExt;
    // Use the same product binary/config, with private files still read-only.
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-nas"))
        .arg("--config")
        .arg(config)
        .arg("run")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(WAIT, output.next_line())
        .await
        .unwrap()
        .unwrap()
        .expect("real NAS startup receipt");
    let endpoints: serde_json::Value = serde_json::from_str(&line).unwrap();
    let management = rpc::connect(endpoints["management_socket"].as_str().unwrap())
        .await
        .unwrap();
    assert!(
        management
            .list_plugins(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .plugins
            .is_empty()
    );
    let address: std::net::SocketAddr = endpoints["listen"].as_str().unwrap().parse().unwrap();
    assert!(
        tokio::process::Command::new("kill")
            .arg("-TERM")
            .arg(child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(
        tokio::time::timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(tokio::net::TcpStream::connect(address).await.is_err());
}

async fn check_http_range(client: &Client, url: &str, manifest: &Manifest, bytes: &[u8]) {
    use bytes::Bytes;
    use connectrpc::client::ClientTransport;
    use http_body_util::{BodyExt, Empty};
    let (transport, config) = client.connection().unwrap();
    let files = FileClient::new(transport.clone(), config.clone());
    assert_eq!(files.manifest(&manifest.hash).await.unwrap(), *manifest);
    let ticket = files.open_read(&manifest.hash, 60).await.unwrap();
    assert_eq!(
        (ticket.hash.as_str(), ticket.size),
        (manifest.hash.as_str(), manifest.size)
    );
    let start = CHUNK_SIZE - 3;
    let end = CHUNK_SIZE + 9;
    let mut request = http::Request::builder()
        .method("GET")
        .uri(format!("{url}{}", ticket.path))
        .header("range", format!("bytes={start}-{end}"));
    for (name, value) in config.default_headers() {
        request = request.header(name, value);
    }
    let response = tokio::time::timeout(
        WAIT,
        transport.send(
            request
                .body(
                    Empty::<Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .unwrap(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(response.status(), http::StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        response.headers()["content-range"],
        format!("bytes {start}-{end}/{}", bytes.len())
    );
    assert_eq!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        &bytes[start..=end]
    );
}

async fn check_cold_cache(
    root: &std::path::Path,
    client: &Client,
    manifest: &Manifest,
    bytes: &[u8],
) {
    use weft_file_cache::{CacheLimits, FileCache, Priority};
    let cache = FileCache::open(
        root.join("cold-cache"),
        CacheLimits {
            disk_bytes: 8 * 1024 * 1024,
            resident_bytes: 4 * 1024 * 1024,
            blocks: 32,
        },
    )
    .unwrap();
    assert_eq!(cache.coverage(manifest).unwrap().cached_bytes, 0);
    let reader = cache
        .open_remote(manifest.clone(), client.clone(), 60)
        .unwrap();
    for start in [7, CHUNK_SIZE * 4 + 11, 7] {
        let task = reader
            .read_at(
                start as u64,
                (start + 23) as u64,
                Priority::Foreground,
                weft_core::CancellationToken::new(),
            )
            .unwrap();
        let value = tokio::time::timeout(WAIT, task.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.as_slice(), &bytes[start..start + 23]);
    }
    let coverage = cache.coverage(manifest).unwrap();
    assert!(coverage.cached_bytes > 0);
    assert!(!coverage.all_blocks_cached);
    reader.close().await.unwrap();
    cache.close().await.unwrap();
}
