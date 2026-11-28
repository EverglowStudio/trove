#![cfg(unix)]
use std::{path::Path, sync::atomic::Ordering, time::Duration};
use trove_host::{Config, TroveHost};
use trove_management::{api::*, rpc};

const WAIT: Duration = Duration::from_secs(30);
fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    }
}
fn provider() -> weft_plugin_host::Registration {
    weft_plugin_host::Registration::executable(
        weft_file_host::LOCAL_IMPORT_PLUGIN,
        std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT")
            .expect("artifact of the centrally built real local-import executable"),
        std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE")
            .expect("prebuilt real local-import executable"),
    )
}
fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
fn start(command: &str, source: &Path) -> Start {
    Start {
        command_id: command.into(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Local(true)),
            ..Default::default()
        })
        .into(),
        context_json: serde_json::to_vec(&serde_json::json!({"root":source})).unwrap(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trove_management_connect_imports_reads_and_reopens_real_local_files() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let source = temporary.path().join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(source.join("nested")).unwrap();
    std::fs::write(source.join("nested/note.txt"), b"Trove nested note").unwrap();
    let content = b"Trove media bytes";
    std::fs::write(source.join("clip.bin"), content).unwrap();
    let sidecar = br#"{"extractor":"Generic","title":"Local observation"}"#;
    std::fs::write(source.join("clip.info.json"), sidecar).unwrap();
    let root = temporary.path().join("trove");
    let host = TroveHost::initialize(config(&root)).await.unwrap();
    let node = host.files().owner().identity().to_owned();
    let registration = provider();
    let artifact = registration.artifact.clone();
    let plugin = host
        .files()
        .register_local_import(registration)
        .await
        .unwrap();
    host.management().attach_plugin(plugin, None).await.unwrap();
    let endpoints = host.listen().unwrap();
    assert!(host.listen().is_err());
    let client = rpc::connect(&endpoints.management).await.unwrap();
    let resolved = client
        .resolve_local_source(ResolveLocal {
            root: source.to_str().unwrap().into(),
            source_id: id(),
            command_id: id(),
            workspace_id: "library".into(),
            entry_name: "Imported files".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let source_id = match resolved.record.as_option().unwrap().value.as_ref().unwrap() {
        record::Value::Source(source) => source.id.clone(),
        _ => panic!("resolved source"),
    };
    let command = id();
    let submit = Submit {
        start: Some(false),
        command_id: command.clone(),
        source_id: source_id.clone(),
        artifact: artifact.clone(),
        max_file_bytes: 8 * 1024 * 1024,
        ..Default::default()
    };
    assert_eq!(
        client
            .submit_job(submit.clone())
            .await
            .unwrap()
            .into_owned()
            .state,
        "pending"
    );
    let mut changes = host.files().owner().changes();
    changes.borrow_and_update().as_ref().unwrap();
    client.start_job(start(&command, &source)).await.unwrap();
    let completed = tokio::time::timeout(
        WAIT,
        client.wait_job(JobKey {
            command_id: command.clone(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_owned();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.published_files, 3);
    tokio::time::timeout(WAIT, changes.changed())
        .await
        .unwrap()
        .unwrap();
    changes.borrow_and_update().as_ref().unwrap();
    let page = MappingPage {
        command_id: command.clone(),
        limit: 128,
        ..Default::default()
    };
    let mappings = client
        .list_mappings(page.clone())
        .await
        .unwrap()
        .into_owned();
    let platform = weft_core::client::Client::unix(endpoints.platform.to_str().unwrap()).unwrap();
    let mut imported = Vec::new();
    let mut media_item = None;
    for mapping in &mappings.mappings {
        assert_eq!(
            uuid::Uuid::parse_str(&mapping.item_id).unwrap().to_string(),
            mapping.item_id
        );
        if let Some(entry) = &mapping.entry_id {
            assert_eq!(uuid::Uuid::parse_str(entry).unwrap().to_string(), *entry);
        }
        if mapping.directory {
            continue;
        }
        let metadata = platform
            .item_get_file_meta(weft_core::items::GetItem {
                space: weft_core::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "library".into(),
                },
                item_id: mapping.item_id.clone(),
            })
            .await
            .unwrap();
        let read = host
            .read_file(
                "library".into(),
                mapping.item_id.clone(),
                0,
                metadata.size as u32,
            )
            .await
            .unwrap();
        assert_eq!(read.hash, blake3::hash(&read.bytes).to_hex().to_string());
        assert!(read.eof);
        if read.bytes == content {
            media_item = Some(mapping.item_id.clone());
        }
        imported.push(read.bytes);
    }
    assert!(imported.iter().any(|bytes| bytes == content));
    assert!(imported.iter().any(|bytes| bytes == b"Trove nested note"));
    assert!(imported.iter().any(|bytes| bytes == sidecar));
    let item = media_item.unwrap();
    assert!(
        host.read_file("another-library".into(), item.clone(), 0, 1)
            .await
            .is_err()
    );
    let mut cancelled = submit;
    cancelled.command_id = id();
    client.submit_job(cancelled.clone()).await.unwrap();
    assert_eq!(
        client
            .cancel_job(JobKey {
                command_id: cancelled.command_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .state,
        "cancelled"
    );
    // Unix provides no server cleanup ACK; client admission still closes locally.
    assert!(!platform.close().await);
    assert!(platform.lifetime().is_cancelled());
    assert_eq!(platform.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(platform.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(
        platform
            .item_get_file_meta(weft_core::items::GetItem {
                space: weft_core::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "library".into(),
                },
                item_id: item.clone(),
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    // The host owns its listeners and remains live until its explicit close.
    assert_eq!(
        client
            .get_job(JobKey {
                command_id: command.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .state,
        "completed"
    );
    host.close().await.unwrap();
    host.close().await.unwrap();
    let reopened = TroveHost::open(config(&root)).await.unwrap();
    assert_eq!(reopened.files().owner().identity(), node);
    assert_eq!(
        reopened.management().job(&command).await.unwrap().state,
        "completed"
    );
    assert_eq!(
        reopened.management().mappings(page).await.unwrap(),
        mappings
    );
    assert_eq!(
        reopened
            .read_file("library".into(), item, 0, content.len() as u32)
            .await
            .unwrap()
            .bytes,
        content
    );
    assert_eq!(
        reopened
            .management()
            .job(&cancelled.command_id)
            .await
            .unwrap()
            .state,
        "cancelled"
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn product_reopen_never_initializes_missing_management_schema() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("shared-only");
    let shared = weft_file_host::FileHost::initialize(config(&root).files)
        .await
        .unwrap();
    shared.close().await.unwrap();
    assert!(TroveHost::open(config(&root)).await.is_err());
    let shared = weft_file_host::FileHost::open(config(&root).files)
        .await
        .unwrap();
    let query = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("name")).like("trove_management_%"))
        .to_owned();
    assert!(
        shared
            .platform()
            .connection()
            .query_all(&query)
            .await
            .unwrap()
            .is_empty()
    );
    shared.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_initializes_only_explicitly_and_sigterm_drains_live_sockets() {
    use tokio::io::AsyncBufReadExt;
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("daemon");
    let executable = env!("CARGO_BIN_EXE_trove-daemon");
    let failed = tokio::process::Command::new(executable)
        .arg("--data-root")
        .arg(&root)
        .arg("run")
        .output()
        .await
        .unwrap();
    assert!(!failed.status.success());
    assert!(!root.exists());
    let initialized = tokio::process::Command::new(executable)
        .arg("--data-root")
        .arg(&root)
        .arg("init")
        .output()
        .await
        .unwrap();
    assert!(
        initialized.status.success(),
        "{}",
        String::from_utf8_lossy(&initialized.stderr)
    );
    let mut child = tokio::process::Command::new(executable)
        .arg("--data-root")
        .arg(&root)
        .arg("run")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = tokio::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(WAIT, lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let endpoints: serde_json::Value = serde_json::from_str(&line).unwrap();
    let client = rpc::connect(endpoints["management_socket"].as_str().unwrap())
        .await
        .unwrap();
    assert!(
        client
            .list_plugins(Empty::default())
            .await
            .unwrap()
            .into_owned()
            .plugins
            .is_empty()
    );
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
    let reopened = TroveHost::open(config(&root)).await.unwrap();
    reopened.close().await.unwrap();
}
