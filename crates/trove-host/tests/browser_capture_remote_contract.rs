#![cfg(all(unix, feature = "nas"))]
//! Source-only direct TLS/isolated PG contract, scheduled centrally.
#[path = "nas_management_auth_support/mod.rs"]
#[allow(dead_code)]
mod auth_support;
mod browser_capture_remote_support;
#[allow(dead_code)]
mod browser_capture_support;
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

use auth_support::{Input, LIBRARY_TOKEN, MANAGEMENT_TOKEN, WRONG_TOKEN};
use browser_capture_remote_support::*;
use std::sync::atomic::Ordering;
use trove_host::{
    Error,
    browser_capture::{BrowserCapture, Outcome, RemoteConfig},
};
use trove_management::api::*;
use weft_core::{ErrorCode, client::Client, items::*};

#[test]
fn remote_authorization_rejects_invalid_input_without_returning_the_input() {
    for token in [
        "",
        "short",
        "\r\n",
        "abcdefghijklmnopqrstuvwxyz0123456789 bad",
    ] {
        let error = RemoteConfig::new(config(None), token)
            .err()
            .expect("invalid authorization accepted");
        assert!(matches!(
            error,
            Error::Invalid("invalid NAS management authorization")
        ));
    }
    assert!(RemoteConfig::new(config(None), MANAGEMENT_TOKEN).is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: new empty TROVE_TEST_DATABASE_URL_FILE and fixed production TROVE_BROWSER_BIN/SHA256/ARTIFACT"]
async fn direct_nas_capture_keeps_one_command_ready_authority_and_detached_execution() {
    let mut input = Input::new();
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .expect("new empty isolated PG URL file required")
        .into();
    input.config.staging_bytes = 16 * 1024 * 1024;
    input.enable();
    let initialized = runtime::NasHost::initialize(input.config.clone())
        .await
        .unwrap();
    initialized.close().await.unwrap();
    drop(initialized);
    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    register(&nas).await;
    let client = input.client(&nas, LIBRARY_TOKEN);

    // A real Library connection alone cannot admit management work.
    let denied = BrowserCapture::remote(
        &client,
        RemoteConfig::new(config(None), WRONG_TOKEN).unwrap(),
    );
    let error = denied
        .connection()
        .await
        .err()
        .expect("unauthorized capture accepted");
    assert!(matches!(error, Error::Core(e) if e.code == ErrorCode::PermissionDenied));
    assert!(!denied.snapshot().accepting);
    assert!(denied.close().await.is_err());
    for invalid in [
        Client::direct(nas.owner()),
        client.via_remote("https://127.0.0.1:1").unwrap(),
    ] {
        let service = BrowserCapture::remote(
            &invalid,
            RemoteConfig::new(config(None), MANAGEMENT_TOKEN).unwrap(),
        );
        assert!(service.connection().await.is_err());
        assert!(!service.snapshot().accepting);
        assert!(service.close().await.is_err());
        invalid.close().await;
    }
    failed_host_enable_drains_before_return(&client).await;
    // The dedicated Management config never changes the borrowed Library config.
    let (_, original_config) = client.connection().unwrap();
    assert!(
        !original_config
            .default_headers()
            .contains_key("x-trove-management")
    );
    assert_eq!(
        auth_support::rpc(&client, &[])
            .list_plugins(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    let folder = client
        .item_apply(ApplyItems {
            space: auth_support::space(),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "parent".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Remote captures".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap()
        .created_items["parent"]
        .clone();
    let media = Media::open(false).await;
    let service = session(&client, Some(folder.clone())).await;
    let connection = service.connection().await.unwrap();
    assert_ne!(connection.capture_token, MANAGEMENT_TOKEN);
    let envelope = capture(&media.origin);
    let first = post(&connection, &envelope).await;
    let duplicate = post(&connection, &envelope).await;
    assert_eq!((first.0, duplicate.0), (202, 202));
    let receipt: trove_browser_contract::CaptureReceipt = serde_json::from_slice(&first.1).unwrap();
    let duplicate: trove_browser_contract::CaptureReceipt =
        serde_json::from_slice(&duplicate.1).unwrap();
    assert_eq!(receipt.capture_id, envelope.capture_id);
    assert_eq!(receipt.capture_id, duplicate.capture_id);
    assert_eq!(receipt.page_id, duplicate.page_id);
    assert_eq!(receipt.media_ids, duplicate.media_ids);
    assert_eq!(receipt.expires_at_ms, duplicate.expires_at_ms);
    let ready = observe(&service, |s| {
        s.transfers
            .first()
            .is_some_and(|t| t.remote.as_ref().is_some_and(|r| r.ready.is_some()))
    })
    .await;
    assert_eq!(ready.transfers.len(), 1);
    let transfer = &ready.transfers[0];
    let remote = transfer.remote.as_ref().unwrap();
    assert_eq!(remote.node_id, nas.owner().identity());
    let file = remote.ready.as_ref().unwrap();
    assert_eq!(file.size, CONTENT.len() as u64);
    assert_eq!(file.verified_bytes, file.size);
    assert_eq!(file.hash, blake3::hash(CONTENT).to_hex().to_string());
    assert_eq!(file.mapping.parent_item_id.as_ref(), Some(&folder));
    assert!(file.mapping.entry_id.is_some());
    assert!(!file.mapping.version.is_empty());
    assert_eq!(file.mapping, *remote.mapping.as_ref().unwrap());
    let command = transfer.command_id.clone();
    let rpc = auth_support::rpc(&client, &[MANAGEMENT_TOKEN]);
    let source = rpc
        .get(Key {
            kind: "source".into(),
            id: transfer.source_id.clone().unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let Some(record::Value::Source(source)) = source.value else {
        panic!("source not returned");
    };
    assert_eq!(source.execution_node_id, remote.node_id);
    assert_eq!(media.gets.load(Ordering::SeqCst), 1);
    let queried = service.query(&envelope.capture_id).await.unwrap();
    assert_eq!(queried.command_id, command);
    assert_eq!(queried.job.unwrap().attempt, Some(1));
    assert_eq!(queried.remote.unwrap().ready.unwrap().mapping, file.mapping);

    // Invalidate only the real placement: an old successful Job cannot be Ready.
    client
        .item_apply(ApplyItems {
            space: auth_support::space(),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Unlink {
                edge_id: file.mapping.entry_id.clone().unwrap(),
            }],
        })
        .await
        .unwrap();
    assert!(service.query(&envelope.capture_id).await.is_err());
    assert!(
        service.snapshot().transfers[0]
            .remote
            .as_ref()
            .unwrap()
            .ready
            .is_none()
    );
    assert!(service.close().await.is_err()); // Retains the actual observation failure.
    media.close().await;

    local_close_does_not_cancel(&client, &rpc).await;
    borrowed_client_close_does_not_cancel(&input, &nas, &rpc).await;
    stream_lives_past_three_minutes_on_the_capture_clock(&client, &rpc).await;
    explicit_cancel(&client).await;
    remote_window_never_evicts_the_original_receipts(&client).await;

    client.item_state(auth_support::space()).await.unwrap();
    let (_, after_config) = client.connection().unwrap();
    assert!(
        !after_config
            .default_headers()
            .contains_key("x-trove-management")
    );
    drop(rpc);
    client.close().await;
    auth_support::close(&nas).await;
}

type Rpc = ManagementServiceClient<weft_core::transport::Transport>;

async fn local_close_does_not_cancel(client: &Client, rpc: &Rpc) {
    let media = Media::open(true).await;
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let local = trove_host::TroveHost::initialize(browser_capture_support::config(
        &root.path().join("library"),
    ))
    .await
    .unwrap();
    let service = local
        .enable_remote_browser_capture(
            client,
            RemoteConfig::new(config(None), MANAGEMENT_TOKEN).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        local
            .management()
            .jobs(JobPage {
                limit: 32,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    let envelope = capture(&media.origin);
    assert_eq!(
        post(&service.connection().await.unwrap(), &envelope)
            .await
            .0,
        202
    );
    tokio::time::timeout(WAIT, media.entered.cancelled())
        .await
        .unwrap();
    let command = service.snapshot().transfers[0].command_id.clone();
    let observer = tokio::spawn({
        let local = local.clone();
        async move { local.close().await }
    });
    service.begin_close();
    observer.abort();
    let _ = observer.await;
    local.close().await.unwrap();
    service.close().await.unwrap();
    assert!(service.snapshot().closed);
    assert!(matches!(
        service.snapshot().transfers[0].outcome,
        Some(Outcome::Detached)
    ));
    let key = JobKey {
        command_id: command,
        ..Default::default()
    };
    assert_eq!(
        rpc.get_job(key.clone()).await.unwrap().into_owned().state,
        "running"
    );
    media.release.cancel();
    let job = rpc.wait_job(key).await.unwrap().into_owned();
    assert_eq!((job.state.as_str(), job.attempt), ("completed", Some(1)));
    assert_eq!(media.gets.load(Ordering::SeqCst), 1);
    media.close().await;
}

async fn borrowed_client_close_does_not_cancel(input: &Input, nas: &runtime::NasHost, rpc: &Rpc) {
    let client = input.client(nas, LIBRARY_TOKEN);
    let media = Media::open(true).await;
    let service = session(&client, None).await;
    let envelope = capture(&media.origin);
    assert_eq!(
        post(&service.connection().await.unwrap(), &envelope)
            .await
            .0,
        202
    );
    tokio::time::timeout(WAIT, media.entered.cancelled())
        .await
        .unwrap();
    let command = service.snapshot().transfers[0].command_id.clone();
    client.close().await;
    tokio::time::timeout(WAIT, service.wait_stopped())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        service.snapshot().transfers[0].outcome,
        Some(Outcome::Detached)
    ));
    let key = JobKey {
        command_id: command,
        ..Default::default()
    };
    assert_eq!(
        rpc.get_job(key.clone()).await.unwrap().into_owned().state,
        "running"
    );
    media.release.cancel();
    assert_eq!(
        rpc.wait_job(key).await.unwrap().into_owned().state,
        "completed"
    );
    media.close().await;
}

async fn stream_lives_past_three_minutes_on_the_capture_clock(client: &Client, rpc: &Rpc) {
    let media = Media::open(true).await;
    let service = session(client, None).await;
    let envelope = capture(&media.origin);
    assert_eq!(
        post(&service.connection().await.unwrap(), &envelope)
            .await
            .0,
        202
    );
    tokio::time::timeout(WAIT, media.entered.cancelled())
        .await
        .unwrap();
    let command = service.snapshot().transfers[0].command_id.clone();
    let capture_rpc =
        trove_host::browser_capture::paired_management_client(client, MANAGEMENT_TOKEN).unwrap();
    let mut watch = trove_host::browser_capture::PairedJobWatch::open(
        &capture_rpc,
        JobKey {
            command_id: command.clone(),
            workspace_id: Some(auth_support::WORKSPACE.into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let first = watch.message().await.unwrap().unwrap();
    assert_eq!(first.state, TaskState::Running);
    let release = media.release.clone();
    // Advance the real paired capture/FFI stream reader. The NAS, its leases,
    // and the separate unary Ready proof keep their own clocks.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async move {
                tokio::time::pause();
                tokio::time::advance(std::time::Duration::from_secs(181)).await;
                tokio::time::resume();
                release.cancel();
                let mut last = first;
                while let Some(frame) = watch.message().await.unwrap() {
                    assert!(frame.sequence >= last.sequence);
                    last = frame;
                }
                assert_eq!(
                    (last.state, last.phase, last.percent),
                    (
                        TaskState::Succeeded.into(),
                        TaskPhase::Done.into(),
                        Some(100)
                    )
                );
                assert_eq!(last.bytes_total, Some(last.bytes_done_total));
                assert_eq!(
                    (last.targets_done, last.targets_known, last.targets_final),
                    (1, 1, true)
                );
            })
    })
    .await
    .unwrap();
    let settled = observe(&service, |s| s.transfers[0].outcome.is_some()).await;
    assert!(
        settled.transfers[0]
            .remote
            .as_ref()
            .unwrap()
            .ready
            .is_some()
    );
    assert_eq!(settled.transfers[0].command_id, command);
    service.close().await.unwrap();
    let job = rpc
        .get_job(JobKey {
            command_id: command,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!((job.state.as_str(), job.attempt), ("completed", Some(1)));
    assert_eq!(media.gets.load(Ordering::SeqCst), 1);
    println!("MAC_REMOTE_WATCH idle_clock_seconds=181 commands=1 http_gets=1 terminal=ready");
    media.close().await;
}

async fn explicit_cancel(client: &Client) {
    let media = Media::open(true).await;
    let service = session(client, None).await;
    let envelope = capture(&media.origin);
    assert_eq!(
        post(&service.connection().await.unwrap(), &envelope)
            .await
            .0,
        202
    );
    tokio::time::timeout(WAIT, media.entered.cancelled())
        .await
        .unwrap();
    let job = service.cancel(&envelope.capture_id).await.unwrap();
    assert_eq!((job.state.as_str(), job.attempt), ("cancelled", Some(1)));
    service.close().await.unwrap();
    media.close().await;
}

async fn remote_window_never_evicts_the_original_receipts(client: &Client) {
    let media = Media::open(false).await;
    let service = session(client, None).await;
    let connection = service.connection().await.unwrap();
    let mut original = Vec::new();
    for _ in 0..trove_host::browser_capture::MAX_TRANSFERS {
        let mut envelope = capture(&media.origin);
        let mut second = envelope.media[0].clone();
        second.url.push_str("?second");
        envelope.media.push(second);
        original.push(envelope.capture_id.clone());
        assert_eq!(post(&connection, &envelope).await.0, 202);
    }
    let full = observe(&service, |s| {
        s.transfers.len() == trove_host::browser_capture::MAX_TRANSFERS
            && !s.accepting
            && s.transfers.iter().all(|t| t.outcome.is_some())
    })
    .await;
    assert_eq!(full.evicted, 0);
    assert!(
        full.transfers
            .iter()
            .all(|t| original.contains(&t.receipt.capture_id) && t.job.is_none())
    );
    assert_ne!(post(&connection, &capture(&media.origin)).await.0, 202);
    assert_eq!(media.gets.load(Ordering::SeqCst), 0);
    assert!(service.close().await.is_err());
    media.close().await;
}

async fn failed_host_enable_drains_before_return(client: &Client) {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let host = trove_host::TroveHost::initialize(browser_capture_support::config(
        &root.path().join("remote"),
    ))
    .await
    .unwrap();
    let result = host
        .enable_remote_browser_capture(
            client,
            RemoteConfig::new(config(None), WRONG_TOKEN).unwrap(),
        )
        .await;
    assert!(result.is_err());
    assert_eq!(client.stats.calls.load(Ordering::SeqCst), 0);
    assert!(!client.lifetime().is_cancelled());
    assert!(
        tokio::time::timeout(WAIT, host.close())
            .await
            .unwrap()
            .is_err()
    );
    client.item_state(auth_support::space()).await.unwrap();

    // Local admission failure obeys the same owned drain before returning Err.
    let local = trove_host::TroveHost::initialize(browser_capture_support::config(
        &root.path().join("local"),
    ))
    .await
    .unwrap();
    assert!(local.enable_browser_capture(config(None)).await.is_err());
    assert!(
        tokio::time::timeout(WAIT, local.close())
            .await
            .unwrap()
            .is_err()
    );
}
