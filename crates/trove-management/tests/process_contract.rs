#![cfg(unix)]
mod support;
use futures::FutureExt;
use std::time::Duration;
use support::*;
use trove_management::{api::*, rpc};
use weft_plugin_sdk::{CancellationToken, Server};

fn source(remote: &str) -> Source {
    Source {
        id: id(),
        workspace_id: "contract".into(),
        provider: "management-fixture".into(),
        remote_id: remote.into(),
        label: "fixture".into(),
        entry_name: "fixture.bin".into(),
        enabled: true,
        ..Default::default()
    }
}

fn submit(source: &Source) -> Submit {
    Submit {
        command_id: id(),
        source_id: source.id.clone(),
        artifact: "v1".into(),
        max_file_bytes: 1024 * 1024,
        ..Default::default()
    }
}

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_and_cli_import_real_plugin_bytes_and_reopen_mapping() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let source = source("file");
    let command = mutation(source.clone());
    let bytes = serde_json::to_vec(&command).unwrap();
    let written = h.cli(&["mutate"], &bytes).await;
    assert!(
        written.status.success(),
        "{}",
        String::from_utf8_lossy(&written.stderr)
    );
    let receipt: Receipt = serde_json::from_slice(&written.stdout).unwrap();
    let duplicate = client.mutate(command).await.unwrap().into_owned();
    assert!(duplicate.duplicate);
    assert_eq!(receipt.sequence, duplicate.sequence);
    let submit = submit(&source);
    assert_eq!(
        client
            .submit_job(submit.clone())
            .await
            .unwrap()
            .into_owned()
            .state,
        "pending"
    );
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    drop(execution); // Only the observer disappears; the real byte/SQL task runs.
    let completed = tokio::time::timeout(
        Duration::from_secs(15),
        h.management.wait(&submit.command_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            completed.state.as_str(),
            completed.published_files,
            completed.published_bytes
        ),
        ("completed", 1, CONTENT.len() as u64)
    );
    let mappings = client
        .list_mappings(MappingPage {
            command_id: submit.command_id.clone(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(mappings.mappings.len(), 1);
    let item_id = mappings.mappings[0].item_id.clone();
    assert_eq!(
        uuid::Uuid::parse_str(&item_id).unwrap().to_string(),
        item_id
    );
    let space = weft_storage::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "contract".into(),
    };
    let fact = h
        .platform
        .item_local_file(&space, &item_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
    assert_eq!(fact.verified_bytes, CONTENT.len() as u64);
    let target = h
        .ingest
        .jobs()
        .targets(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: submit.command_id.clone(),
            },
            "",
            1,
        )
        .await
        .unwrap()
        .remove(0);
    let hash = target.intent.unwrap().file.unwrap().hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    let listing = h.cli(&["job", "mappings", &submit.command_id], &[]).await;
    assert!(listing.status.success());
    assert!(
        String::from_utf8(listing.stdout)
            .unwrap()
            .contains(&item_id)
    );
    let denied = client
        .get_with_options(
            Key {
                kind: "source".into(),
                id: source.id.clone(),
                ..Default::default()
            },
            connectrpc::client::CallOptions::default().with_header("x-weft-pair", "remote"),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code, connectrpc::ErrorCode::PermissionDenied);
    drop(client);
    h.management.close().await.unwrap();
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    let url = h.url.clone();
    let root = h.root;
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    let platform = weft_storage::Store::open(&url).await.unwrap();
    let store = trove_management::ManagementStore::open(&platform)
        .await
        .unwrap();
    assert_eq!(
        store
            .get(Key {
                kind: "source".into(),
                id: source.id,
                ..Default::default()
            })
            .await
            .unwrap()
            .revision,
        1
    );
    let durable = weft_ingest::JobStore::new(&platform)
        .target(
            &weft_ingest::JobKey {
                namespace: "trove".into(),
                command_id: submit.command_id,
            },
            &mappings.mappings[0].target_key,
        )
        .await
        .unwrap();
    assert_eq!(durable.item_id.as_deref(), Some(item_id.as_str()));
    drop(store);
    platform.close().await.unwrap();
    drop(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failures_reuse_one_error_id_and_cli_never_echoes_provider_text() {
    let h = Harness::open().await;
    let source = source("auth-failure");
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let submit = submit(&source);
    h.management.submit(submit.clone()).await.unwrap();
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    let first = execution.wait().await.unwrap_err();
    let second = h.management.wait(&submit.command_id).await.unwrap_err();
    assert_eq!(first.id, second.id);
    let output = h.cli(&["job", "wait", &submit.command_id], &[]).await;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(&first.id));
    assert!(!stderr.contains("fixture authentication rejected"));
    assert_eq!(h.management.close().await.unwrap_err().id, first.id);
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    let log = std::fs::read_to_string(h.root.path().join("logs/host.jsonl")).unwrap();
    assert_eq!(
        log.lines().filter(|line| line.contains(&first.id)).count(),
        1
    );
    assert!(log.contains("fixture authentication rejected"));
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cancel_drains_provider_and_prevents_publication() {
    let h = Harness::open().await;
    let source = source("blocked");
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let submit = submit(&source);
    h.management.submit(submit.clone()).await.unwrap();
    let execution = h.management.start(start(&submit.command_id)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        h.management.cancel(&submit.command_id).await.unwrap().state,
        "cancelled"
    );
    assert_eq!(execution.wait().await.unwrap().published_files, 0);
    assert!(
        h.management
            .mappings(MappingPage {
                command_id: submit.command_id,
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .mappings
            .is_empty()
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    h.management.close().await.unwrap();
    h.transport_stop.cancel();
    h.server.abort();
    let _ = h.server.await;
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    drop(h.management);
    drop(h.ingest);
    std::sync::Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_job_cancel_finishes_while_two_real_provider_slots_stay_occupied() {
    let h = Harness::open().await;
    let source = source("blocked");
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let mut running = Vec::new();
    for _ in 0..2 {
        let request = submit(&source);
        h.management.submit(request.clone()).await.unwrap();
        let execution = h
            .management
            .start(start(&request.command_id))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), h.events.accept())
            .await
            .unwrap()
            .unwrap();
        running.push((request.command_id, execution));
    }
    route_counts(&h, 2, 0).await;
    let request = submit(&source);
    h.management.submit(request.clone()).await.unwrap();
    let execution = h
        .management
        .start(start(&request.command_id))
        .await
        .unwrap();
    route_counts(&h, 2, 1).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let cancelled = tokio::time::timeout(
        Duration::from_secs(5),
        client.cancel_job(JobKey {
            command_id: request.command_id.clone(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .into_owned();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!((cancelled.attempt, cancelled.published_files), (0, 0));
    assert_eq!(cancelled, execution.wait().await.unwrap());
    assert_eq!(
        cancelled,
        h.management.wait(&request.command_id).await.unwrap()
    );
    assert_eq!(
        cancelled,
        h.management.cancel(&request.command_id).await.unwrap()
    );
    route_counts(&h, 2, 0).await;
    for (id, execution) in &running {
        assert!(execution.wait().now_or_never().is_none());
        assert_eq!(h.management.job(id).await.unwrap().state, "running");
    }
    assert!(
        h.management
            .mappings(MappingPage {
                command_id: request.command_id.clone(),
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .mappings
            .is_empty()
    );
    for (id, execution) in running {
        let cancelled = h.management.cancel(&id).await.unwrap();
        assert_eq!(cancelled, execution.wait().await.unwrap());
        assert_eq!(cancelled.published_files, 0);
    }
    drop(client);
    assert!(h.finish().await.is_none());
}
