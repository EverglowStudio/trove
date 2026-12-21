//! Run the existing gated SDK provider through the production NAS scheduler.
use super::{NasHost, WAIT, catch_up, dated_files, id, imported_day, read_entry, support};
use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
    },
    views::ViewTarget,
};
use trove_management::{api::*, rpc};
use weft_core::{items::LocalFileStatus, service::Owner};
use weft_file_cache::{FileCache, ReadPeer};

const PLUGIN: &str = "management-fixture";
pub(super) fn samples() -> [(&'static str, &'static [u8]); 2] {
    [
        (
            "file-z",
            b"real provider fixture bytes through Connect, disk, CAS and Item",
        ),
        (
            "file-a",
            b"next provider fixture bytes through Connect, disk, CAS and Item",
        ),
    ]
}

pub(super) async fn register(nas: &NasHost, root: &Path) -> UnixListener {
    let rpc = rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    let wrapper = root.join("subscription-provider");
    support::write(
        &wrapper,
        b"#!/bin/sh\nexec \"$TROVE_FIXTURE_PLUGIN\" --exact fixture_plugin --ignored --nocapture\n",
    );
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("reads.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    rpc.register_plugin(PluginRegistration {
        plugin_id: PLUGIN.into(),
        artifact: "v1".into(),
        executable: wrapper.to_str().unwrap().into(),
        env: [
            (
                "TROVE_FIXTURE_PLUGIN".into(),
                std::env::var("TROVE_TEST_MANAGEMENT_PLUGIN")
                    .expect("build the process_contract SDK fixture"),
            ),
            (
                "TROVE_FIXTURE_EVENTS".into(),
                socket.to_str().unwrap().into(),
            ),
        ]
        .into_iter()
        .collect(),
        ..Default::default()
    })
    .await
    .unwrap();
    listener
}

async fn prepare(
    rpc: &rpc::UnixClient,
    node: &str,
    workspace: &str,
) -> (SubscriptionKey, u64, SubscriptionConfig) {
    let account = id();
    rpc.mutate(Mutation {
        command_id: id(),
        record: Some(Record {
            value: Some(record::Value::Account(
                Account {
                    id: account.clone(),
                    provider: PLUGIN.into(),
                    remote_id: "test-account".into(),
                    label: "Sample".into(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    })
    .await
    .unwrap();
    rpc.put_credential(CredentialWrite {
        account_id: account.clone(),
        command_id: id(),
        context_json: br#"{"credentials":{"status":"valid"}}"#.to_vec(),
        ..Default::default()
    })
    .await
    .unwrap();
    let mut draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Sample room".into(),
        source_provider: PLUGIN.into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: "ordinary-paged".into(),
        },
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: node.into(),
            parent_item_id: None,
            account_ref: Some(account),
            route_policy: SubscriptionRoute::Direct,
            filters: Default::default(),
            initial_window: None,
        },
    };
    let entry = rpc
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: workspace.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let rev = entry.revision;
    let key = entry.key.into_option().unwrap();
    rpc.seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
        key: Some(key.clone()).into(),
        checkpoint: b"previous".to_vec(),
        ..Default::default()
    })
    .await
    .unwrap();
    draft.config.enabled = true;
    (key, rev, draft.config)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn observe(
    nas: &NasHost,
    replica: &Library,
    mac: &Owner,
    view: &str,
    peer: &ReadPeer,
    root: &Path,
    events: UnixListener,
    finder_folder: Option<(&Path, &super::finder::Volume)>,
) {
    let workspace = replica.space().workspace_id;
    let library = Library::local(nas.owner(), &workspace);
    let rpc = rpc::connect(&nas.endpoints().unwrap().management_socket)
        .await
        .unwrap();
    let (key, rev, config) = prepare(&rpc, nas.owner().identity(), &workspace).await;
    let mut finder = match finder_folder {
        Some((folder, volume)) => Some(
            super::finder::Observer::open(root, folder, volume, nas, &key)
                .await
                .unwrap(),
        ),
        None => None,
    };
    let started = std::time::Instant::now();
    rpc.update_subscription(UpdateSubscriptionRequest {
        key: Some(key.clone()).into(),
        command_id: id(),
        config_json: serde_json::to_vec(&config).unwrap(),
        expected_revision: rev,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut held = BTreeMap::new();
    for _ in 0..2 {
        let (mut stream, _) = tokio::time::timeout(WAIT, events.accept())
            .await
            .unwrap()
            .unwrap();
        let marker = stream.read_u8().await.unwrap();
        assert!(held.insert(marker, stream).is_none());
    }
    let state = rpc
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned()
        .runtime
        .into_option()
        .unwrap();
    let command = state.active_command_id.unwrap();
    let mut names = Vec::new();
    let mut first_day = None;
    for (index, ((source, body), gate)) in samples().into_iter().zip(*b"ml").enumerate() {
        let file_id = tokio::time::timeout(WAIT, async {
            let mut changes = nas.owner().changes();
            loop {
                changes.borrow_and_update().as_ref().unwrap();
                let mappings = rpc
                    .list_mappings(MappingPage {
                        command_id: command.clone(),
                        limit: 16,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .into_owned();
                if let Some(target) = mappings
                    .mappings
                    .into_iter()
                    .find(|m| m.remote_id == source)
                {
                    return target.item_id;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .expect("target publication missing");
        let day = imported_day(&nas.owner(), &library, &file_id).await;
        catch_up(mac, replica, library.state().await.unwrap().applied_version).await;
        let entries = dated_files(replica, view, &day).await;
        let name = format!("fx.Sample room {source}.bin");
        names.push(name.clone());
        let entry = entries
            .iter()
            .find(|e| e.name == name)
            .expect("missing subscribed file");
        assert!(matches!(&entry.target, ViewTarget::File { item } if item.id == file_id));
        assert!(!entries.iter().any(|e| e.name.ends_with("file-m.bin")));
        if index == 0 {
            assert!(!entries.iter().any(|e| e.name.ends_with("file-a.bin")));
            first_day = Some(day.clone());
        } else if first_day.as_ref() == Some(&day) {
            assert!(entries.iter().any(|e| e.name == names[0]));
        }
        let cold = mac.item_file_state(replica.space(), file_id).await.unwrap();
        assert_eq!(
            (cold.status, cold.verified_bytes),
            (LocalFileStatus::Missing, 0)
        );
        let cache = FileCache::open(
            root.join(format!("observation-{index}")),
            Default::default(),
        )
        .unwrap();
        read_entry(&cache, peer, entry, body).await;
        cache.close().await.unwrap();
        let job = rpc
            .get_job(JobKey {
                command_id: command.clone(),
                workspace_id: Some(workspace.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert_eq!(
            (job.state.as_str(), job.published_files),
            ("running", index as u64 + 1)
        );
        assert!(job.targets >= 3);
        eprintln!(
            "replica date-type/{day}/other/{name}: cold-read {} bytes at the verified BLAKE3 version, job {} published {}/3 at {} ms",
            body.len(),
            job.state,
            job.published_files,
            started.elapsed().as_millis()
        );
        if let Some(finder) = finder.as_mut() {
            finder.sample(index, &command).await.unwrap();
        }
        held.remove(&gate).unwrap().write_u8(b'+').await.unwrap();
    }
    let run = tokio::time::timeout(WAIT, async {
        let mut poll = tokio::time::interval(Duration::from_millis(50));
        loop {
            poll.tick().await;
            let runs = rpc
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(key.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
                .runs;
            if let Some(run) = runs
                .into_iter()
                .find(|r| r.command_id == command && r.finished_at_ms.is_some())
            {
                return run;
            }
        }
    })
    .await
    .expect("subscription did not settle");
    assert_eq!((run.state.as_str(), run.published), ("completed", 3));
    assert_eq!(run.previous_checkpoint, b"previous");
    assert_eq!(run.committed_checkpoint, [230, 0]);
    eprintln!(
        "subscription settled with three media at {} ms",
        started.elapsed().as_millis()
    );
}
