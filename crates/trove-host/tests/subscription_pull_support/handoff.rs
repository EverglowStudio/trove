//! Management commands use each node's local IPC. Only Catalog Items cross the Pair.
use super::*;
use tokio::{io::AsyncWriteExt, net::UnixListener};
use trove_core::library::catalog::{SubscriptionConfig, SubscriptionDraft};
use trove_host::subscription_pull::Worker;
use trove_management::{
    api::{SubscriptionHistoryRequest, SubscriptionRuntimeState, UpdateSubscriptionRequest},
    rpc::{self, UnixClient},
};

fn update(
    key: &SubscriptionKey,
    expected_revision: u64,
    config: &SubscriptionConfig,
) -> UpdateSubscriptionRequest {
    UpdateSubscriptionRequest {
        key: Some(key.clone()).into(),
        command_id: uuid::Uuid::now_v7().to_string(),
        config_json: serde_json::to_vec(config).unwrap(),
        expected_revision,
        ..Default::default()
    }
}

async fn config_when(
    client: &UnixClient,
    key: &SubscriptionKey,
    matches: impl Fn(&SubscriptionConfig) -> bool,
) -> (SubscriptionConfig, SubscriptionRuntimeState, u64) {
    tokio::time::timeout(WAIT, async {
        let mut tick = tokio::time::interval(Duration::from_millis(40));
        loop {
            tick.tick().await;
            match client.get_subscription(key.clone()).await {
                Ok(entry) => {
                    let entry = entry.into_owned();
                    let draft: SubscriptionDraft =
                        serde_json::from_slice(&entry.draft_json).unwrap();
                    if matches(&draft.config) {
                        return (
                            draft.config,
                            entry.runtime.into_option().unwrap(),
                            entry.revision,
                        );
                    }
                }
                Err(error) if error.code == ErrorCode::NotFound => {}
                Err(error) => panic!("read paired subscription: {error}"),
            }
        }
    })
    .await
    .expect("paired catalog config converged")
}

async fn invalid_envelope_is_quarantined_before_checkpoint(
    manager: &Management,
    jobs: &JobStore,
    node: &str,
) {
    let key = ensure(manager, node, "malformed").await;
    // Unlike a repairable projection error, an immutable bad envelope must
    // leave a durable rejection and release the command, even after compaction.
    let job = compacted(manager, jobs, key.clone()).await;
    let JobRecord::Compacted(done) = jobs.query(&job).await.unwrap() else {
        panic!("missing retained completion")
    };
    assert_eq!(
        (done.targets, done.published_files, done.published_bytes),
        (2, 1, 8192)
    );
    let rejected = manager
        .store
        .list_projection_quarantines_for_command(SCOPE, PROVIDER, &job.command_id)
        .await
        .unwrap();
    let [rejection] = rejected.as_slice() else {
        panic!("expected one durable quarantine")
    };
    assert_eq!(rejection.source_id, "malformed/file.bin");
    assert_eq!(rejection.source_version, "v1");
    assert_eq!(
        rejection.error_code,
        ErrorCode::InvalidArgument.grpc_code() as i32
    );
    let history = manager
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let [run] = history.runs.as_slice() else {
        panic!("expected a single settled command")
    };
    assert_eq!(run.command_id, job.command_id);
    assert_eq!(run.state, "completed");
    assert!(run.error.is_none() && run.finished_at_ms.is_some());
    assert_eq!(run.committed_checkpoint, b"finished");
    let ext = manager
        .store
        .read_subscription_ext(SCOPE, PROVIDER, &key.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(ext.quarantined_targets.contains_key("malformed/file.bin"));
    let runtime = manager
        .get_subscription(key)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert!(runtime.active_command_id.is_none());
    assert!(runtime.retry_keys.is_empty());
    assert_eq!(runtime.checkpoint, run.committed_checkpoint);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a fresh isolated TROVE_TEST_DATABASE_URL PostgreSQL database"]
async fn paired_updates_and_reassignment_drain_a_file_only_mac_pull() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let path = root.path();
    let Nodes {
        db,
        nas,
        ingest,
        plugins,
        logging,
        manager,
        mac,
    } = Nodes::open(path).await;
    let mac_owner = mac.files().owner();
    let file = path.join("source.bin");
    let bytes = [47u8; 8192];
    std::fs::write(&file, bytes).unwrap();
    let gate = path.join("read.sock");
    let reads = UnixListener::bind(&gate).unwrap();
    let (nas_plugin_stop, nas_plugin) =
        register(&manager, path.join("nas-plugin.sock"), &file, false, None).await;
    let (mac_plugin_stop, mac_plugin) = register(
        &mac.management(),
        path.join("mac-plugin.sock"),
        &file,
        true,
        Some(gate),
    )
    .await;
    let nas_tls = Tls::new(LIBRARY);
    let mac_tls = Tls::new(MAC_FILES);
    let nas_listener = listen().await;
    let mac_listener = listen().await;
    let nas_port = nas_listener.local_addr().unwrap().port();
    let receiver = Receiver::new(
        manager.clone(),
        nas.clone(),
        SCOPE.into(),
        mac_owner.identity().into(),
        WORKER,
        mac_tls.client(mac_listener.local_addr().unwrap().port()),
    )
    .unwrap();
    let stop = weft_core::CancellationToken::new();
    let nas_server = tokio::spawn(weft_core::lan::serve_lan_service(
        nas_listener,
        weft_core::rpc::configured_service(receiver.register(router(&nas))),
        stop.clone(),
        nas_tls.config(),
    ));
    nas_tls.pair(&mac_owner, nas_port).await;
    let control_stop = tokio_util::sync::CancellationToken::new();
    let local_rpc = |management, name: &str| {
        let socket = path.join(name);
        let listener = UnixListener::bind(&socket).unwrap();
        (
            socket,
            tokio::spawn(rpc::serve_local(management, listener, control_stop.clone())),
        )
    };
    let (mac_socket, mac_server) = local_rpc(mac.management(), "mac.sock");
    let (nas_socket, nas_ipc) = local_rpc(manager.clone(), "nas.sock");
    let mac_client = rpc::connect(mac_socket).await.unwrap();
    let nas_client = rpc::connect(nas_socket).await.unwrap();
    manager.start_scheduler(SCOPE);
    let key = ensure(&manager, mac_owner.identity(), "root").await;
    let pull = || {
        PullClient::new(
            nas_tls.client(nas_port),
            SCOPE.into(),
            nas.identity().into(),
            WORKER,
        )
        .unwrap()
    };
    let client = pull();
    let first = claim(&client).await;
    assert_eq!(first.subscription_id, key.item_id);
    assert_eq!(first.proof.attempt, 1);
    expire(&db, &first.proof.key).await;
    assert_eq!(
        client.heartbeat(&first.proof).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let worker = Worker::new(
        mac.management(),
        mac_owner.clone(),
        pull(),
        Default::default(),
        1024 * 1024,
    )
    .unwrap();
    let worker_stop = control_stop.clone();
    let worker = tokio::spawn(async move {
        worker
            .run(mac_listener, mac_tls.config(), worker_stop)
            .await
    });
    let (mut release, _) = tokio::time::timeout(WAIT, reads.accept())
        .await
        .unwrap()
        .unwrap();
    let JobRecord::Full(active) = ingest.jobs().query(&first.proof.key).await.unwrap() else {
        panic!("active file read")
    };
    assert_eq!(active.attempt, 2);

    let (mut config, local, rev) = config_when(&mac_client, &key, |c| c.enabled).await;
    assert!(local.active_command_id.is_none());
    config.enabled = false;
    config.interval_secs += 1;
    mac_client
        .update_subscription(update(&key, rev, &config))
        .await
        .unwrap();
    let (_, active, rev) = config_when(&nas_client, &key, |c| c == &config).await;
    assert_eq!(
        active.active_command_id.as_ref(),
        Some(&first.proof.key.command_id)
    );
    let mut reassigned = config.clone();
    reassigned.execution_node_id = nas.identity().into();
    for client in [&mac_client, &nas_client] {
        let error = client
            .update_subscription(update(&key, rev, &reassigned))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Aborted);
    }
    let local_history = mac_client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(local_history.runs.is_empty());
    config.interval_secs += 1;
    let rev = nas_client
        .update_subscription(update(&key, rev, &config))
        .await
        .unwrap()
        .into_owned()
        .revision;
    let (_, local, _) = config_when(&mac_client, &key, |c| c == &config).await;
    assert!(local.active_command_id.is_none());
    release.write_all(&[1]).await.unwrap();
    drop(release);

    let job = compacted(&manager, ingest.jobs(), key.clone()).await;
    assert_eq!(job, first.proof.key);
    let JobRecord::Compacted(done) = ingest.jobs().query(&job).await.unwrap() else {
        panic!("retained completion")
    };
    assert_eq!(
        (done.targets, done.published_files, done.published_bytes),
        (3, 2, 16_384)
    );
    let history = nas_client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let [run] = history.runs.as_slice() else {
        panic!("one subscription occurrence")
    };
    assert_eq!(run.command_id, job.command_id);
    assert_eq!(run.state, "completed");
    assert!(run.finished_at_ms.is_some());
    assert!(run.error.is_none());
    assert_eq!((run.discovered, run.published, run.failed), (2, 2, 0));
    assert_eq!(run.committed_checkpoint, b"finished");
    let (_, drained, _) = config_when(&nas_client, &key, |c| c == &config).await;
    assert!(drained.active_command_id.is_none());
    assert_eq!(drained.checkpoint, run.committed_checkpoint);
    let mut items = std::collections::BTreeSet::new();
    for id in ["root/one.bin", "root/two.bin"] {
        let file = source(&entry(id, bytes.len() as u64));
        assert!(file.public_metadata.is_empty());
        let object = ingest
            .jobs()
            .publication_object(&weft_ingest::jobs::PublicationRef {
                target_key: file.key(),
                ..done.root.clone()
            })
            .await
            .unwrap()
            .unwrap();
        assert!(items.insert(object.item_id.clone()));
        let actual = nas
            .item_get_file_meta(GetItem {
                space: first.request.space.clone(),
                item_id: object.item_id,
            })
            .await
            .unwrap();
        assert_eq!(actual.hash, blake3::hash(&bytes).to_hex().as_str());
        assert_eq!(
            tokio::fs::read(nas.files().unwrap().ready_path(&actual.hash).await.unwrap())
                .await
                .unwrap(),
            bytes
        );
    }

    reassigned.interval_secs = config.interval_secs;
    assert_eq!(
        mac_client
            .update_subscription(update(&key, rev, &reassigned))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    nas_client
        .update_subscription(update(&key, rev, &reassigned))
        .await
        .unwrap();
    let (_, local, _) = config_when(&mac_client, &key, |c| c == &reassigned).await;
    assert!(local.active_command_id.is_none());
    invalid_envelope_is_quarantined_before_checkpoint(
        &manager,
        ingest.jobs(),
        mac_owner.identity(),
    )
    .await;
    drop((mac_client, nas_client, client));
    control_stop.cancel();
    stop.cancel();
    worker.await.unwrap().unwrap();
    nas_server.await.unwrap().unwrap();
    nas_ipc.await.unwrap().unwrap();
    mac_server.await.unwrap().unwrap();
    mac.close().await.unwrap();
    manager.close().await.unwrap();
    plugins.close().await.unwrap();
    mac_plugin_stop.cancel();
    nas_plugin_stop.cancel();
    nas_plugin.await.unwrap().unwrap();
    mac_plugin.await.unwrap().unwrap();
    nas.close().await.unwrap();
    drop(receiver);
    drop(manager);
    drop(ingest);
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    logging.close().await.unwrap();
}
