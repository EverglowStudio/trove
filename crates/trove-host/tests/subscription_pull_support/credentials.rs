use super::*;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, UnixListener},
};
use tokio_util::sync::CancellationToken;
use trove_host::subscription_pull::Worker;
use trove_management::{
    api::{
        Account, Mutation, Record, SubscriptionHistoryRequest, SubscriptionRun,
        UpdateSubscriptionRequest, record,
    },
    subscription_pull::{CredentialReady, rpc_error},
};
use weft_ingest::jobs::{FailureKind, JobState};

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn put(management: &Management, account: &str, revision: u64, status: &str) {
    let value = serde_json::json!({"credentials":{"status":status}});
    let saved = management
        .store
        .put_credential(
            account,
            revision,
            serde_json::to_vec(&value).unwrap(),
            &id(),
        )
        .await
        .unwrap();
    assert_eq!(saved.revision, revision + 1);
}

async fn runs(manager: &Management, key: &SubscriptionKey) -> Vec<SubscriptionRun> {
    manager
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .runs
}

async fn enabled(manager: &Management, key: &SubscriptionKey, value: bool) {
    let entry = manager.get_subscription(key.clone()).await.unwrap();
    let mut draft: trove_core::library::catalog::SubscriptionDraft =
        serde_json::from_slice(&entry.draft_json).unwrap();
    draft.config.enabled = value;
    manager
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&draft.config).unwrap(),
            expected_revision: entry.revision,
            ..Default::default()
        })
        .await
        .unwrap();
}

async fn paused(
    manager: &Management,
    jobs: &JobStore,
    key: &SubscriptionKey,
    attempt: u64,
    revision: u64,
) -> JobKey {
    tokio::time::timeout(WAIT, async {
        let mut tick = tokio::time::interval(Duration::from_millis(25));
        loop {
            tick.tick().await;
            let history = runs(manager, key).await;
            let Some(run) = history.first() else { continue };
            let command = JobKey {
                namespace: "trove".into(),
                command_id: run.command_id.clone(),
            };
            let JobRecord::Full(job) = jobs.query(&command).await.unwrap() else {
                panic!("paused job compacted")
            };
            if run.state != "failed" || job.state != JobState::Failed || job.attempt < attempt {
                continue;
            }
            assert_eq!(history.len(), 1);
            assert_eq!(job.attempt, attempt);
            let failure = job.failure.unwrap();
            assert_eq!(failure.kind, FailureKind::Authentication);
            assert_eq!(failure.operation, "subscription_pull");
            assert_eq!(
                failure.detail,
                revision.to_string(),
                "persist the Mac revision from the failed preparation"
            );
            assert!(run.finished_at_ms.is_none());
            let state = manager
                .get_subscription(key.clone())
                .await
                .unwrap()
                .runtime
                .into_option()
                .unwrap();
            assert_eq!(
                state.active_command_id.as_deref(),
                Some(run.command_id.as_str())
            );
            assert_eq!(state.paused_reason.as_deref(), Some("credentials"));
            assert_eq!(state.next_check_at_ms, None);
            assert!(state.checkpoint.is_empty());
            return command;
        }
    })
    .await
    .expect("credential pause on the original command")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a fresh isolated TROVE_TEST_DATABASE_URL PostgreSQL database"]
async fn mac_refresh_reclaims_the_original_failed_command() {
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
    let owner = mac.files().owner();
    let local = mac.management();
    let account = id();
    for service in [&manager, &local] {
        service
            .store
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Account(
                        Account {
                            id: account.clone(),
                            provider: PROVIDER.into(),
                            remote_id: "fixture".into(),
                            label: "Pull account".into(),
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
    }
    put(&manager, &account, 0, "nas-a").await;
    put(&manager, &account, 1, "nas-b").await;
    let file = path.join("fixture.bin");
    let bytes = [49u8; 8192];
    std::fs::write(&file, bytes).unwrap();
    let (nas_plugin_stop, nas_plugin) =
        register(&manager, path.join("n.sock"), &file, false, None).await;
    let gate = path.join("read.sock");
    let reads = UnixListener::bind(&gate).unwrap();
    let (mac_plugin_stop, mac_plugin) =
        register(&local, path.join("m.sock"), &file, true, Some(gate)).await;
    let nas_tls = Tls::new(LIBRARY);
    let mac_tls = Tls::new(MAC_FILES);
    let nas_listener = listen().await;
    let mac_listener = listen().await;
    let mac_addr = mac_listener.local_addr().unwrap();
    let nas_port = nas_listener.local_addr().unwrap().port();
    let receiver = Receiver::new(
        manager.clone(),
        nas.clone(),
        SCOPE.into(),
        owner.identity().into(),
        WORKER,
        mac_tls.client(mac_addr.port()),
    )
    .unwrap();
    let stop = weft_core::CancellationToken::new();
    let server = tokio::spawn(weft_core::lan::serve_lan_service(
        nas_listener,
        weft_core::rpc::configured_service(receiver.register(router(&nas))),
        stop.clone(),
        nas_tls.config(),
    ));
    let mut proxy = AckProxy::start(&nas_tls, nas_port).await;
    let worker_port = proxy.port;
    let client = |port| {
        PullClient::new(
            nas_tls.client(port),
            SCOPE.into(),
            nas.identity().into(),
            WORKER,
        )
        .unwrap()
    };
    let peer = client(nas_port);
    let start = |listener: TcpListener| {
        let worker = Worker::new(
            local.clone(),
            owner.clone(),
            client(worker_port),
            Default::default(),
            1024 * 1024,
        )
        .unwrap();
        let stopping = CancellationToken::new();
        let token = stopping.clone();
        let tls = mac_tls.config();
        (
            stopping,
            tokio::spawn(async move { worker.run(listener, tls, token).await }),
        )
    };
    let (worker_stop, worker) = start(mac_listener);
    assert!(matches!(proxy.event().await, Event::Claim));
    let key = ensure_account(&manager, owner.identity(), "retry", Some(&account)).await;
    manager.start_scheduler(SCOPE);
    let command = paused(&manager, ingest.jobs(), &key, 1, 0).await;
    worker_stop.cancel();
    worker.await.unwrap().unwrap();

    // The NAS has a newer local CAS token even before a second subscription runs.
    put(&manager, &account, 2, "nas-c").await;
    let other = ensure(&manager, owner.identity(), "healthy").await;
    let (worker_stop, worker) = start(TcpListener::bind(mac_addr).await.unwrap());
    compacted(&manager, ingest.jobs(), other).await;
    assert_eq!(paused(&manager, ingest.jobs(), &key, 1, 0).await, command);
    worker_stop.cancel();
    worker.await.unwrap().unwrap();

    let PullClaim::Waiting(wait) = peer.claim("", None).await.unwrap() else {
        panic!("credential wait")
    };
    assert_eq!(
        (
            &wait.command_id,
            &wait.account_id,
            wait.failed_attempt,
            wait.failed_revision
        ),
        (&command.command_id, &account, 1, 0)
    );
    assert!(matches!(
        peer.claim(&wait.command_id, None).await.unwrap(),
        PullClaim::Idle
    ));
    let mut signal = CredentialReady {
        command_id: wait.command_id,
        failed_attempt: 1,
        revision: 0,
    };
    assert_eq!(
        peer.claim("", Some(&signal)).await.err().unwrap().code,
        ErrorCode::Aborted
    );
    put(&local, &account, 0, "expired").await;
    signal.revision = local
        .store
        .credential_state(&account)
        .await
        .unwrap()
        .revision;
    assert_eq!(
        rpc_error(
            manager
                .claim_subscription_pull("other-worker", SCOPE, "", Some(&signal))
                .await
                .err()
                .unwrap()
        )
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        rpc_error(
            manager
                .claim_subscription_pull(owner.identity(), "other-workspace", "", Some(&signal))
                .await
                .err()
                .unwrap()
        )
        .code,
        ErrorCode::Aborted
    );
    enabled(&manager, &key, false).await;
    assert!(matches!(
        peer.claim("", None).await.unwrap(),
        PullClaim::Idle
    ));
    assert_eq!(
        peer.claim("", Some(&signal)).await.err().unwrap().code,
        ErrorCode::Aborted
    );
    enabled(&manager, &key, true).await;
    let PullClaim::Assigned(lost) = peer.claim("", Some(&signal)).await.unwrap() else {
        panic!("ready lease")
    };
    assert_eq!(lost.proof.key, command);
    assert_eq!(lost.proof.attempt, 2);
    assert_eq!(runs(&manager, &key).await[0].state, "running");
    // Recreate a receiver crash after Weft committed the lease but before
    // Management persisted running or the Mac received its reply.
    let updated = db
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("trove_subscription_run_history"))
                .value(Alias::new("state"), "retrying")
                .and_where(Expr::col(Alias::new("command_id")).eq(&command.command_id))
                .and_where(Expr::col(Alias::new("state")).eq("running")),
        )
        .await
        .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    assert!(matches!(
        peer.claim("", None).await.unwrap(),
        PullClaim::Idle
    ));
    expire(&db, &command).await;
    let (worker_stop, worker) = start(TcpListener::bind(mac_addr).await.unwrap());
    let (mut gate, _) = tokio::time::timeout(WAIT, reads.accept())
        .await
        .expect("retried Mac read")
        .unwrap();
    assert_eq!(runs(&manager, &key).await[0].state, "running");
    assert_eq!(
        peer.record(
            &lost.proof,
            &PullUpdate::Failed {
                kind: FailureKind::Authentication,
                credential_revision: Some(99)
            }
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::Aborted
    );
    // Advance SQLite after the provider has received revision 1.
    put(&local, &account, 1, "expired-again").await;
    gate.write_all(&[1]).await.unwrap();
    assert_eq!(paused(&manager, ingest.jobs(), &key, 3, 1).await, command);
    worker_stop.cancel();
    worker.await.unwrap().unwrap();
    signal.revision = 2;
    assert_eq!(
        peer.claim("", Some(&signal)).await.err().unwrap().code,
        ErrorCode::Aborted
    );
    let (worker_stop, worker) = start(TcpListener::bind(mac_addr).await.unwrap());
    assert_eq!(paused(&manager, ingest.jobs(), &key, 4, 2).await, command);
    put(&manager, &account, 3, "nas-d").await;
    let other = ensure(&manager, owner.identity(), "still-healthy").await;
    compacted(&manager, ingest.jobs(), other).await;
    assert_eq!(paused(&manager, ingest.jobs(), &key, 4, 2).await, command);
    worker_stop.cancel();
    worker.await.unwrap().unwrap();
    put(&local, &account, 2, "valid").await;
    let (worker_stop, worker) = start(TcpListener::bind(mac_addr).await.unwrap());
    let done = tokio::time::timeout(WAIT, async {
        let mut tick = tokio::time::interval(Duration::from_millis(25));
        loop {
            tick.tick().await;
            if let JobRecord::Compacted(done) = ingest.jobs().query(&command).await.unwrap() {
                break done;
            }
        }
    })
    .await
    .expect("original command completed and compacted");
    assert_eq!(
        (done.published_files, done.published_bytes),
        (1, bytes.len() as u64)
    );
    let history = runs(&manager, &key).await;
    assert_eq!(history.len(), 1);
    assert_eq!(
        (&history[0].command_id, history[0].state.as_str()),
        (&command.command_id, "completed")
    );
    assert_eq!(
        peer.claim("", Some(&signal)).await.err().unwrap().code,
        ErrorCode::Aborted
    );
    let item = manager
        .get_subscription(key)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(item.checkpoint.as_slice(), b"finished");
    assert!(item.active_command_id.is_none());
    let revoked = ensure_account(&manager, owner.identity(), "revoked", Some(&account)).await;
    check_partial_pull(
        &manager,
        ingest.jobs(),
        revoked,
        "revoked/b",
        ErrorCode::PermissionDenied,
        FailureKind::Provider,
    )
    .await;
    let hash = blake3::hash(&bytes).to_hex().to_string();
    assert_eq!(
        tokio::fs::read(nas.files().unwrap().ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        bytes
    );
    worker_stop.cancel();
    worker.await.unwrap().unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    mac.close().await.unwrap();
    manager.close().await.unwrap();
    plugins.close().await.unwrap();
    nas_plugin_stop.cancel();
    mac_plugin_stop.cancel();
    nas_plugin.await.unwrap().unwrap();
    mac_plugin.await.unwrap().unwrap();
    nas.close().await.unwrap();
    drop(receiver);
    drop(manager);
    drop(ingest);
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    logging.close().await.unwrap();
}
