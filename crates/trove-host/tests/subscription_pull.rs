#![cfg(all(unix, feature = "nas"))]
//! Real subscription admission, a Mac SQLite owner and an isolated PostgreSQL
//! publisher with independently authenticated HTTPS control and file services.
#[cfg(target_os = "macos")]
#[path = "subscription_pull_support/credentials.rs"]
mod credentials;
#[path = "subscription_pull_support/deletion.rs"]
mod deletion;
#[path = "subscription_pull_support/handoff.rs"]
mod handoff;
#[path = "subscription_pull_support/mod.rs"]
mod support;
use std::{sync::Arc, time::Duration};
use support::*;
use trove_host::subscription_pull::{Assignment, PullClient, Receiver};
use trove_management::{
    Management,
    api::{EnsureSubscriptionRequest, SubscriptionKey},
    subscription_pull::{PullClaim, PullUpdate, PullWork},
};
use weft_core::{
    ConnectError, ErrorCode,
    files::FileStore,
    items::{GetItem, ItemFile},
};
use weft_ingest::jobs::{JobKey, JobRecord, JobStore};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn ensure(management: &Management, node: &str, root: &str) -> SubscriptionKey {
    ensure_account(management, node, root, None).await
}

async fn ensure_account(
    management: &Management,
    node: &str,
    root: &str,
    account: Option<&str>,
) -> SubscriptionKey {
    let draft = serde_json::json!({
        "kind": "collection", "title": root, "external_id": {"namespace":"subscription", "value":root},
        "source_provider": PROVIDER, "config": {
            "enabled":true, "interval_secs":86400, "route_policy":"direct",
            "execution_node_id":node, "parent_item_id":null, "account_ref":account
        }
    });
    management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: uuid::Uuid::now_v7().to_string(),
            workspace_id: SCOPE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap()
}

async fn claim(client: &PullClient) -> Assignment {
    tokio::time::timeout(WAIT, async {
        loop {
            if let PullClaim::Assigned(a) = client.claim("", None).await.unwrap() {
                return a;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("assigned job")
}

#[cfg(target_os = "macos")]
async fn check_partial_pull(
    manager: &Management,
    jobs: &JobStore,
    partial: SubscriptionKey,
    denied_file: &str,
    expected_code: ErrorCode,
    expected_kind: weft_ingest::jobs::FailureKind,
) {
    let run = tokio::time::timeout(WAIT, async {
        loop {
            let history = manager
                .list_subscription_runs(trove_management::api::SubscriptionHistoryRequest {
                    key: Some(partial.clone()).into(),
                    limit: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = history
                .runs
                .into_iter()
                .find(|r| r.finished_at_ms.is_some())
            {
                break run;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("partially published Mac pull settled on NAS");
    assert_eq!((&*run.state, run.published, run.failed), ("failed", 2, 1));
    assert_eq!(run.committed_checkpoint, [0xff, 1]);
    let runtime = manager
        .get_subscription(partial)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(runtime.checkpoint, run.committed_checkpoint);
    assert_eq!(runtime.retry_keys, [denied_file]);
    assert!(runtime.paused_reason.is_none());
    let key = JobKey {
        namespace: "trove".into(),
        command_id: run.command_id,
    };
    let files = jobs.targets(&key, "", 16).await.unwrap();
    assert_eq!(
        files
            .iter()
            .filter(|f| f.projected && f.publication.is_some())
            .count(),
        2
    );
    let failed = files.iter().find(|f| f.source.id == denied_file).unwrap();
    assert!(failed.publication.is_none() && !failed.projected);
    let failure = failed.failure.as_ref().unwrap();
    assert_eq!(failure.kind, expected_kind);
    assert_eq!(failure.detail, expected_code.as_str());
}

async fn expire(db: &Store, key: &JobKey) {
    let result = db
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("lease_until_ms"), 0_i64)
                .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
        )
        .await
        .unwrap();
    assert_eq!(result.rows_affected(), 1);
}

async fn compacted(
    management: &Management,
    ingest: &JobStore,
    subscription: SubscriptionKey,
) -> JobKey {
    let mut last_state = None;
    let result = tokio::time::timeout(WAIT, async {
        loop {
            let history = management
                .list_subscription_runs(trove_management::api::SubscriptionHistoryRequest {
                    key: Some(subscription.clone()).into(),
                    limit: 5,
                    ..Default::default()
                })
                .await
                .unwrap();
            if let Some(run) = history.runs.first() {
                let key = JobKey {
                    namespace: "trove".into(),
                    command_id: run.command_id.clone(),
                };
                match ingest.query(&key).await.unwrap() {
                    JobRecord::Compacted(_) => return key,
                    JobRecord::Compacting(_) => {}
                    JobRecord::CompactingUnsuccessful(_) | JobRecord::CompactedUnsuccessful(_) => {
                        panic!("subscription run compacted unsuccessfully: {:?}", run.error);
                    }
                    JobRecord::Full(job) => {
                        last_state = Some((
                            run.state.clone(),
                            job.state,
                            job.attempt,
                            job.targets,
                            job.published_files,
                        ));
                    }
                }
                assert_ne!(run.state, "failed", "subscription failed: {:?}", run.error);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    result.unwrap_or_else(|_| {
        panic!(
            "subscription {} failed to compact: {last_state:?}",
            subscription.item_id
        )
    })
}

#[cfg(target_os = "macos")]
#[tokio::test]
#[ignore = "SDK subprocess started by the Mac daemon"]
async fn assigned_sdk_provider() {
    run_provider().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated TROVE_TEST_DATABASE_URL PostgreSQL database"]
async fn assigned_mac_delivers_over_tls_and_replays_after_expiry_and_compaction() {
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
    let file = path.join("authorized-file.bin");
    let bytes: Vec<_> = (0..730_091).map(|i| (i % 251) as u8).collect();
    std::fs::write(&file, &bytes).unwrap();
    let (ps1, p1) = register(&manager, path.join("nas-plugin.sock"), &file, false, None).await;
    #[cfg(not(target_os = "macos"))]
    let (ps2, p2) = register(
        &mac.management(),
        path.join("mac-plugin.sock"),
        &file,
        true,
        None,
    )
    .await;
    let nas_tls = Tls::new(LIBRARY);
    let mac_tls = Tls::new(MAC_FILES);
    let nas_listen = listen().await;
    let mac_listen = listen().await;
    let mac_addr = mac_listen.local_addr().unwrap();
    let nas_port = nas_listen.local_addr().unwrap().port();
    let receiver = Receiver::new(
        manager.clone(),
        nas.clone(),
        SCOPE.into(),
        mac_owner.identity().into(),
        WORKER,
        mac_tls.client(mac_addr.port()),
    )
    .unwrap();
    let nas_stop = weft_core::CancellationToken::new();
    let nas_server = tokio::spawn(weft_core::lan::serve_lan_service(
        nas_listen,
        weft_core::rpc::configured_service(receiver.register(router(&nas))),
        nas_stop.clone(),
        nas_tls.config(),
    ));
    let client = |token: &str| {
        PullClient::new(
            nas_tls.client(nas_port),
            SCOPE.into(),
            nas.identity().into(),
            token,
        )
        .unwrap()
    };
    let denied = client("other-capability-0123456789abcdef0123456789abcdef")
        .claim("", None)
        .await;
    assert!(matches!(
        denied,
        Err(ConnectError {
            code: ErrorCode::PermissionDenied,
            ..
        })
    ));
    let allowed = client(WORKER);
    let original = ensure(&manager, mac_owner.identity(), "manual").await;
    let other = ensure(&manager, "other-mac", "outside").await;
    manager.start_scheduler(SCOPE);
    let first = claim(&allowed).await;
    assert_eq!(first.subscription_id, original.item_id);
    assert!(matches!(
        allowed.claim("", None).await.unwrap(),
        PullClaim::Idle
    ));
    allowed.heartbeat(&first.proof).await.unwrap();
    let mut foreign = first.proof.clone();
    foreign.key.command_id = tokio::time::timeout(WAIT, async {
        loop {
            let runtime = manager
                .get_subscription(other.clone())
                .await
                .unwrap()
                .runtime
                .into_option()
                .unwrap();
            if let Some(command) = runtime.active_command_id {
                return command;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("other Mac has an admitted command");
    assert_eq!(
        allowed.heartbeat(&foreign).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    let mut forged = first.proof.clone();
    forged.token = "0".repeat(64);
    assert!(allowed.heartbeat(&forged).await.is_err());
    let src = source(&entry("manual", bytes.len() as u64));
    allowed
        .record(&first.proof, &PullUpdate::Root(src.clone()))
        .await
        .unwrap();
    assert!(matches!(
        allowed.next(&first.proof).await.unwrap(),
        PullWork::Directory { .. }
    ));
    let child = source(&entry("manual/part.bin", bytes.len() as u64));
    allowed
        .record(
            &first.proof,
            &PullUpdate::Page {
                directory: src.key(),
                cursor: vec![],
                next_cursor: vec![],
                targets: vec![child.clone()],
                checkpoints: vec![],
                candidate_checkpoint: b"manual-finished".to_vec(),
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();
    let PullWork::File {
        target,
        parent_item_id,
        name,
    } = allowed.next(&first.proof).await.unwrap()
    else {
        panic!("expected a file")
    };
    allowed
        .record(&first.proof, &PullUpdate::Resolved(target.clone()))
        .await
        .unwrap();
    let stage = FileStore::open(path.join("mac-staged-cas")).unwrap();
    let verified = stage.import_file(&file).unwrap();
    let delivery = first.file_delivery(
        &target,
        parent_item_id,
        name,
        ItemFile {
            hash: verified.hash.clone(),
            size: verified.size,
            media_type: "application/octet-stream".into(),
        },
    );
    let mac_stop = weft_core::CancellationToken::new();
    let staged_hash = verified.hash.clone();
    let rpc_hash = staged_hash.clone();
    let ticket_hash = staged_hash.clone();
    let staged_access = weft_core::lan::LanFileAccess::with_authorizers(
        stage.clone(),
        Arc::new(move |_ctx, hash| {
            let allowed = hash == rpc_hash;
            Box::pin(async move {
                if allowed {
                    Ok(Some("staged-fixture".into()))
                } else {
                    Err(weft_core::ConnectError::permission_denied(
                        "blob is not staged for this fixture",
                    ))
                }
            })
        }),
        Arc::new(move |hash, scope| {
            let allowed = hash == ticket_hash && scope == Some("staged-fixture");
            Box::pin(async move { allowed })
        }),
    );
    let mac_server = tokio::spawn(weft_core::lan::serve_lan_service(
        mac_listen,
        weft_core::rpc::configured_service(router(&mac_owner)),
        mac_stop.clone(),
        mac_tls.config().with_files(staged_access),
    ));
    expire(&db, &first.proof.key).await;
    assert_eq!(
        allowed.heartbeat(&first.proof).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(
        allowed
            .deliver(&first.proof, &delivery)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(
        nas.files()
            .unwrap()
            .open_reader(&verified.hash)
            .await
            .is_err()
    );
    let second = claim(&allowed).await;
    assert_eq!(second.proof.key, first.proof.key);
    assert!(second.proof.attempt > first.proof.attempt);
    assert_eq!(
        allowed
            .deliver(&first.proof, &delivery)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(
        ingest
            .jobs()
            .target(&second.proof.key, &target.key())
            .await
            .unwrap()
            .publication
            .is_none()
    );
    assert!(allowed.complete(&second.proof).await.is_err());
    // Allow a live, authorized transfer through admission and hold the metadata
    // fence until its bytes exist on the NAS. Expiry must still abort first publication.
    let fence = ingest.jobs().begin().await.unwrap();
    let cas = nas.files().unwrap();
    let send = allowed.deliver(&second.proof, &delivery);
    tokio::pin!(send);
    tokio::time::timeout(WAIT, async {
        tokio::select! {
            _ = &mut send => panic!("publication passed the held reference fence"),
            _ = async {
                loop {
                    if cas.ready_path(&verified.hash).await.is_ok() { break; }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            } => {}
        }
    })
    .await
    .expect("NAS fully verified file before publication");
    expire(&db, &second.proof.key).await;
    fence.commit().await.unwrap();
    assert_eq!(send.await.unwrap_err().code, ErrorCode::Aborted);
    assert!(
        ingest
            .jobs()
            .target(&second.proof.key, &target.key())
            .await
            .unwrap()
            .publication
            .is_none()
    );
    let current = claim(&allowed).await;
    assert_eq!(current.proof.key, second.proof.key);
    assert_eq!(current.proof.attempt, second.proof.attempt + 1);
    let receipt = interrupt_delivery(
        &nas_tls,
        &nas,
        nas_port,
        ingest.jobs(),
        &current.proof,
        &delivery,
    )
    .await;
    assert_eq!(
        allowed
            .deliver(&current.proof, &delivery)
            .await
            .unwrap()
            .as_ref(),
        Some(&receipt)
    );
    let alternate = path.join("alternate.bin");
    std::fs::write(&alternate, vec![5u8; bytes.len()]).unwrap();
    let mut conflict = delivery.clone();
    conflict.file.hash = stage.import_file(&alternate).unwrap().hash;
    assert_eq!(
        allowed
            .deliver(&current.proof, &conflict)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(cas.open_reader(&conflict.file.hash).await.is_err());
    allowed.complete(&current.proof).await.unwrap();
    compacted(&manager, ingest.jobs(), original).await;
    assert_eq!(
        allowed
            .deliver(&first.proof, &delivery)
            .await
            .unwrap()
            .as_ref(),
        Some(&receipt)
    );
    let unassigned = second.file_delivery(
        &source(&entry("outside/absent.bin", bytes.len() as u64)),
        delivery.parent_item_id.clone(),
        "absent.bin".into(),
        conflict.file.clone(),
    );
    assert_eq!(
        allowed
            .deliver(&second.proof, &unassigned)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(
        nas.files()
            .unwrap()
            .open_reader(&conflict.file.hash)
            .await
            .is_err()
    );
    assert_eq!(
        allowed
            .deliver(&second.proof, &conflict)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert!(cas.open_reader(&conflict.file.hash).await.is_err());
    // The immutable receipt authorizes recovery of the exact file after compaction.
    cas.try_release_exact(&verified)
        .await
        .unwrap()
        .remove_exact()
        .unwrap();
    assert!(cas.open_reader(&verified.hash).await.is_err());
    assert_eq!(
        allowed
            .deliver(&first.proof, &delivery)
            .await
            .unwrap()
            .as_ref(),
        Some(&receipt)
    );
    assert_eq!(
        tokio::fs::read(cas.ready_path(&verified.hash).await.unwrap())
            .await
            .unwrap(),
        bytes
    );
    deletion::check(
        &manager,
        &nas,
        ingest.jobs(),
        mac_owner.identity(),
        &allowed,
        (&first, &delivery, &receipt),
        &conflict.file,
    )
    .await;
    mac_stop.cancel();
    mac_server.await.unwrap().unwrap();

    // Run the actual autonomous worker, including provider context, enumeration,
    // body reads, staged TLS FileService, delivery ACK and whole-job completion.
    #[cfg(target_os = "macos")]
    let mut proxy = AckProxy::start(&nas_tls, nas_port).await;
    #[cfg(target_os = "macos")]
    let daemon = {
        proxy.cuts.store(1, std::sync::atomic::Ordering::SeqCst);
        mac.close().await.unwrap();
        Daemon::launch(
            path,
            (&mac_tls, mac_owner.identity(), mac_addr),
            (&nas_tls, nas.identity(), proxy.port),
            &file,
        )
    };
    #[cfg(not(target_os = "macos"))]
    let (stop, task) = {
        let listener = tokio::net::TcpListener::bind(mac_addr).await.unwrap();
        let worker = trove_host::subscription_pull::Worker::new(
            mac.management(),
            mac_owner.clone(),
            client(WORKER),
            Default::default(),
            8 * 1024 * 1024,
        )
        .unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let stopping = stop.clone();
        let tls = mac_tls.config();
        (
            stop,
            tokio::spawn(async move { worker.run(listener, tls, stopping).await }),
        )
    };
    // Different bytes force a real HTTPS download from the autonomous worker.
    let fresh = vec![37u8; bytes.len() + 123];
    std::fs::write(&file, &fresh).unwrap();
    let sub = ensure(&manager, mac_owner.identity(), "automatic").await;
    #[cfg(target_os = "macos")]
    {
        use tokio::io::AsyncWriteExt;
        let (mut release, _) = tokio::time::timeout(WAIT, daemon.first_read.accept())
            .await
            .expect("daemon provider read")
            .unwrap();
        let runtime = manager
            .get_subscription(sub.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        let key = JobKey {
            namespace: "trove".into(),
            command_id: runtime.active_command_id.unwrap(),
        };
        let lease = || async {
            let JobRecord::Full(job) = ingest.jobs().query(&key).await.unwrap() else {
                panic!("file read still held")
            };
            (job.attempt, job.lease_until_ms.unwrap())
        };
        let first = lease().await;
        tokio::time::timeout(WAIT, async {
            loop {
                let current = lease().await;
                assert_eq!(current.0, first.0);
                if current.1 > first.1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("heartbeat renewed during provider read");
        release.write_all(&[1]).await.unwrap();
    }
    let job = compacted(&manager, ingest.jobs(), sub.clone()).await;
    let JobRecord::Compacted(done) = ingest.jobs().query(&job).await.unwrap() else {
        unreachable!()
    };
    assert_eq!(done.published_files, 2);
    assert_eq!(done.targets, 4);
    assert_eq!(done.placements, 1);
    let runtime = manager
        .get_subscription(sub)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(&runtime.checkpoint[..], b"finished");
    let projection = ingest
        .jobs()
        .publication_object(&weft_ingest::jobs::PublicationRef {
            namespace: job.namespace,
            publication_scope: manager
                .store
                .pull_subscription_assignment(mac_owner.identity(), &job.command_id)
                .await
                .unwrap()
                .request
                .publication_scope,
            target_key: source(&entry("automatic/part.bin", fresh.len() as u64)).key(),
        })
        .await
        .unwrap()
        .unwrap();
    let actual = nas
        .item_get_file_meta(GetItem {
            space: first.request.space.clone(),
            item_id: projection.item_id,
        })
        .await
        .unwrap();

    assert_eq!(actual.hash, blake3::hash(&fresh).to_hex().as_str());
    assert_eq!(
        tokio::fs::read(cas.ready_path(&actual.hash).await.unwrap())
            .await
            .unwrap(),
        fresh
    );
    #[cfg(target_os = "macos")]
    {
        let (first_request, first_receipt, cut) = proxy.delivery().await;
        assert!(cut);
        let (retry_request, retry_receipt, cut) = proxy.delivery().await;
        assert!(!cut);
        assert_eq!(
            (first_request, first_receipt),
            (retry_request, retry_receipt)
        );
        assert!(!proxy.delivery().await.2);

        // Every trial commits at the real NAS. Three truncated bodies must return
        // the daemon to claiming, without failing this job or spinning on Deliver.
        proxy.cuts.store(3, std::sync::atomic::Ordering::SeqCst);
        let retry_sub = ensure(&manager, mac_owner.identity(), "retry").await;
        let (body, ack, cut) = proxy.delivery().await;
        assert!(cut);
        for _ in 0..2 {
            assert_eq!(proxy.delivery().await, (body.clone(), ack.clone(), true));
        }
        assert!(matches!(proxy.event().await, Event::Claim));
        let command = manager
            .get_subscription(retry_sub.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap()
            .active_command_id
            .unwrap();
        let key = JobKey {
            namespace: "trove".into(),
            command_id: command,
        };
        let JobRecord::Full(running) = ingest.jobs().query(&key).await.unwrap() else {
            panic!("unsettled delivery")
        };
        assert_eq!(running.state, weft_ingest::jobs::JobState::Running);
        assert!(running.failure.is_none());
        assert_eq!(running.published_files, 1);
        expire(&db, &key).await;
        compacted(&manager, ingest.jobs(), retry_sub).await;

        let partial = ensure(&manager, mac_owner.identity(), "partial").await;
        check_partial_pull(
            &manager,
            ingest.jobs(),
            partial,
            "partial/b",
            ErrorCode::DataLoss,
            weft_ingest::jobs::FailureKind::SourceChanged,
        )
        .await;

        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)
            .unwrap()
            .set_len(1048577)
            .unwrap();
        let over = ensure(&manager, mac_owner.identity(), "oversize").await;
        tokio::time::timeout(WAIT, async {
            loop {
                let history = manager
                    .list_subscription_runs(trove_management::api::SubscriptionHistoryRequest {
                        key: Some(over.clone()).into(),
                        limit: 1,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                if let Some(run) = history.runs.first() {
                    let key = JobKey {
                        namespace: "trove".into(),
                        command_id: run.command_id.clone(),
                    };
                    if let JobRecord::Full(job) = ingest.jobs().query(&key).await.unwrap()
                        && job.state == weft_ingest::jobs::JobState::Failed
                    {
                        assert_eq!(
                            job.failure.unwrap().kind,
                            weft_ingest::jobs::FailureKind::Capacity
                        );
                        assert_eq!((job.attempt, job.published_files), (1, 0));
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("oversized file must be a terminal capacity failure");
        daemon.close().await;
    }
    #[cfg(not(target_os = "macos"))]
    {
        stop.cancel();
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        mac.close().await.unwrap();
        ps2.cancel();
        p2.await.unwrap().unwrap();
    }
    nas_stop.cancel();
    nas_server.await.unwrap().unwrap();
    manager.close().await.unwrap();
    plugins.close().await.unwrap();
    ps1.cancel();
    p1.await.unwrap().unwrap();
    nas.close().await.unwrap();
    drop(receiver);
    drop(manager);
    drop(ingest);
    Arc::try_unwrap(db).ok().unwrap().close().await.unwrap();
    logging.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_cas_subscription_pull_receiver_rejects_unauthorized_other_workspace_blob() {
    use trove_host::{Config, TroveHost, platform_router_for_workspace};
    use weft_core::{
        CancellationToken,
        client::Client,
        files::{FileClient, FileError, FileRemote},
        items::{ApplyItems, ItemContentKind, ItemMutation, ItemSpaceKey},
        lan::{LanConfig, LanFileAccess, serve_lan_service},
    };

    const WS_B: &str = "pull-shared-ws-b";
    const NAS_TOKEN_A: &str = "pull-shared-cas-nas-a-token-0123456789abcdef012345";
    const NAS_TOKEN_B: &str = "pull-shared-cas-nas-b-token-0123456789abcdef012345";

    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let path = dir.path();
    let host_cfg = |name: &str| Config {
        files: weft_file_host::Config {
            data_root: path.join(name),
            log_filter: "error".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 10_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    };

    let nas_host = TroveHost::initialize(host_cfg("nas")).await.unwrap();
    let mac_host = TroveHost::initialize(host_cfg("mac")).await.unwrap();
    let nas_owner = nas_host.files().owner();
    let mac_owner = mac_host.files().owner();
    let nas_cas = nas_host.files().files().store();
    let manager = nas_host.management();
    let ingest = nas_host.files().ingest();

    // (a) Workspace B holds `secret_b` in NAS's shared CAS and binds it Ready in WS_B.
    let secret_bytes = b"workspace-b-secret-blob-in-nas-shared-cas".to_vec();
    let secret_path = path.join("secret-b.bin");
    std::fs::write(&secret_path, &secret_bytes).unwrap();
    let secret_manifest = nas_cas.import_file(&secret_path).unwrap();
    let space_a = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: SCOPE.into(),
    };
    let space_b = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WS_B.into(),
    };
    let created_b = nas_owner
        .item_apply(ApplyItems {
            space: space_b.clone(),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "b".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "secret-b.bin".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: secret_manifest.hash.clone(),
                    size: secret_manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        })
        .await
        .unwrap()
        .created_items;
    nas_owner
        .item_mark_local_ready(space_b.clone(), created_b["b"].clone())
        .await
        .unwrap();
    assert!(
        !nas_owner
            .item_has_ready_file_hash(space_a.clone(), secret_manifest.hash.clone())
            .await
            .unwrap()
    );

    // Register provider on NAS and enable direct route so scheduler emits a delegated assignment.
    let authorized_path = path.join("authorized.bin");
    std::fs::write(&authorized_path, b"legit-payload").unwrap();
    let (plugin_stop, plugin_task) = register(
        &manager,
        path.join("nas-plugin.sock"),
        &authorized_path,
        false,
        None,
    )
    .await;
    manager
        .enable_route(trove_management::api::RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();

    // (b) Mac staging TLS endpoint rejects `secret_manifest.hash` (only allows an unrelated hash).
    let mac_stage = FileStore::open(path.join("mac-stage-cas")).unwrap();
    let mac_authorized = mac_stage.import_file(&authorized_path).unwrap();
    let mac_tls = Tls::new(MAC_FILES);
    let mac_listen = listen().await;
    let mac_port = mac_listen.local_addr().unwrap().port();
    let allowed_hash_rpc = mac_authorized.hash.clone();
    let allowed_hash_ticket = mac_authorized.hash.clone();
    let mac_access = LanFileAccess::with_authorizers(
        mac_stage.clone(),
        Arc::new(move |_ctx, hash| {
            let ok = hash == allowed_hash_rpc;
            Box::pin(async move {
                if ok {
                    Ok(Some("staged-only".into()))
                } else {
                    Err(ConnectError::permission_denied(
                        "blob is not staged for this subscription delivery",
                    ))
                }
            })
        }),
        Arc::new(move |hash, scope| {
            let ok = hash == allowed_hash_ticket && scope == Some("staged-only");
            Box::pin(async move { ok })
        }),
    );
    let stop = CancellationToken::new();
    let mac_server = tokio::spawn(serve_lan_service(
        mac_listen,
        weft_core::rpc::configured_service(router(&mac_owner)),
        stop.clone(),
        mac_tls.config().with_files(mac_access),
    ));

    // Start real `subscription_pull::Receiver` on NAS + workspace-scoped LAN file servers for WS_A & WS_B.
    let receiver = Receiver::new(
        manager.clone(),
        nas_owner.clone(),
        SCOPE.into(),
        mac_owner.identity().into(),
        WORKER,
        mac_tls.client(mac_port),
    )
    .unwrap();
    let nas_tls = Tls::new(LIBRARY);
    let nas_listen = listen().await;
    let nas_port = nas_listen.local_addr().unwrap().port();
    let nas_server = tokio::spawn(serve_lan_service(
        nas_listen,
        weft_core::rpc::configured_service(receiver.register(router(&nas_owner))),
        stop.clone(),
        nas_tls.config(),
    ));

    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let cert_pem = cert.pem();
    let key_pem = signing_key.serialize_pem();
    let lan_a = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), NAS_TOKEN_A)
        .unwrap()
        .with_workspace_files(nas_cas.clone(), nas_owner.clone(), "trove", SCOPE);
    let lan_b = LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), NAS_TOKEN_B)
        .unwrap()
        .with_workspace_files(nas_cas.clone(), nas_owner.clone(), "trove", WS_B);
    let file_listener_a = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let file_url_a = format!("https://{}", file_listener_a.local_addr().unwrap());
    let file_listener_b = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let file_url_b = format!("https://{}", file_listener_b.local_addr().unwrap());
    let file_server_a = tokio::spawn(serve_lan_service(
        file_listener_a,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            nas_owner.clone(),
            SCOPE,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        lan_a,
    ));
    let file_server_b = tokio::spawn(serve_lan_service(
        file_listener_b,
        weft_core::rpc::configured_service(platform_router_for_workspace(
            nas_owner.clone(),
            WS_B,
            Arc::new(|_| Ok(())),
        )),
        stop.clone(),
        lan_b,
    ));

    // Create subscription in WS_A (`SCOPE`) and advance to a file delivery targeting `secret_manifest`!
    let _sub = ensure(&manager, mac_owner.identity(), "shared-cas-attack").await;
    manager.start_scheduler(SCOPE);
    let pull = PullClient::new(
        nas_tls.client(nas_port),
        SCOPE.into(),
        nas_owner.identity().into(),
        WORKER,
    )
    .unwrap();
    let assignment = claim(&pull).await;
    assert!(matches!(
        pull.next(&assignment.proof).await.unwrap(),
        PullWork::Root
    ));
    let root_target = source(&entry("shared-cas-attack", 0));
    pull.record(&assignment.proof, &PullUpdate::Root(root_target.clone()))
        .await
        .unwrap();
    let PullWork::Directory {
        target: dir_target, ..
    } = pull.next(&assignment.proof).await.unwrap()
    else {
        panic!("expected root directory work");
    };
    let forged_target = source(&entry("shared-cas-attack/stolen.bin", secret_manifest.size));
    pull.record(
        &assignment.proof,
        &PullUpdate::Page {
            directory: dir_target.key(),
            cursor: Vec::new(),
            next_cursor: Vec::new(),
            targets: vec![forged_target.clone()],
            checkpoints: Vec::new(),
            candidate_checkpoint: Vec::new(),
            confirmed_skips: 0,
            skip_counts: Vec::new(),
        },
    )
    .await
    .unwrap();
    let PullWork::File {
        target,
        parent_item_id,
        name,
    } = pull.next(&assignment.proof).await.unwrap()
    else {
        panic!("expected file work");
    };
    pull.record(&assignment.proof, &PullUpdate::Resolved(target.clone()))
        .await
        .unwrap();

    // (c) Deliver pointing at Workspace B's `(hash, size)` already present in NAS shared CAS:
    //     Receiver MUST check remote Mac authorization, fail closed with PermissionDenied, and NOT publish!
    let forged_delivery = assignment.file_delivery(
        &target,
        parent_item_id,
        name,
        ItemFile {
            hash: secret_manifest.hash.clone(),
            size: secret_manifest.size,
            media_type: "application/octet-stream".into(),
        },
    );
    let err = pull
        .deliver(&assignment.proof, &forged_delivery)
        .await
        .expect_err("subscription_pull receiver must fail closed on unauthorized shared-CAS hit");
    assert_eq!(err.code, ErrorCode::PermissionDenied);

    // Target MUST NOT have been published and WS_A MUST NOT have Ready access to WS_B's blob!
    assert!(
        ingest
            .jobs()
            .target(&assignment.proof.key, &target.key())
            .await
            .unwrap()
            .publication
            .is_none(),
        "forged shared-CAS delivery must not publish any item"
    );
    assert!(
        !nas_owner
            .item_has_ready_file_hash(space_a, secret_manifest.hash.clone())
            .await
            .unwrap()
    );

    let client_a = Client::peer(&file_url_a, &cert_pem, NAS_TOKEN_A).unwrap();
    let (ta, ca) = client_a.connection().unwrap();
    let files_a = FileClient::new(ta, ca);
    assert!(matches!(
        files_a.manifest(&secret_manifest.hash).await,
        Err(FileError::Remote(ref e)) if e.code == ErrorCode::PermissionDenied
    ));

    let client_b = Client::peer(&file_url_b, &cert_pem, NAS_TOKEN_B).unwrap();
    let (tb, cb) = client_b.connection().unwrap();
    let files_b = FileClient::new(tb, cb);
    assert_eq!(
        files_b.manifest(&secret_manifest.hash).await.unwrap(),
        secret_manifest
    );

    client_a.close().await;
    client_b.close().await;
    stop.cancel();
    let _ = file_server_a.await;
    let _ = file_server_b.await;
    let _ = nas_server.await;
    let _ = mac_server.await;
    plugin_stop.cancel();
    let _ = plugin_task.await;
    drop(receiver);
    drop(pull);
    mac_host.close().await.unwrap();
    nas_host.close().await.unwrap();
}
