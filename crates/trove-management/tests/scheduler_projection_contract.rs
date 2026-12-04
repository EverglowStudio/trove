#![cfg(unix)]
#[path = "scheduler_projection_contract/prefix.rs"]
mod prefix;
#[path = "scheduler_projection_contract/retry_queue.rs"]
mod retry_queue;
#[allow(dead_code)]
mod support;

use sea_orm::ConnectionTrait;
use serde_json::Value;
use std::{env, fs, time::Duration};
use support::{Harness, id};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
        WORK_FILE_RELATION,
    },
};
use trove_management::api::{
    EnsureSubscriptionRequest, SeedSubscriptionRuntimeRequest, SubscriptionHistoryRequest,
    SubscriptionKey, UpdateSubscriptionRequest,
};
use trove_management::subscription_pull::PullUpdate;
use weft_core::items::{ItemFile, ItemMutation, ItemQuery, ItemQueryScope, ItemRef};
use weft_ingest::jobs::{
    DiscoveryPage, FailureKind, JobKey, JobRecord, SourceTarget, publish_job_target,
};

const SPACE: &str = "projection-retries";
const PREVIOUS: &[u8] = b"previous";
const INVALID: &[u8] = br#"{"work":{"title":"frozen"}}"#;
const VALID: &[u8] = br#"{
    "author":{"external_id":{"namespace":"fixture","value":"repairable"}},
    "work":{"external_id":{"namespace":"fixture","value":"work"},"title":"Work"},
    "media":{"external_id":{"namespace":"fixture","value":"file"},"name":"entry.bin","kind":"file"}
}"#;

#[test]
#[ignore = "SDK subprocess entrypoint for the isolated management fixture"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            weft_plugin_sdk::Server::new(support::Fixture)
                .unwrap()
                .serve(listener, weft_plugin_sdk::CancellationToken::new())
                .await
                .unwrap();
        });
}

async fn until<T>(mut read: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(25), async {
        let mut poll = tokio::time::interval(Duration::from_millis(20));
        loop {
            poll.tick().await;
            if let Some(value) = read().await {
                return value;
            }
        }
    })
    .await
    .expect("scheduler observation timed out")
}

async fn subscribe(h: &Harness, source: &str) -> SubscriptionKey {
    subscribe_with_skip(h, source, Vec::new()).await
}

async fn ensure_disabled(h: &Harness, source: &str) -> (SubscriptionKey, SubscriptionConfig) {
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: source.into(),
        source_provider: "management-fixture".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: source.into(),
        },
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            execution_node_id: "fixture-peer".into(),
            parent_item_id: None,
            account_ref: None,
            route_policy: SubscriptionRoute::Direct,
            filters: Default::default(),
            initial_window: None,
        },
    };
    let entry = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    (key, draft.config)
}

async fn subscribe_with_skip(h: &Harness, source: &str, skip_keys: Vec<String>) -> SubscriptionKey {
    let (key, mut config) = ensure_disabled(h, source).await;
    let rev = h
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .revision;
    h.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: PREVIOUS.into(),
            skip_keys,
            ..Default::default()
        })
        .await
        .unwrap();
    config.enabled = true;
    h.management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&config).unwrap(),
            expected_revision: rev,
            ..Default::default()
        })
        .await
        .unwrap();
    key
}

#[derive(Clone, Copy)]
enum AfterFile {
    Complete,
    TombstoneAndComplete,
    CredentialFailure,
    Cancel,
}

async fn claim_root(
    h: &Harness,
    sub: &SubscriptionKey,
) -> (
    weft_ingest::jobs::JobClaim,
    weft_ingest::jobs::TargetSnapshot,
) {
    let assignment = until(async || {
        h.management
            .store
            .pull_subscription_assignments("fixture-peer", "", 16)
            .await
            .unwrap()
            .into_iter()
            .find(|a| a.subscription_id == sub.item_id)
    })
    .await;
    let key = assignment.request.key.clone();
    let jobs = h.ingest.jobs();
    let claim = jobs
        .claim(
            &key,
            &assignment.request.target_node,
            "fixture-peer",
            60_000,
        )
        .await
        .unwrap();
    let root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: assignment.request.source.clone(),
                name: "Root".into(),
                directory: true,
                version: "1".into(),
                size: None,
                public_metadata: vec![],
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    publish_job_target(&h.platform, &claim, &root.key)
        .await
        .unwrap();
    (claim, root)
}

async fn publish_file(
    h: &Harness,
    claim: &weft_ingest::jobs::JobClaim,
    child: &weft_ingest::jobs::TargetSnapshot,
) -> weft_ingest::jobs::PublicationReceipt {
    let jobs = h.ingest.jobs();
    let path = h.root.path().join("input");
    fs::write(&path, b"abc").unwrap();
    let manifest = h.files.import_file(path).await.unwrap();
    let stage = format!("{}.part", id());
    jobs.pin_publication(claim, &child.key).await.unwrap();
    jobs.start_staging(claim, &child.key, &stage).await.unwrap();
    jobs.progress(claim, &child.key, &stage, 3).await.unwrap();
    jobs.prepare(
        claim,
        &child.key,
        Some(ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        }),
    )
    .await
    .unwrap();
    jobs.sealed(claim, &child.key, &manifest.hash, manifest.size)
        .await
        .unwrap();
    publish_job_target(&h.platform, claim, &child.key)
        .await
        .unwrap()
}

async fn publish(
    h: &Harness,
    sub: &SubscriptionKey,
    metadata: &[u8],
    after: AfterFile,
) -> (JobKey, String) {
    let (claim, root) = claim_root(h, sub).await;
    let key = claim.snapshot().request.key.clone();
    let jobs = h.ingest.jobs();
    let mut children = vec![SourceTarget {
        id: format!("file-{}", sub.item_id),
        name: "entry.bin".into(),
        directory: false,
        version: "1".into(),
        size: Some(3),
        public_metadata: metadata.to_vec(),
    }];
    if matches!(after, AfterFile::CredentialFailure | AfterFile::Cancel) {
        children.push(SourceTarget {
            id: "unpublished".into(),
            name: "sibling.bin".into(),
            ..children[0].clone()
        });
    }
    let targets = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"next",
                confirmed_skips: 0,
                targets: &children,
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    let child = &targets[0];
    assert_eq!(child.source.id, children[0].id);
    let receipt = publish_file(h, &claim, child).await;
    if matches!(after, AfterFile::TombstoneAndComplete) {
        Library::local(h.route_owner.clone(), SPACE)
            .apply(
                id(),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(receipt.object.item_id.clone()),
                }],
            )
            .await
            .unwrap();
    }
    match after {
        AfterFile::Complete | AfterFile::TombstoneAndComplete => {
            jobs.complete(&claim).await.unwrap();
        }
        AfterFile::CredentialFailure => {
            h.management
                .record_subscription_pull(
                    &claim.lease_proof(),
                    PullUpdate::Failed {
                        kind: FailureKind::Authentication,
                        credential_revision: None,
                    },
                )
                .await
                .unwrap();
        }
        AfterFile::Cancel => {
            jobs.cancel(&key).await.unwrap();
        }
    }
    (key, receipt.object.item_id)
}

async fn run_state(h: &Harness, sub: &SubscriptionKey) -> (String, i32) {
    let history = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(sub.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let run = history.runs.last().unwrap();
    (
        run.state.clone(),
        run.error
            .and_then(|code| code.as_known())
            .map(|code| code as i32)
            .unwrap_or(0),
    )
}

fn reads(h: &Harness, key: &JobKey) -> usize {
    fs::read_to_string(h.root.path().join("logs/host.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|s| serde_json::from_str::<Value>(s).ok())
        .filter(|e| {
            e["fields"]["message"] == "checking pending publication"
                && e["fields"]["job_id"] == key.command_id
        })
        .count()
}

async fn repeated_checks(h: &Harness, bad: &JobKey, live: &JobKey) {
    until(async || (reads(h, bad) > 0 && reads(h, live) > 0).then_some(())).await;
    // Each observation of the live target witnesses a new scheduler pass.
    for notify in [true, true, false, false] {
        let before = reads(h, live);
        if notify {
            h.management.wake_subscription_scheduler();
        }
        until(async || (reads(h, live) > before).then_some(())).await;
    }
    let frozen = reads(h, bad);
    let retrying = reads(h, live);
    println!(
        "pid={} notify=2 timer=2 frozen_reads={frozen} live_file_reads={retrying}",
        std::process::id()
    );
    assert_eq!(
        frozen, 1,
        "each frozen target should be read once per process"
    );
    assert!(retrying >= 5);
}

fn start(h: &Harness) {
    h.logging
        .set_filter("trove_management::runtime::scheduler=trace")
        .unwrap();
    h.management.start_scheduler(SPACE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "second host process for the file-backed scheduler contract"]
async fn restart_host() {
    let (url, bad, live): (String, JobKey, JobKey) =
        serde_json::from_str(&env::var("TROVE_PROJECTION_RESTART_FIXTURE").unwrap()).unwrap();
    let h = Harness::database(Some(url)).await;
    start(&h);
    repeated_checks(&h, &bad, &live).await;

    let files = h
        .ingest
        .jobs()
        .pending_projections(&live, "", 8)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    let file_id = files[0]
        .publication
        .as_ref()
        .unwrap()
        .object
        .item_id
        .clone();
    // The restarted fixture has a fresh CAS root. Restore the published content and its File.
    let path = h.root.path().join("restored");
    fs::write(&path, b"abc").unwrap();
    h.files.import_file(path).await.unwrap();
    Library::local(h.route_owner.clone(), SPACE)
        .apply(
            id(),
            None,
            vec![ItemMutation::Restore {
                item: ItemRef::Id(file_id),
            }],
        )
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        matches!(
            h.ingest.jobs().query(&live).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    assert_eq!(reads(&h, &bad), 1);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn frozen_bytes_stop_until_restart_and_live_file_errors_retry() {
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("db").display());
    let h = Harness::database(Some(url.clone())).await;
    let bad = subscribe(&h, "blocked").await;
    let live = subscribe(&h, "repairable").await;
    h.platform.connection().execute_unprepared(
        "CREATE TRIGGER hold_projection_history BEFORE UPDATE OF state ON trove_subscription_run_history
         WHEN NEW.state = 'projecting' BEGIN SELECT RAISE(ABORT, 'fixture history unavailable'); END"
    ).await.unwrap();
    start(&h);
    let (bad_job, bad_file) = publish(&h, &bad, INVALID, AfterFile::Complete).await;
    let (live_job, live_file) = publish(&h, &live, VALID, AfterFile::TombstoneAndComplete).await;
    let blocked = (
        "projecting".into(),
        connectrpc::ErrorCode::InvalidArgument.grpc_code() as i32,
    );
    repeated_checks(&h, &bad_job, &live_job).await;
    assert_ne!(run_state(&h, &bad).await, blocked);
    assert_ne!(run_state(&h, &live).await, blocked);
    h.platform
        .connection()
        .execute_unprepared("DROP TRIGGER hold_projection_history")
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        (run_state(&h, &bad).await == blocked && run_state(&h, &live).await == blocked)
            .then_some(())
    })
    .await;
    assert_eq!(reads(&h, &bad_job), 1);

    let pending = h
        .ingest
        .jobs()
        .pending_projections(&bad_job, "", 8)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].source.public_metadata, INVALID);
    assert_eq!(
        pending[0].publication.as_ref().unwrap().object.item_id,
        bad_file
    );
    assert_eq!(
        h.management
            .get_subscription(bad.clone())
            .await
            .unwrap()
            .runtime
            .checkpoint,
        PREVIOUS
    );
    assert!(h.finish().await.is_none());

    let status = tokio::process::Command::new(env::current_exe().unwrap())
        .args(["--exact", "restart_host", "--ignored", "--nocapture"])
        .env(
            "TROVE_PROJECTION_RESTART_FIXTURE",
            serde_json::to_string(&(&url, &bad_job, &live_job)).unwrap(),
        )
        .status()
        .await
        .unwrap();
    assert!(status.success());

    let h = Harness::database(Some(url)).await;
    let current = h
        .management
        .get_subscription(bad.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(
        current.active_command_id.as_ref(),
        Some(&bad_job.command_id)
    );
    assert_eq!(current.checkpoint, PREVIOUS);
    assert_eq!(run_state(&h, &bad).await, blocked);
    assert_eq!(
        h.ingest
            .jobs()
            .pending_projections(&bad_job, "", 8)
            .await
            .unwrap(),
        pending
    );

    assert_eq!(run_state(&h, &live).await, ("completed".into(), 0));
    assert_eq!(
        h.management
            .get_subscription(live)
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"next"
    );
    let library = Library::local(h.route_owner.clone(), SPACE);
    let parents = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: live_file,
                    relation: WORK_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 1);
    assert_eq!(parents.entries[0].item.title, "Work");
    drop(library);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn terminal_partial_runs_project_only_published_files_and_keep_the_checkpoint() {
    for (after, expected_state, expected_code) in [
        (
            AfterFile::CredentialFailure,
            "failed",
            connectrpc::ErrorCode::Unauthenticated,
        ),
        (
            AfterFile::Cancel,
            "cancelled",
            connectrpc::ErrorCode::Canceled,
        ),
    ] {
        let h = Harness::open().await;
        let sub = subscribe(&h, "repairable").await;
        start(&h);
        let (job, file_id) = publish(&h, &sub, VALID, after).await;
        let (_, code) = until(async || {
            let history = run_state(&h, &sub).await;
            (history.0 == expected_state).then_some(history)
        })
        .await;
        assert_eq!(code, expected_code.grpc_code() as i32);
        let runtime = h
            .management
            .get_subscription(sub)
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        assert_eq!(runtime.checkpoint, PREVIOUS);
        let paused = matches!(after, AfterFile::CredentialFailure);
        assert_eq!(
            runtime.active_command_id.as_deref(),
            paused.then_some(job.command_id.as_str())
        );
        assert_eq!(
            runtime.paused_reason.as_deref(),
            paused.then_some("credentials")
        );

        let targets = h.ingest.jobs().targets(&job, "", 8).await.unwrap();
        assert_eq!(targets.len(), 3);
        for target in targets {
            let is_published_file = target.item_id.as_deref() == Some(file_id.as_str());
            assert_eq!(target.projected, is_published_file);
            if is_published_file {
                assert_eq!(target.publication.unwrap().object.item_id, file_id);
            } else {
                assert!(
                    h.ingest
                        .jobs()
                        .mark_projected(&job, &target.key)
                        .await
                        .is_err()
                );
            }
        }
        let parents = Library::local(h.route_owner.clone(), SPACE)
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file_id,
                        relation: WORK_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        assert_eq!(parents.entries[0].item.title, "Work");
        assert!(h.finish().await.is_none());
    }
}
