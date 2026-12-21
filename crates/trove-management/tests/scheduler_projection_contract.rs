#![cfg(unix)]
#[path = "scheduler_projection_contract/next_check.rs"]
mod next_check;
#[path = "scheduler_projection_contract/prefix.rs"]
mod prefix;
#[path = "scheduler_projection_contract/retry_queue.rs"]
mod retry_queue;
#[path = "scheduler_projection_contract/run_now.rs"]
mod run_now;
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
    },
};
use trove_management::api::{
    EnsureSubscriptionRequest, JobResults, MappingPage, SeedSubscriptionRuntimeRequest,
    SubscriptionHistoryRequest, SubscriptionKey, UpdateSubscriptionRequest,
};
use trove_management::subscription_pull::PullUpdate;
use weft_core::items::{ItemFile, ItemMutation, ItemRef};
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

async fn finished(
    h: &Harness,
    sub: &SubscriptionKey,
    command: &str,
) -> trove_management::api::SubscriptionRun {
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == command && r.finished_at_ms.is_some())
    })
    .await
}

async fn command_results(h: &Harness, key: &JobKey) -> JobResults {
    h.management
        .job_results(MappingPage {
            command_id: key.command_id.clone(),
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn compacted_results(h: &Harness, key: &JobKey) -> JobResults {
    until(async || {
        matches!(
            h.ingest.jobs().query(key).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    let page = command_results(h, key).await;
    assert_eq!(page.coverage, "complete");
    assert!(!page.gap && page.next.is_empty());
    assert_eq!(page.results.len() as u64, page.total);
    page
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
            manual_only: false,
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
                skip_counts: Default::default(),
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

async fn subscription_summary(h: &Harness, sub: &SubscriptionKey) -> Value {
    let output = h
        .cli(&["subscription", "summary", "--workspace", SPACE], &[])
        .await;
    assert!(output.status.success());
    let summary: Value = serde_json::from_slice(&output.stdout).unwrap();
    summary["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["item_id"] == sub.item_id)
        .unwrap()
        .clone()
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

async fn repeated_live_checks(h: &Harness, live: &JobKey) {
    until(async || (reads(h, live) > 0).then_some(())).await;
    // Each observation of the live target witnesses a new scheduler pass.
    for notify in [true, true, false, false] {
        let before = reads(h, live);
        if notify {
            h.management.wake_subscription_scheduler();
        }
        until(async || (reads(h, live) > before).then_some(())).await;
    }
    let retrying = reads(h, live);
    println!(
        "pid={} notify=2 timer=2 live_file_reads={retrying}",
        std::process::id()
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
    repeated_live_checks(&h, &live).await;
    assert_eq!(
        reads(&h, &bad),
        0,
        "already-quarantined terminal target must never be re-read after restart"
    );

    let files = h
        .ingest
        .jobs()
        .pending_projections(&live, "", 8)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    let pending = command_results(&h, &live).await;
    assert_eq!(pending.coverage, "live");
    assert!(pending.indexed_at_ms.is_none());
    let file = pending
        .results
        .iter()
        .find(|r| r.target_key == files[0].key)
        .unwrap();
    assert!(!file.projected && file.failure.as_option().is_none());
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
    let settled = compacted_results(&h, &live).await;
    let repaired = settled
        .results
        .iter()
        .find(|r| r.target_key == file.target_key)
        .unwrap();
    assert!(repaired.projected && repaired.failure.as_option().is_none());
    assert_eq!(repaired.item_id, file.item_id);
    let rejected = compacted_results(&h, &bad).await;
    let quarantined = rejected.results.iter().find(|r| !r.directory).unwrap();
    assert_eq!(quarantined.outcome, "quarantined");
    assert!(!quarantined.projected && quarantined.failure.as_option().is_some());
    assert_eq!(reads(&h, &bad), 0);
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
    let (bad_job, _bad_file) = publish(&h, &bad, INVALID, AfterFile::Complete).await;
    let (live_job, live_file) = publish(&h, &live, VALID, AfterFile::TombstoneAndComplete).await;
    let blocked = (
        "projecting".into(),
        connectrpc::ErrorCode::InvalidArgument.grpc_code() as i32,
    );
    // `bad` has an immutable invalid envelope -> quarantined and settled immediately so
    // checkpoint advances and pending_projections drains; `live` has a repairable tombstoned
    // File -> keeps retrying across scheduler passes.
    until(async || (run_state(&h, &bad).await == ("completed".into(), 0)).then_some(())).await;
    repeated_live_checks(&h, &live_job).await;
    assert_eq!(reads(&h, &bad_job), 1);
    // Both commands share one provider and one summary page.
    assert_eq!(
        subscription_summary(&h, &bad).await["last_projection_quarantined"],
        1
    );
    assert_eq!(
        subscription_summary(&h, &live).await["last_projection_quarantined"],
        0
    );
    assert_ne!(run_state(&h, &live).await, blocked);
    h.platform
        .connection()
        .execute_unprepared("DROP TRIGGER hold_projection_history")
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || (run_state(&h, &live).await == blocked).then_some(())).await;
    assert_eq!(reads(&h, &bad_job), 1);

    let bad_pending = h
        .ingest
        .jobs()
        .pending_projections(&bad_job, "", 8)
        .await
        .unwrap();
    assert!(bad_pending.is_empty());
    let bad_runtime = h
        .management
        .get_subscription(bad.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(bad_runtime.checkpoint, b"next");
    assert_eq!(bad_runtime.active_command_id, None);
    let bad_ext = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &bad.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        bad_ext
            .quarantined_targets
            .contains_key(&format!("file-{}", bad.item_id))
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
    assert_eq!(current.active_command_id, None);
    assert_eq!(current.checkpoint, b"next");
    assert_eq!(run_state(&h, &bad).await, ("completed".into(), 0));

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
    let works = library.catalog().works_for_file(&live_file).await.unwrap();
    assert_eq!(works.len(), 1);
    assert_eq!(works[0].summary.title, "Work");
    let files = library
        .catalog()
        .files_for_work(&works[0].summary.id)
        .await
        .unwrap();
    assert!(files.iter().any(|item| item.summary.id == live_file));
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
        let library = Library::local(h.route_owner.clone(), SPACE);
        let works = library.catalog().works_for_file(&file_id).await.unwrap();
        assert_eq!(works.len(), 1);
        assert_eq!(works[0].summary.title, "Work");
        let files = library
            .catalog()
            .files_for_work(&works[0].summary.id)
            .await
            .unwrap();
        assert!(files.iter().any(|item| item.summary.id == file_id));
        drop(library);
        assert!(h.finish().await.is_none());
    }
}

async fn force_due(h: &Harness, sub: &SubscriptionKey) {
    let mut entry = h.management.get_subscription(sub.clone()).await.unwrap();
    let mut config: SubscriptionConfig =
        serde_json::from_slice::<SubscriptionDraft>(&entry.draft_json)
            .unwrap()
            .config;
    for enabled in [false, true] {
        config.enabled = enabled;
        entry = h
            .management
            .update_subscription(UpdateSubscriptionRequest {
                key: Some(sub.clone()).into(),
                command_id: id(),
                config_json: serde_json::to_vec(&config).unwrap(),
                expected_revision: entry.revision,
                ..Default::default()
            })
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn partial_success_with_terminal_item_failure_skips_completed_targets_without_hourly_reloop()
{
    use trove_management::subscription_pull::PullWork;

    let h = Harness::open().await;
    let sub = subscribe_with_skip(&h, "r2-single-item-isolation", vec!["user-skip".into()]).await;
    start(&h);

    let make_target = |target_id: &str, version: &str| SourceTarget {
        id: target_id.into(),
        name: format!("{target_id}.bin"),
        version: version.into(),
        directory: false,
        size: Some(3),
        public_metadata: serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "fixture", "value": format!("work:{target_id}") },
                "title": format!("Work {target_id}")
            },
            "media": {
                "external_id": { "namespace": "fixture", "value": format!("media:{target_id}") },
                "name": format!("{target_id}.bin"),
                "kind": "file"
            }
        }))
        .unwrap(),
    };

    // Run 1: Discover GOOD_1 (v1), BAD (v1), GOOD_2 (v1).
    // GOOD_1 and GOOD_2 publish and project cleanly; BAD hits terminal DataLoss.
    let (claim1, root1) = claim_root(&h, &sub).await;
    let proof1 = claim1.lease_proof();
    let run1_cmd = proof1.key.command_id.clone();
    let good1_v1 = make_target("good-1", "v1");
    let bad_v1 = make_target("bad-item", "v1");
    let good2_v1 = make_target("good-2", "v1");
    h.management
        .record_subscription_pull(
            &proof1,
            PullUpdate::Page {
                directory: root1.key.clone(),
                cursor: vec![],
                next_cursor: vec![],
                candidate_checkpoint: b"head-r2".to_vec(),
                targets: vec![good1_v1.clone(), bad_v1.clone(), good2_v1.clone()],
                checkpoints: vec![],
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();

    let jobs = h.ingest.jobs();
    for target in [&good1_v1, &good2_v1] {
        let snap = jobs.target(&proof1.key, &target.key()).await.unwrap();
        publish_file(&h, &claim1, &snap).await;
    }
    h.management
        .record_subscription_pull(
            &proof1,
            PullUpdate::TargetFailed {
                target_key: bad_v1.key(),
                code: connectrpc::ErrorCode::DataLoss.grpc_code() as i32,
            },
        )
        .await
        .unwrap();
    h.management
        .complete_subscription_pull(&proof1)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();

    let run1 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == run1_cmd && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run1.state, "failed");
    assert_eq!((run1.published, run1.failed), (2, 1));
    assert_eq!(run1.committed_checkpoint, PREVIOUS);

    // Verify `completed_targets` persisted GOOD_1 & GOOD_2 while `skip_keys` stays untouched.
    let state1 = h
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state1.skip_keys, ["user-skip"]);
    assert_eq!(state1.retry_keys, ["bad-item"]);
    let ext1 = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &sub.item_id)
        .await
        .unwrap()
        .expect("subscription runtime ext must persist completed_targets");
    assert_eq!(
        ext1.completed_targets.get("good-1").map(String::as_str),
        Some("v1")
    );
    assert_eq!(
        ext1.completed_targets.get("good-2").map(String::as_str),
        Some("v1")
    );
    assert!(!ext1.completed_targets.contains_key("bad-item"));

    // Run 2: Force next run due (same checkpoint PREVIOUS).
    // Discovery re-emits GOOD_1 (v1), BAD (v1), GOOD_2 (v1).
    // Verify GOOD_1 & GOOD_2 are NEVER returned as `PullWork::File` (excluded immediately!).
    force_due(&h, &sub).await;
    let (claim2, root2) = claim_root(&h, &sub).await;
    let proof2 = claim2.lease_proof();
    let run2_cmd = proof2.key.command_id.clone();
    let assignment2 = h
        .management
        .store
        .pull_subscription_assignment("fixture-peer", &run2_cmd)
        .await
        .unwrap();
    let selectors2: Value = serde_json::from_slice(&assignment2.start.context_json).unwrap();
    assert_eq!(selectors2["skip_keys"], serde_json::json!(["user-skip"]));
    assert_eq!(selectors2["retry_keys"], serde_json::json!(["bad-item"]));
    assert_eq!(
        selectors2["completed_target_keys"],
        serde_json::json!(["good-1", "good-2"])
    );

    h.management
        .record_subscription_pull(
            &proof2,
            PullUpdate::Page {
                directory: root2.key.clone(),
                cursor: vec![],
                next_cursor: vec![],
                candidate_checkpoint: b"head-r2".to_vec(),
                targets: vec![good1_v1.clone(), bad_v1.clone(), good2_v1.clone()],
                checkpoints: vec![],
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();
    let mut run2_dispatched = Vec::new();
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof2)
            .await
            .unwrap()
        {
            PullWork::File { target, .. } => {
                run2_dispatched.push(target.id.clone());
                assert_eq!(
                    target.id, "bad-item",
                    "already-published targets must NEVER be re-dispatched in Run 2"
                );
                h.management
                    .record_subscription_pull(
                        &proof2,
                        PullUpdate::TargetFailed {
                            target_key: target.key(),
                            code: connectrpc::ErrorCode::NotFound.grpc_code() as i32,
                        },
                    )
                    .await
                    .unwrap();
            }
            PullWork::Complete => break,
            _ => panic!("unexpected pull work in Run 2"),
        }
    }
    assert_eq!(run2_dispatched, vec!["bad-item".to_owned()]);
    for skipped_id in ["good-1", "good-2"] {
        let target = jobs
            .target(&proof2.key, &make_target(skipped_id, "v1").key())
            .await
            .unwrap();
        assert!(target.excluded, "{skipped_id} must be excluded in Run 2");
        assert!(target.publication.is_none());
        assert_eq!(target.high_water_bytes, 0);
    }
    h.management
        .complete_subscription_pull(&proof2)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let run2 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == run2_cmd && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run2.state, "failed");
    assert_eq!(run2.published, 0);

    // Run 2b: Verify a genuine version bump (`good-1` v1 -> v2) is NOT suppressed by
    // `completed_targets`, while unchanged `good-2` (v1) remains excluded immediately!
    force_due(&h, &sub).await;
    let (claim2b, root2b) = claim_root(&h, &sub).await;
    let proof2b = claim2b.lease_proof();
    let run2b_cmd = proof2b.key.command_id.clone();
    let good1_v2 = make_target("good-1", "v2");
    h.management
        .record_subscription_pull(
            &proof2b,
            PullUpdate::Page {
                directory: root2b.key.clone(),
                cursor: vec![],
                next_cursor: vec![],
                candidate_checkpoint: b"head-r2".to_vec(),
                targets: vec![good1_v2.clone(), good2_v1.clone()],
                checkpoints: vec![],
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();
    let mut run2b_dispatched = Vec::new();
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof2b)
            .await
            .unwrap()
        {
            PullWork::File { target, .. } => {
                run2b_dispatched.push((target.id.clone(), target.version.clone()));
                // Mark failed so Run 2b tests admission without mutating already-published File types.
                h.management
                    .record_subscription_pull(
                        &proof2b,
                        PullUpdate::TargetFailed {
                            target_key: target.key(),
                            code: connectrpc::ErrorCode::Unavailable.grpc_code() as i32,
                        },
                    )
                    .await
                    .unwrap();
            }
            PullWork::Complete => break,
            _ => panic!("unexpected pull work in Run 2b"),
        }
    }
    assert_eq!(
        run2b_dispatched,
        vec![("good-1".to_owned(), "v2".to_owned())],
        "genuine version bump (good-1 v2) must NOT be suppressed while good-2 v1 stays skipped"
    );
    let good2_snap = jobs.target(&proof2b.key, &good2_v1.key()).await.unwrap();
    assert!(good2_snap.excluded);
    h.management
        .complete_subscription_pull(&proof2b)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let run2b = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == run2b_cmd && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run2b.state, "failed");
    assert_eq!(run2b.discovered, 2);
    assert_eq!(run2b.skipped, 1);
    assert_eq!(run2b.skip_counts.len(), 1);
    assert_eq!(
        run2b.skip_counts[0].reason,
        Some(trove_management::api::SkipReason::AlreadyDownloaded.into())
    );
    assert_eq!(
        command_results(&h, &proof2b.key).await.skip_counts,
        run2b.skip_counts
    );
    // Because `good-1` failed on v2, `good-1` was evicted from `completed_targets` while `good-2` stayed.
    let ext2b = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!ext2b.completed_targets.contains_key("good-1"));
    assert_eq!(
        ext2b.completed_targets.get("good-2").map(String::as_str),
        Some("v1")
    );

    // Run 3: `good-2` (v1) stays skipped, `bad-item` recovers alongside a fresh `good-3`,
    // Run 3 completes cleanly, checkpoint advances to HEAD, and `completed_targets` clears!
    force_due(&h, &sub).await;
    let (claim3, root3) = claim_root(&h, &sub).await;
    let proof3 = claim3.lease_proof();
    let run3_cmd = proof3.key.command_id.clone();
    let good3_v1 = make_target("good-3", "v1");
    h.management
        .record_subscription_pull(
            &proof3,
            PullUpdate::Page {
                directory: root3.key.clone(),
                cursor: vec![],
                next_cursor: vec![],
                candidate_checkpoint: b"head-r2".to_vec(),
                targets: vec![bad_v1.clone(), good2_v1.clone(), good3_v1.clone()],
                checkpoints: vec![],
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();
    let mut run3_dispatched = Vec::new();
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof3)
            .await
            .unwrap()
        {
            PullWork::File { target, .. } => {
                run3_dispatched.push((target.id.clone(), target.version.clone()));
                let snap = jobs.target(&proof3.key, &target.key()).await.unwrap();
                publish_file(&h, &claim3, &snap).await;
            }
            PullWork::Complete => break,
            _ => panic!("unexpected pull work in Run 3"),
        }
    }
    run3_dispatched.sort();
    assert_eq!(
        run3_dispatched,
        vec![
            ("bad-item".to_owned(), "v1".to_owned()),
            ("good-3".to_owned(), "v1".to_owned()),
        ],
        "failed item (bad-item) and fresh target (good-3) must run while good-2 v1 stays skipped"
    );
    h.management
        .complete_subscription_pull(&proof3)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let run3 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == run3_cmd && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run3.state, "completed");
    assert_eq!(run3.committed_checkpoint, b"head-r2");
    let ext3 = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        ext3.completed_targets.is_empty(),
        "clean ordinary run completion must clear completed_targets"
    );
    let state3 = h
        .management
        .get_subscription(sub)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state3.skip_keys, ["user-skip"]);
    assert_eq!(state3.retry_keys, ["good-1"]);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn terminal_projection_failure_quarantines_broken_target_settles_healthy_siblings_and_never_reloops()
 {
    use trove_management::subscription_pull::PullWork;

    let h = Harness::open().await;
    let sub = subscribe(&h, "quarantine-batch").await;
    let initial = subscription_summary(&h, &sub).await;
    for field in [
        "last_published",
        "last_failed",
        "last_projection_quarantined",
    ] {
        assert_eq!(initial.get(field), Some(&Value::Null), "{field}");
    }
    assert_eq!(initial["settled_quarantine_count"], 0);
    start(&h);

    let good1_meta = br#"{
        "author":{"external_id":{"namespace":"fixture","value":"author-q"}},
        "work":{"external_id":{"namespace":"fixture","value":"work-q1"},"title":"Healthy Sibling 1"},
        "media":{"external_id":{"namespace":"fixture","value":"media-q1"},"name":"good1.bin","kind":"file"}
    }"#;
    let good2_meta = br#"{
        "author":{"external_id":{"namespace":"fixture","value":"author-q"}},
        "work":{"external_id":{"namespace":"fixture","value":"work-q2"},"title":"Healthy Sibling 2"},
        "media":{"external_id":{"namespace":"fixture","value":"media-q2"},"name":"good2.bin","kind":"file"}
    }"#;

    // Run 1: batch with 2 healthy siblings + 1 immutable invalid envelope (`INVALID`).
    let (claim1, root1) = claim_root(&h, &sub).await;
    let key1 = claim1.snapshot().request.key.clone();
    let jobs = h.ingest.jobs();
    let targets1 = jobs
        .record_page(
            &claim1,
            &root1.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"after-quarantine-batch",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[
                    SourceTarget {
                        id: "good-1".into(),
                        name: "good1.bin".into(),
                        directory: false,
                        version: "1".into(),
                        size: Some(3),
                        public_metadata: good1_meta.to_vec(),
                    },
                    SourceTarget {
                        id: "bad-1".into(),
                        name: "bad1.bin".into(),
                        directory: false,
                        version: "1".into(),
                        size: Some(3),
                        public_metadata: INVALID.to_vec(),
                    },
                    SourceTarget {
                        id: "good-2".into(),
                        name: "good2.bin".into(),
                        directory: false,
                        version: "1".into(),
                        size: Some(3),
                        public_metadata: good2_meta.to_vec(),
                    },
                ],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    let r_good1 = publish_file(&h, &claim1, &targets1[0]).await;
    let r_bad1 = publish_file(&h, &claim1, &targets1[1]).await;
    let r_good2 = publish_file(&h, &claim1, &targets1[2]).await;
    // Acknowledged projections can include a durable quarantine before settlement.
    h.management.wake_subscription_scheduler();
    until(async || {
        jobs.pending_projections(&key1, "", 1)
            .await
            .unwrap()
            .is_empty()
            .then_some(())
    })
    .await;
    let active = subscription_summary(&h, &sub).await;
    assert_eq!(active["last_state"], "running");
    assert_eq!(active["last_failed"], 0);
    assert_eq!(active["last_projection_quarantined"], 1);
    assert_eq!(active["settled_quarantine_count"], 0);
    let live = command_results(&h, &key1).await;
    assert_eq!(live.coverage, "live");
    let bad = live
        .results
        .iter()
        .find(|r| r.target_key == targets1[1].key)
        .unwrap();
    assert_eq!(bad.outcome, "quarantined");
    assert!(!bad.projected);
    assert_eq!(bad.quarantine_active, None);
    assert_eq!(bad.item_id.as_ref(), Some(&r_bad1.object.item_id));
    let failure = bad.failure.as_option().unwrap();
    assert_eq!(failure.operation, "subscription_projection");
    assert!(failure.detail.is_empty());
    assert!(!serde_json::to_string(&live).unwrap().contains(r#""bad-1""#));
    for target in [&targets1[0], &targets1[2]] {
        let good = live
            .results
            .iter()
            .find(|r| r.target_key == target.key)
            .unwrap();
        assert!(good.projected && good.failure.as_option().is_none());
    }
    jobs.complete(&claim1).await.unwrap();
    h.management.wake_subscription_scheduler();

    // Run 1 MUST settle cleanly: checkpoint advances, pending_projections drains to 0,
    // both healthy siblings project into Catalog, and `bad-1` is durably quarantined!
    let run1 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == key1.command_id && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run1.state, "completed");
    assert_eq!(run1.failed, 1);
    assert_eq!(run1.committed_checkpoint, b"after-quarantine-batch");
    let first = subscription_summary(&h, &sub).await;
    assert_eq!(first["last_state"], "completed");
    assert_eq!(first["last_published"], 3);
    assert_eq!(first["last_failed"], 1);
    assert_eq!(first["last_projection_quarantined"], 1);
    assert_eq!(first["settled_quarantine_count"], 1);
    assert_eq!(first["retry_count"], 0);
    assert!(
        jobs.pending_projections(&key1, "", 8)
            .await
            .unwrap()
            .is_empty()
    );

    let runtime1 = h
        .management
        .get_subscription(sub.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(runtime1.checkpoint, b"after-quarantine-batch");
    assert_eq!(runtime1.active_command_id, None);
    assert!(
        runtime1.retry_keys.is_empty(),
        "terminally quarantined target must not enter retry_keys"
    );

    let quarantines = h
        .management
        .store
        .list_projection_quarantines_for_command(SPACE, "management-fixture", &key1.command_id)
        .await
        .unwrap();
    assert_eq!(quarantines.len(), 1);
    assert_eq!(quarantines[0].source_id, "bad-1");
    assert_eq!(quarantines[0].source_version, "1");
    assert_eq!(
        failure.error_code.unwrap().to_i32(),
        quarantines[0].error_code
    );
    let code = connectrpc::ErrorCode::from_grpc_code(quarantines[0].error_code as u32).unwrap();
    assert_eq!(
        failure.diagnostic_label,
        Some(format!("connect/{}", code.as_str()))
    );
    let mut retained = compacted_results(&h, &key1).await;
    let rejected = retained
        .results
        .iter_mut()
        .find(|r| r.target_key == bad.target_key)
        .unwrap();
    assert_eq!(rejected.quarantine_active.take(), Some(true));
    assert_eq!(retained.results, live.results);

    let ext1 = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(ext1.quarantined_targets.contains_key("bad-1"));
    assert_eq!(ext1.quarantined_targets["bad-1"].version, "1");
    let proof1 = ext1.last_run_proof.expect("run proof");
    assert!(!proof1.succeeded);
    assert!(!proof1.all_expected_published_and_projected);
    assert!(proof1.checkpoint_settled);

    // Both healthy siblings landed cleanly in Catalog!
    let library = Library::local(h.route_owner.clone(), SPACE);
    let w1 = library
        .catalog()
        .works_for_file(&r_good1.object.item_id)
        .await
        .unwrap();
    let w2 = library
        .catalog()
        .works_for_file(&r_good2.object.item_id)
        .await
        .unwrap();
    assert_eq!(w1.len(), 1);
    assert_eq!(w1[0].summary.title, "Healthy Sibling 1");
    assert_eq!(w2.len(), 1);
    assert_eq!(w2[0].summary.title, "Healthy Sibling 2");
    drop(library);

    // Run 2: Force an immediate run where the provider re-offers `bad-1` at the SAME broken
    // version "1" AND also offers a fresh target `good-3` -> `bad-1` v1 MUST be excluded
    // immediately without re-looping, while `good-3` publishes cleanly!
    force_due(&h, &sub).await;
    let (claim2, root2) = claim_root(&h, &sub).await;
    let proof2 = claim2.lease_proof();
    let good3_meta = br#"{
        "author":{"external_id":{"namespace":"fixture","value":"author-q"}},
        "work":{"external_id":{"namespace":"fixture","value":"work-q3"},"title":"Healthy Sibling 3"},
        "media":{"external_id":{"namespace":"fixture","value":"media-q3"},"name":"good3.bin","kind":"file"}
    }"#;
    h.management
        .record_subscription_pull(
            &proof2,
            PullUpdate::Page {
                directory: root2.key.clone(),
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                candidate_checkpoint: b"after-run-2".to_vec(),
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: vec![
                    SourceTarget {
                        id: "bad-1".into(),
                        name: "bad1.bin".into(),
                        directory: false,
                        version: "1".into(),
                        size: Some(3),
                        public_metadata: INVALID.to_vec(),
                    },
                    SourceTarget {
                        id: "good-3".into(),
                        name: "good3.bin".into(),
                        directory: false,
                        version: "1".into(),
                        size: Some(3),
                        public_metadata: good3_meta.to_vec(),
                    },
                ],
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();

    let mut run2_dispatched = Vec::new();
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof2)
            .await
            .unwrap()
        {
            PullWork::File { target, .. } => {
                run2_dispatched.push((target.id.clone(), target.version.clone()));
                let snap = jobs.target(&proof2.key, &target.key()).await.unwrap();
                publish_file(&h, &claim2, &snap).await;
            }
            PullWork::Complete => break,
            _ => panic!("unexpected pull work in Run 2"),
        }
    }
    assert_eq!(
        run2_dispatched,
        vec![("good-3".to_owned(), "1".to_owned())],
        "quarantined (bad-1, v1) must be excluded on subsequent runs and never re-loop"
    );
    h.management
        .complete_subscription_pull(&proof2)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let run2 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == proof2.key.command_id && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run2.state, "completed");
    assert_eq!(run2.failed, 0);
    assert_eq!(run2.committed_checkpoint, b"after-run-2");
    let second = subscription_summary(&h, &sub).await;
    assert_eq!(second["last_published"], 1);
    assert_eq!(second["last_failed"], 0);
    assert_eq!(second["last_projection_quarantined"], 0);
    assert_eq!(second["settled_quarantine_count"], 1);
    let recheck = compacted_results(&h, &proof2.key).await;
    let skipped = recheck
        .results
        .iter()
        .find(|r| r.target_key == bad.target_key)
        .unwrap();
    assert_eq!(skipped.outcome, "excluded");
    assert!(skipped.failure.as_option().is_none());
    assert_eq!(skipped.quarantine_active, None);
    let original = command_results(&h, &key1).await;
    let still_active = original
        .results
        .iter()
        .find(|r| r.target_key == bad.target_key)
        .unwrap();
    assert_eq!(still_active.quarantine_active, Some(true));

    // Run 3: If the provider fixes `bad-1` with a NEW version "2" and valid metadata,
    // it passes through exclusion, projects cleanly, and clears `bad-1` from `quarantined_targets`!
    force_due(&h, &sub).await;
    let (claim3, root3) = claim_root(&h, &sub).await;
    let proof3 = claim3.lease_proof();
    let fixed_bad1_meta = br#"{
        "author":{"external_id":{"namespace":"fixture","value":"author-q"}},
        "work":{"external_id":{"namespace":"fixture","value":"work-bad1-fixed"},"title":"Fixed Bad 1"},
        "media":{"external_id":{"namespace":"fixture","value":"media-bad1-fixed"},"name":"bad1-fixed.bin","kind":"file"}
    }"#;
    h.management
        .record_subscription_pull(
            &proof3,
            PullUpdate::Page {
                directory: root3.key.clone(),
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                candidate_checkpoint: b"after-run-3".to_vec(),
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: vec![SourceTarget {
                    id: "bad-1".into(),
                    name: "bad1-fixed.bin".into(),
                    directory: false,
                    version: "2".into(),
                    size: Some(3),
                    public_metadata: fixed_bad1_meta.to_vec(),
                }],
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();
    let mut run3_dispatched = Vec::new();
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof3)
            .await
            .unwrap()
        {
            PullWork::File { target, .. } => {
                run3_dispatched.push((target.id.clone(), target.version.clone()));
                // Mark failed transiently so Run 3 verifies newer-version admission and
                // stale v1 quarantine eviction without mutating already-published File types.
                h.management
                    .record_subscription_pull(
                        &proof3,
                        PullUpdate::TargetFailed {
                            target_key: target.key(),
                            code: connectrpc::ErrorCode::Unavailable.grpc_code() as i32,
                        },
                    )
                    .await
                    .unwrap();
            }
            PullWork::Complete => break,
            _ => panic!("unexpected pull work in Run 3"),
        }
    }
    assert_eq!(
        run3_dispatched,
        vec![("bad-1".to_owned(), "2".to_owned())],
        "fixed newer version of previously quarantined target must be allowed through"
    );
    h.management
        .complete_subscription_pull(&proof3)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let run3 = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(sub.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == proof3.key.command_id && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run3.state, "failed");
    assert_eq!(run3.failed, 1);
    let third = subscription_summary(&h, &sub).await;
    assert_eq!(third["last_failed"], 1);
    assert_eq!(third["last_projection_quarantined"], 0);
    assert_eq!(third["settled_quarantine_count"], 0);
    let newer = command_results(&h, &proof3.key).await;
    let retry = newer
        .results
        .iter()
        .find(|r| r.target_key == bad.target_key)
        .unwrap();
    assert_ne!(retry.version_digest, bad.version_digest);
    assert_eq!(retry.outcome, "failed");
    assert_eq!(retry.quarantine_active, None);
    let retry_failure = retry.failure.as_option().unwrap();
    assert_eq!(retry_failure.operation, "subscription_pull");
    assert_eq!(
        retry_failure.error_code.unwrap().to_i32(),
        connectrpc::ErrorCode::Unavailable.grpc_code() as i32
    );
    // Clearing the subscription's current exclusion must not rewrite the old command.
    let mut history = command_results(&h, &key1).await;
    let released = history
        .results
        .iter_mut()
        .find(|r| r.target_key == bad.target_key)
        .unwrap();
    assert_eq!(released.quarantine_active.take(), Some(false));
    assert_eq!(history.results, retained.results);
    let ext3 = h
        .management
        .store
        .read_subscription_ext(SPACE, "management-fixture", &sub.item_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !ext3.quarantined_targets.contains_key("bad-1"),
        "admitting a newer version must clear the prior v1 quarantine entry"
    );
    assert!(h.finish().await.is_none());
}
