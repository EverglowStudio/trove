//! Actual Control RPCs, provider streams, File publication and local progress.
#[cfg(feature = "scheduler-fixture")]
mod account_pair;
mod interrupts;
mod pair;
mod partial;
mod provider_route;

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
};
use weft_ingest::jobs::{JobBudget, JobRecord};

const SPACE: &str = "subscription-contract";

fn draft(node: &str) -> SubscriptionDraft {
    SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Fixture".into(),
        source_provider: "management-fixture".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: "subscription-source".into(),
        },
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: node.into(),
            parent_item_id: None,
            account_ref: None,
            route_policy: SubscriptionRoute::Direct,
            filters: Default::default(),
            initial_window: None,
        },
    }
}

fn update(
    key: &SubscriptionKey,
    expected_revision: u64,
    config: &SubscriptionConfig,
) -> UpdateSubscriptionRequest {
    UpdateSubscriptionRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        config_json: serde_json::to_vec(config).unwrap(),
        expected_revision,
        ..Default::default()
    }
}

async fn until<T>(mut check: impl AsyncFnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(35), async {
        let mut poll = tokio::time::interval(Duration::from_millis(60));
        loop {
            poll.tick().await;
            if let Some(value) = check().await {
                return value;
            }
        }
    })
    .await
    .expect("timed out waiting for committed subscription state")
}

async fn contract(database: Option<String>) {
    if let Some(url) = &database {
        weft_core::service::Owner::migrate(url).await.unwrap();
    }
    let h = Harness::database_with_budget(database, None, JobBudget::new(1).unwrap()).await;
    let local = h.platform.identity().await.unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut draft = draft(&local);
    let ensure = EnsureSubscriptionRequest {
        workspace_id: SPACE.into(),
        command_id: id(),
        draft_json: serde_json::to_vec(&draft).unwrap(),
        ..Default::default()
    };
    let entry = client
        .ensure_subscription(ensure.clone())
        .await
        .unwrap()
        .into_owned();
    let initial_rev = entry.revision;
    let mut rev = entry.revision;
    let key = entry.key.into_option().unwrap();
    let seed = SeedSubscriptionRuntimeRequest {
        key: Some(key.clone()).into(),
        checkpoint: b"head-1".to_vec(),
        skip_keys: vec!["skipped".into()],
        retry_keys: vec!["subscription-file".into(), "unseen".into()],
        ..Default::default()
    };
    client
        .seed_subscription_runtime(seed.clone())
        .await
        .unwrap();
    client
        .seed_subscription_runtime(seed.clone())
        .await
        .unwrap();
    let mut other_seed = seed;
    other_seed.checkpoint.push(42);
    assert_eq!(
        client
            .seed_subscription_runtime(other_seed)
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    let window = PutSubscriptionBackfillRequest {
        key: Some(key.clone()).into(),
        window_id: id(),
        after: b"lo".to_vec(),
        through: b"hi".to_vec(),
        dry_run: true,
        ..Default::default()
    };
    client
        .put_subscription_backfill(window.clone())
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    until(async || {
        let state = client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .into_option()
            .unwrap();
        state.backfills[0].previewed.then_some(())
    })
    .await;
    let state = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned()
        .runtime
        .into_option()
        .unwrap();
    assert!(!state.backfills[0].completed);
    assert_eq!(state.checkpoint, b"head-1");
    assert!(
        h.management
            .jobs(JobPage {
                limit: 2,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    let summary = h
        .cli(&["subscription", "summary", "--workspace", SPACE], &[])
        .await;
    assert!(summary.status.success());
    let summary: serde_json::Value = serde_json::from_slice(&summary.stdout).unwrap();
    let last = &summary["subscriptions"][0];
    assert_eq!(last["last_preview_candidates"], 1);
    assert_eq!(last["last_skipped"], 1);
    assert_eq!(
        last["last_skip_counts"],
        serde_json::json!([{
            "unit": "SKIP_UNIT_UNKNOWN", "reason": "SKIP_REASON_UNKNOWN", "count": "1"
        }])
    );
    let mut live = window;
    live.expected_revision = 1;
    live.dry_run = false;
    client
        .put_subscription_backfill(live.clone())
        .await
        .unwrap();
    client
        .put_subscription_backfill(live.clone())
        .await
        .unwrap();
    draft.config.enabled = true;
    rev = client
        .update_subscription(update(&key, rev, &draft.config))
        .await
        .unwrap()
        .into_owned()
        .revision;
    let mut gate = match tokio::time::timeout(Duration::from_secs(10), h.events.accept()).await {
        Ok(gate) => gate.unwrap().0,
        Err(_) => {
            let history = client
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(key.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned();
            let runtime = client
                .get_subscription(key.clone())
                .await
                .unwrap()
                .into_owned()
                .runtime
                .into_option()
                .unwrap();
            let logs =
                std::fs::read_to_string(h.root.path().join("logs/host.jsonl")).unwrap_or_default();
            panic!(
                "file Read was not admitted, history={history:?} runtime={runtime:?} logs={logs}"
            );
        }
    };
    assert_eq!(gate.read_u8().await.unwrap(), b's');
    draft.config.enabled = false;
    let paused = client
        .update_subscription(update(&key, rev, &draft.config))
        .await
        .unwrap()
        .into_owned();
    rev = paused.revision;
    let local_command = paused
        .runtime
        .active_command_id
        .clone()
        .expect("NAS run is still active");
    let job_key = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: local_command.clone(),
    };
    let JobRecord::Full(active) = h.ingest.jobs().query(&job_key).await.unwrap() else {
        panic!("provider read in progress");
    };
    assert_eq!(active.state, weft_ingest::jobs::JobState::Running);
    let mut archive_completed = live.clone();
    archive_completed.archive = true;
    archive_completed.expected_revision = 2;
    assert_eq!(
        client
            .put_subscription_backfill(archive_completed.clone())
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    let mut remote = draft.config.clone();
    remote.execution_node_id = "peer-mac".into();
    assert_eq!(
        client
            .update_subscription(update(&key, rev, &remote))
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    assert_eq!(
        client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned(),
        paused
    );
    gate.write_all(b"r").await.unwrap();
    drop(gate);
    let history = until(async || {
        let h = client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        h.runs.iter().any(|r| r.state == "completed").then_some(h)
    })
    .await;
    assert_eq!(history.runs.len(), 2);
    let run = history.runs.last().unwrap();
    assert_eq!(run.published, 1);
    assert_eq!(run.skipped, 1);
    assert_eq!(history.runs[0].preview_candidates, Some(1));
    assert_eq!(run.preview_candidates, None);
    assert_eq!(history.runs[0].skip_counts, run.skip_counts);
    assert_eq!(run.skip_counts[0].reason, Some(SkipReason::Unknown.into()));
    assert_eq!(run.previous_checkpoint, b"head-1");
    assert_eq!(run.committed_checkpoint, b"head-1");
    assert_eq!(run.command_id, local_command);
    until(async || {
        matches!(
            h.ingest.jobs().query(&job_key).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    let state = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned()
        .runtime
        .into_option()
        .unwrap();
    assert!(state.backfills[0].completed);
    assert_eq!(state.retry_keys, ["unseen"]);
    assert_eq!(state.skip_keys, ["skipped"]);
    assert_eq!(state.checkpoint, b"head-1");
    let (digest, next) = h
        .management
        .store
        .subscription_digests("", 1)
        .await
        .unwrap();
    assert!(next.is_empty());
    assert_eq!(digest[0].backfill_completed, 1);
    assert!(digest[0].last_run_at_ms.is_some());
    // Archive keeps completed receipts and a pending window's unfinished state.
    let kept = client
        .put_subscription_backfill(archive_completed)
        .await
        .unwrap()
        .into_owned();
    assert!(kept.runtime.backfills[0].completed && kept.runtime.backfills[0].archived);
    let mut pending = PutSubscriptionBackfillRequest {
        key: Some(key.clone()).into(),
        window_id: id(),
        after: b"older".to_vec(),
        through: b"old".to_vec(),
        ..Default::default()
    };
    client
        .put_subscription_backfill(pending.clone())
        .await
        .unwrap();
    pending.expected_revision = 1;
    pending.archive = true;
    let mut wrong = pending.clone();
    wrong.after = b"other".to_vec();
    assert_eq!(
        client
            .put_subscription_backfill(wrong)
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    let held = client
        .put_subscription_backfill(pending.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        held,
        client
            .put_subscription_backfill(pending)
            .await
            .unwrap()
            .into_owned()
    );
    let held_window = &held.runtime.backfills[1];
    assert!(held_window.archived && !held_window.completed && !held_window.previewed);
    assert_eq!(held_window.revision, 2);
    assert_eq!(held.runtime.checkpoint, b"head-1");
    let before = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned();
    let replayed = client
        .ensure_subscription(ensure.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(replayed.key, before.key);
    assert_eq!(replayed.draft_json, before.draft_json);
    assert_eq!(replayed.runtime, before.runtime);
    assert_eq!(replayed.revision, initial_rev);
    assert_eq!(before.revision, rev);
    let mut move_and_enable = remote.clone();
    move_and_enable.enabled = true;
    assert_eq!(
        client
            .update_subscription(update(&key, rev, &move_and_enable))
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    let move_to_mac = update(&key, rev, &remote);
    rev = client
        .update_subscription(move_to_mac.clone())
        .await
        .unwrap()
        .into_owned()
        .revision;
    remote.enabled = true;
    rev = client
        .update_subscription(update(&key, rev, &remote))
        .await
        .unwrap()
        .into_owned()
        .revision;
    let assignment = until(async || {
        h.management
            .store
            .pull_subscription_assignments("peer-mac", "", 1)
            .await
            .unwrap()
            .pop()
    })
    .await;
    assert_eq!(assignment.request.target_node, local);
    assert_eq!(
        assignment.request.incremental,
        Some(weft_ingest::IncrementalDiscovery::Checkpoint(
            b"head-1".to_vec()
        ))
    );
    assert_eq!(assignment.subscription_id, key.item_id);
    let cmd = assignment.request.key.command_id.clone();
    let local_scope = h.ingest.jobs().query(&job_key).await.unwrap();
    let JobRecord::Compacted(local_receipt) = local_scope else {
        panic!("missing compacted receipt");
    };
    assert_eq!(
        assignment.request.publication_scope,
        local_receipt.root.publication_scope
    );
    assert!(
        h.management
            .store
            .pull_subscription_assignment("peer-else", &cmd)
            .await
            .is_err()
    );
    assert!(
        h.management
            .store
            .pull_subscription_assignment("peer-mac", &local_command)
            .await
            .is_err()
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&assignment.start.context_json).unwrap()["retry_keys"],
        serde_json::json!(["unseen"])
    );
    let receipt = client
        .update_subscription(move_to_mac.clone())
        .await
        .unwrap()
        .into_owned();
    let original: SubscriptionDraft = serde_json::from_slice(&receipt.draft_json).unwrap();
    assert!(!original.config.enabled);
    assert_eq!(original.config.execution_node_id, "peer-mac");
    let created = client
        .ensure_subscription(ensure)
        .await
        .unwrap()
        .into_owned();
    assert_eq!(created.key.as_option(), Some(&key));
    let initial: SubscriptionDraft = serde_json::from_slice(&created.draft_json).unwrap();
    assert_eq!(initial.config, draft.config);
    assert_eq!(initial.config.execution_node_id, local);
    assert_eq!(
        created.runtime.active_command_id.as_deref(),
        Some(cmd.as_str())
    );
    let current = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned();
    let current_draft: SubscriptionDraft = serde_json::from_slice(&current.draft_json).unwrap();
    assert_eq!(current_draft.config, remote);
    assert_eq!(
        current.runtime.active_command_id.as_deref(),
        Some(cmd.as_str())
    );
    let mut conflict = move_to_mac;
    conflict.config_json = serde_json::to_vec(&remote).unwrap();
    assert_eq!(
        client.update_subscription(conflict).await.unwrap_err().code,
        connectrpc::ErrorCode::Aborted
    );
    remote.enabled = false;
    rev = client
        .update_subscription(update(&key, rev, &remote))
        .await
        .unwrap()
        .into_owned()
        .revision;
    h.management.cancel(&cmd).await.unwrap();
    until(async || {
        client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .active_command_id
            .is_none()
            .then_some(())
    })
    .await;
    client
        .update_subscription(update(&key, rev, &draft.config))
        .await
        .unwrap();
    assert_eq!(
        h.management
            .store
            .pull_subscription_assignment("peer-mac", &cmd)
            .await
            .unwrap()
            .request,
        assignment.request
    );
    assert!(
        h.management
            .store
            .pull_subscription_assignments("peer-mac", "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .checkpoint,
        b"head-1"
    );
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sqlite_subscription_run_contract() {
    contract(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh, isolated PostgreSQL database"]
async fn pg_subscription_run_contract() {
    contract(Some(std::env::var("TROVE_TEST_DATABASE_URL").unwrap())).await;
}

#[tokio::test]
async fn scheduler_can_only_reassign_in_its_configured_workspace() {
    let h = Harness::open().await;
    h.management.start_scheduler("another-workspace");
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut draft = draft(&h.platform.identity().await.unwrap());
    let created = client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let key = created.key.into_option().unwrap();
    draft.config.interval_secs += 1;
    let unchanged_node = client
        .update_subscription(update(&key, created.revision, &draft.config))
        .await
        .unwrap()
        .into_owned();
    assert!(unchanged_node.runtime.active_command_id.is_none());
    draft.config.execution_node_id = "another-node".into();
    assert_eq!(
        client
            .update_subscription(update(&key, unchanged_node.revision, &draft.config))
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::Aborted
    );
    assert_eq!(
        client.get_subscription(key).await.unwrap().into_owned(),
        unchanged_node
    );
    drop(client);
    assert!(h.finish().await.is_none());
}

async fn fixture_account(h: &Harness, status: &str) -> (String, u64) {
    fixture_account_named(h, "account", status).await
}

async fn fixture_account_named(h: &Harness, remote_id: &str, status: &str) -> (String, u64) {
    let account = id();
    h.management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account.clone(),
                        provider: "management-fixture".into(),
                        remote_id: remote_id.into(),
                        label: format!("Account {remote_id}"),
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
    let revision = h
        .management
        .store
        .put_credential(
            &account,
            0,
            serde_json::to_vec(&serde_json::json!({"credentials":{"status":status}})).unwrap(),
            &id(),
        )
        .await
        .unwrap();
    (account, revision.revision)
}

async fn auth_subscription(
    h: &Harness,
    client: &rpc::UnixClient,
    account: &str,
    enabled: bool,
    interval_secs: u32,
) -> SubscriptionKey {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.value = "subscription-auth".into();
    draft.config.account_ref = Some(account.into());
    draft.config.interval_secs = interval_secs;
    draft.config.enabled = enabled;
    client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .key
        .into_option()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn failed_credentials_pause_and_refresh_resumes_incremental_head() {
    let h = Harness::database_with_budget(None, None, JobBudget::new(1).unwrap()).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, old_revision) = fixture_account(&h, "expired").await;
    let key = auth_subscription(&h, &client, &account, true, 1).await;
    h.management.start_scheduler(SPACE);
    until(async || {
        let (rows, _) = h
            .management
            .store
            .subscription_digests("", 10)
            .await
            .unwrap();
        let row = rows.first()?;
        (row.paused_for_credentials
            && row.last_error == Some(TaskErrorCode::Unauthenticated)
            && row.next_run_at_ms.is_none())
        .then_some(())
    })
    .await;
    let failed = client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .runs
        .remove(0);
    assert_eq!(
        failed.error.unwrap().as_known(),
        Some(TaskErrorCode::Unauthenticated)
    );
    assert!(
        client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .checkpoint
            .is_empty()
    );
    for enabled in [false, true] {
        let receipt = client
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                enabled,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        let draft: SubscriptionDraft = serde_json::from_slice(&receipt.draft_json).unwrap();
        assert_eq!(draft.config.enabled, enabled);
        assert_eq!(
            receipt.runtime.paused_reason.as_deref(),
            Some("credentials")
        );
    }
    h.management
        .store
        .put_credential(
            &account,
            old_revision,
            br#"{"credentials":{"status":"ready"}}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        let history = client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        (history
            .runs
            .iter()
            .filter(|r| r.state == "completed")
            .count()
            >= 2)
            .then_some(history)
    })
    .await;
    let history = client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let recovered = history
        .runs
        .iter()
        .find(|r| r.command_id == failed.command_id)
        .unwrap();
    assert_eq!(recovered.state, "completed");
    assert_eq!(recovered.started_at_ms, failed.started_at_ms);
    assert_eq!(recovered.committed_checkpoint, b"auth-head");
    let original = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: failed.command_id.clone(),
    };
    assert!(
        matches!(h.ingest.jobs().query(&original).await.unwrap(), JobRecord::Compacted(receipt) if receipt.key == original)
    );
    let last = history.runs.last().unwrap();
    assert_eq!(last.previous_checkpoint, b"auth-head");
    assert_eq!(last.committed_checkpoint, b"auth-head");
    assert_eq!(last.published, 0);
    let (rows, _) = h
        .management
        .store
        .subscription_digests("", 1)
        .await
        .unwrap();
    assert!(!rows[0].paused_for_credentials);
    // Host close retains the original observed business failure through recovery.
    seal_idle(&h).await;
    h.management.close_for_shutdown().await.unwrap();
    let failure = h.management.close().await.unwrap_err();
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::Unauthenticated
    );
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shutdown_preview_keeps_route_cleanup_separate_from_history() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, _) = fixture_account(&h, "expired").await;
    let key = auth_subscription(&h, &client, &account, false, 3600).await;
    reject_route_retirement(&h).await;
    client
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: id(),
            after: vec![1],
            through: vec![2],
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let run = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run.state, "failed");
    assert_eq!(
        run.error.unwrap().as_known(),
        Some(TaskErrorCode::Unauthenticated)
    );
    drop(client);
    seal_idle(&h).await;
    h.management.close().await.unwrap();
    let shutdown = h.management.close_for_shutdown().await.unwrap_err();
    assert!(matches!(
        shutdown.cause,
        trove_management::Error::Route(weft_route::RouteError::Storage)
    ));
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shutdown_keeps_failed_result_index_after_successful_compaction_retry() {
    use sea_orm::ConnectionTrait;
    let h = Harness::open().await;
    let (_, failed) = start_fixture_job(&h, "auth-failure").await;
    let first = failed.wait().await.unwrap_err();
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, _) = fixture_account(&h, "ready").await;
    let key = auth_subscription(&h, &client, &account, true, 3600).await;
    h.platform
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER reject_result_index BEFORE INSERT ON trove_management_record
         WHEN NEW.kind = 'job-results' BEGIN SELECT RAISE(ABORT, 'fixture index unavailable'); END",
        )
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let completed = async |count: usize| {
        until(async || {
            let runs = h
                .management
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(key.clone()).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .runs;
            (runs.iter().filter(|run| run.state == "completed").count() >= count).then_some(runs)
        })
        .await
    };
    let command = completed(1).await.remove(0).command_id;
    let entry = h.management.get_subscription(key.clone()).await.unwrap();
    // The scheduler processes the compact queue before dispatching a second
    // run. Its settlement proves an indexing pass occurred with the trigger set.
    let next = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: entry.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(next.status, "accepted");
    completed(2).await;
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command,
    };
    assert!(matches!(
        h.ingest.jobs().query(&job).await.unwrap(),
        JobRecord::Full(_)
    ));
    h.platform
        .connection()
        .execute_unprepared("DROP TRIGGER reject_result_index")
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        matches!(
            h.ingest.jobs().query(&job).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    drop(client);
    seal_idle(&h).await;
    assert_eq!(h.management.close().await.unwrap_err().id, first.id);
    let shutdown = h.management.close_for_shutdown().await.unwrap_err();
    assert!(matches!(
        shutdown.cause,
        trove_management::Error::Database(_)
    ));
    assert_eq!(h.finish().await, Some(first.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn disabled_preview_resumes_after_credential_refresh() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, revision) = fixture_account(&h, "expired").await;
    let key = auth_subscription(&h, &client, &account, false, 3600).await;
    let window = |lo: u8| PutSubscriptionBackfillRequest {
        key: Some(key.clone()).into(),
        window_id: id(),
        after: vec![lo],
        through: vec![lo + 1],
        dry_run: true,
        ..Default::default()
    };
    client.put_subscription_backfill(window(1)).await.unwrap();
    h.management.start_scheduler(SPACE);
    let paused = until(async || {
        let (rows, _) = h
            .management
            .store
            .subscription_digests("", 1)
            .await
            .unwrap();
        rows.into_iter().find(|row| {
            row.paused_for_credentials && row.last_error == Some(TaskErrorCode::Unauthenticated)
        })
    })
    .await;
    assert!(paused.next_run_at_ms.is_none());
    let history = || SubscriptionHistoryRequest {
        key: Some(key.clone()).into(),
        ..Default::default()
    };
    let failed = client
        .list_subscription_runs(history())
        .await
        .unwrap()
        .into_owned()
        .runs
        .remove(0);
    let pending = client
        .put_subscription_backfill(window(3))
        .await
        .unwrap()
        .into_owned();
    assert!(pending.runtime.next_check_at_ms.is_none());
    h.management
        .store
        .put_credential(
            &account,
            revision,
            br#"{"credentials":{"status":"ready"}}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    let state = until(async || {
        let entry = client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned();
        let state = entry.runtime.into_option().unwrap();
        state
            .backfills
            .iter()
            .all(|w| w.previewed && !w.completed)
            .then_some(state)
    })
    .await;
    assert!(
        state.active_command_id.is_none()
            && state.checkpoint.is_empty()
            && state.next_check_at_ms.is_none()
    );
    let runs = client
        .list_subscription_runs(history())
        .await
        .unwrap()
        .into_owned()
        .runs;
    assert_eq!(runs.len(), 3);
    assert_eq!(runs[0], failed);
    assert!(failed.finished_at_ms.is_some());
    assert_eq!(runs[1].window_id, failed.window_id);
    assert!(
        runs[1..]
            .iter()
            .all(|r| r.state == "previewed" && r.error.is_none())
    );
    let summary = h
        .cli(&["subscription", "summary", "--workspace", SPACE], &[])
        .await;
    assert!(summary.status.success());
    let summary: serde_json::Value = serde_json::from_slice(&summary.stdout).unwrap();
    let entry = &summary["subscriptions"][0];
    assert_eq!(entry["item_id"], key.item_id);
    assert_eq!(entry["last_state"], "previewed");
    assert_eq!(entry["last_run_at_ms"], runs.last().unwrap().started_at_ms);
    assert!(entry["last_error"].is_null());
    assert!(entry["last_diagnostic_label"].is_null());
    assert!(
        h.management
            .jobs(JobPage {
                limit: 4,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn late_auth_failure_retries_the_command_with_the_new_credential() {
    let h = Harness::database_with_budget(None, None, JobBudget::new(1).unwrap()).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, old_revision) = fixture_account(&h, "expired-gated").await;
    let key = auth_subscription(&h, &client, &account, true, 3600).await;
    h.management.start_scheduler(SPACE);
    let (mut gate, _) = tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gate.read_u8().await.unwrap(), b'a');
    let before = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned();
    let command = before.runtime.active_command_id.as_ref().unwrap().clone();
    let new_revision = h
        .management
        .store
        .put_credential(
            &account,
            old_revision,
            br#"{"credentials":{"status":"ready"}}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap()
        .revision;
    assert!(new_revision > old_revision);
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let bound = h
        .platform
        .connection()
        .query_one(
            &Query::select()
                .column(Alias::new("paused_credential_revision"))
                .from(Alias::new("trove_subscription_runtime"))
                .and_where(Expr::col(Alias::new("active_command_id")).eq(&command))
                .to_owned(),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get::<Option<i64>>("", "paused_credential_revision")
        .unwrap();
    assert_eq!(bound, Some(old_revision as i64));
    gate.write_u8(b'r').await.unwrap();
    let job_key = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    };
    until(async || {
        matches!(
            h.ingest.jobs().query(&job_key).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    let run = client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .runs
        .remove(0);
    assert_eq!(run.command_id, command);
    assert_eq!(run.state, "completed");
    assert!(run.error.is_none());
    let done = client.get_subscription(key).await.unwrap().into_owned();
    assert_eq!(done.runtime.checkpoint, b"auth-head");
    assert!(done.runtime.active_command_id.is_none() && done.runtime.paused_reason.is_none());
    drop(client);
    assert!(h.finish().await.is_some());
}

async fn gated_subscription(
    h: &Harness,
    client: &rpc::UnixClient,
    tag: &str,
    account: Option<&str>,
    enabled: bool,
) -> SubscriptionKey {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.namespace = format!("gated-{tag}");
    draft.external_id.value = format!("subscription-gated:{tag}");
    draft.config.account_ref = account.map(str::to_owned);
    draft.config.interval_secs = 3600;
    draft.config.enabled = enabled;
    client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .key
        .into_option()
        .unwrap()
}

async fn accept_tagged_gate(h: &Harness) -> (String, tokio::net::UnixStream) {
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .expect("timed out waiting for tagged provider gate")
        .unwrap();
    assert_eq!(stream.read_u8().await.unwrap(), b'g');
    let len = stream.read_u8().await.unwrap() as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await.unwrap();
    (String::from_utf8(buf).unwrap(), stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn scheduler_discovers_external_enable_and_reports_manual_queue_and_settlement() {
    // Keep tracing callsite registration independent of concurrently closing fixture hosts.
    let status = tokio::time::timeout(
        Duration::from_secs(60),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "subscription_runs::queue_log_host",
                "--ignored",
                "--nocapture",
            ])
            .kill_on_drop(true)
            .status(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(status.success());
}

// The logger deliberately drops simultaneous producers on contention.
// Serialize the fixture's producers so the contract can assert exact events.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
#[ignore = "isolated scheduler log contract host"]
async fn queue_log_host() {
    use trove_core::library::{ItemMutation, ItemRef, Library};

    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let library = Library::local(h.route_owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.value = "subscription-gated:queue".into();
    let item = catalog.ensure_subscription(id(), draft).await.unwrap();
    let key = SubscriptionKey {
        workspace_id: SPACE.into(),
        item_id: item.item_id.clone(),
        ..Default::default()
    };
    h.management.start_scheduler(SPACE);
    // Observe only local SQL, without implicitly reconciling the Catalog via get_subscription.
    let digest = async || {
        h.management
            .store
            .subscription_digests("", 8)
            .await
            .unwrap()
            .0
            .into_iter()
            .find(|row| row.subscription_id == item.item_id)
    };
    assert!(until(&digest).await.next_run_at_ms.is_none());
    let enabled = catalog
        .set_subscription_enabled(id(), item.item_id.clone(), true)
        .await
        .unwrap();
    let (tag, mut first) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "queue");
    first.write_u8(b'r').await.unwrap();
    until(async || {
        let entry = h.management.get_subscription(key.clone()).await.unwrap();
        (entry.runtime.active_command_id.is_none() && entry.runtime.checkpoint == b"gated-head")
            .then_some(())
    })
    .await;
    let receipt = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: enabled.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    let (tag, mut manual) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "queue");
    manual.write_u8(b'r').await.unwrap();
    let (wait, total) = until(async || {
        let logs = client
            .query_logs(QueryLogsRequest {
                filter: Some(HostLogFilter {
                    job_id: Some(receipt.run_command_id.clone()),
                    subscription_id: Some(item.item_id.clone()),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        let duration = |phase: TaskPhase, state: &str| {
            logs.entries
                .iter()
                .find(|e| {
                    e.target_key.is_none()
                        && e.stage_id.is_none()
                        && e.phase == Some(phase.into())
                        && e.stage_state.as_deref() == Some(state)
                })
                .and_then(|e| e.duration_ms)
        };
        let wait = duration(TaskPhase::Publish, "queued")?;
        let total = duration(TaskPhase::Cleanup, "completed")?;
        logs.entries.iter().find(|e| {
            e.diagnostic_label.as_deref() == Some("scheduler/dispatched")
                && e.phase == Some(TaskPhase::Queued.into())
                && e.duration_ms.is_some()
        })?;
        Some((wait, total))
    })
    .await;
    assert!(wait <= total);
    assert!(digest().await.unwrap().next_run_at_ms.is_some());
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(item.item_id.clone()),
            }],
        )
        .await
        .unwrap();
    until(async || digest().await?.next_run_at_ms.is_none().then_some(())).await;
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_a_running_subscription_settles_history_and_releases_its_account() {
    use trove_core::library::{ItemMutation, ItemRef, Library};

    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, _) = fixture_account_named(&h, "delete-running", "ready").await;
    let removed = gated_subscription(&h, &client, "removed", Some(&account), true).await;
    h.management.start_scheduler(SPACE);
    let (tag, mut gate) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "removed");
    let command = h
        .management
        .get_subscription(removed.clone())
        .await
        .unwrap()
        .runtime
        .active_command_id
        .clone()
        .unwrap();
    let peer = gated_subscription(&h, &client, "peer", Some(&account), true).await;
    Library::local(h.route_owner.clone(), SPACE)
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(removed.item_id.clone()),
            }],
        )
        .await
        .unwrap();
    gate.write_u8(b'r').await.unwrap();

    let (tag, mut next) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "peer");
    let history = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(removed.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.runs.len(), 1);
    let run = &history.runs[0];
    assert_eq!(run.command_id, command);
    assert_eq!(run.state, "completed");
    assert!(run.finished_at_ms.is_some());
    assert_eq!(run.committed_checkpoint, b"gated-head");
    let (digests, _) = h
        .management
        .store
        .subscription_digests("", 8)
        .await
        .unwrap();
    let digest = digests
        .iter()
        .find(|row| row.subscription_id == removed.item_id)
        .unwrap();
    assert!(digest.next_run_at_ms.is_none() && !digest.paused_for_credentials);
    next.write_u8(b'r').await.unwrap();
    until(async || {
        let entry = h.management.get_subscription(peer.clone()).await.unwrap();
        (entry.runtime.active_command_id.is_none() && entry.runtime.checkpoint == b"gated-head")
            .then_some(())
    })
    .await;
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduler_serializes_same_account_while_running_other_accounts_and_anonymous_concurrently()
{
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (acct_a, _) = fixture_account_named(&h, "serial-a", "ready").await;
    let (acct_b, _) = fixture_account_named(&h, "serial-b", "ready").await;

    let sub_a1 = gated_subscription(&h, &client, "a1", Some(&acct_a), true).await;
    let sub_a2 = gated_subscription(&h, &client, "a2", Some(&acct_a), true).await;
    let sub_b1 = gated_subscription(&h, &client, "b1", Some(&acct_b), true).await;
    let sub_anon = gated_subscription(&h, &client, "anon", None, true).await;

    h.management.start_scheduler(SPACE);

    // Three gates MUST open concurrently: one for acct_a, one for acct_b, and one anonymous.
    let mut open = std::collections::BTreeMap::new();
    for _ in 0..3 {
        let (tag, stream) = accept_tagged_gate(&h).await;
        assert!(
            open.insert(tag.clone(), stream).is_none(),
            "duplicate gate for {tag}"
        );
    }
    assert!(open.contains_key("b1"), "acct_b must run concurrently");
    assert!(open.contains_key("anon"), "anonymous must run concurrently");
    let first_a = if open.contains_key("a1") {
        assert!(
            !open.contains_key("a2"),
            "same-account subscriptions must never execute concurrently"
        );
        "a1"
    } else {
        assert!(open.contains_key("a2"));
        "a2"
    };
    let (first_a_key, second_a_key, second_a_tag) = if first_a == "a1" {
        (&sub_a1, &sub_a2, "a2")
    } else {
        (&sub_a2, &sub_a1, "a1")
    };

    // Repeated scheduler wakes MUST NOT admit or launch the second acct_a subscription while
    // the first acct_a subscription is still active.
    for _ in 0..3 {
        h.management.wake_subscription_scheduler();
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), h.events.accept())
            .await
            .is_err(),
        "second subscription on the same account must wait for the first to finish"
    );
    assert!(
        client
            .get_subscription(first_a_key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .active_command_id
            .is_some()
    );
    assert!(
        client
            .get_subscription(second_a_key.clone())
            .await
            .unwrap()
            .into_owned()
            .runtime
            .active_command_id
            .is_none(),
        "waiting same-account subscription must not be admitted prematurely"
    );

    // Releasing the first acct_a subscription MUST wake and run the second acct_a subscription
    // immediately while acct_b and anonymous are STILL open.
    open.remove(first_a).unwrap().write_u8(b'r').await.unwrap();
    let (next_tag, mut second_a_gate) = accept_tagged_gate(&h).await;
    assert_eq!(next_tag, second_a_tag);
    second_a_gate.write_u8(b'r').await.unwrap();
    open.remove("b1").unwrap().write_u8(b'r').await.unwrap();
    open.remove("anon").unwrap().write_u8(b'r').await.unwrap();

    for key in [&sub_a1, &sub_a2, &sub_b1, &sub_anon] {
        until(async || {
            let entry = client
                .get_subscription(key.clone())
                .await
                .unwrap()
                .into_owned();
            (entry.runtime.active_command_id.is_none() && entry.runtime.checkpoint == b"gated-head")
                .then_some(())
        })
        .await;
    }
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn credential_pause_does_not_starve_account_and_unlock_recovery_resumes_without_revision_bump()
 {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (acct_a, rev1) = fixture_account_named(&h, "unlock-a", "ready").await;
    // Advance credential revision to 2 to match unlock-without-cookie-rotation scenarios.
    let rev2 = h
        .management
        .store
        .put_credential(
            &acct_a,
            rev1,
            serde_json::to_vec(&serde_json::json!({"credentials":{"status":"ready-v2"}})).unwrap(),
            &id(),
        )
        .await
        .unwrap()
        .revision;
    assert_eq!(rev2, 2);

    let sub_1 = gated_subscription(&h, &client, "u1", Some(&acct_a), true).await;
    let sub_2 = gated_subscription(&h, &client, "u2", Some(&acct_a), true).await;
    let sub_disabled = gated_subscription(&h, &client, "u-off", Some(&acct_a), false).await;

    h.management.start_scheduler(SPACE);

    // Both enabled subscriptions hit auth failure serially: pausing the first MUST NOT
    // occupy the account slot or starve the second.
    let mut paused_order = Vec::new();
    for _ in 0..2 {
        let (tag, mut gate) = accept_tagged_gate(&h).await;
        paused_order.push(tag);
        gate.write_u8(b'u').await.unwrap();
    }
    paused_order.sort();
    assert_eq!(paused_order, ["u1", "u2"]);

    for key in [&sub_1, &sub_2] {
        until(async || {
            let entry = client
                .get_subscription(key.clone())
                .await
                .unwrap()
                .into_owned();
            (entry.runtime.paused_reason.as_deref() == Some("credentials")
                && entry.runtime.next_check_at_ms.is_none())
            .then_some(())
        })
        .await;
    }

    // Invalid request: clear_credential_pause requires enabled = true.
    assert_eq!(
        client
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: id(),
                key: Some(sub_1.clone()).into(),
                enabled: false,
                clear_credential_pause: true,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::InvalidArgument
    );

    // Plain enabled=true toggle without clear_credential_pause preserves paused_reason.
    let kept = client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(sub_1.clone()).into(),
            enabled: true,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(kept.runtime.paused_reason.as_deref(), Some("credentials"));

    // Writing the identical credential payload is a revision no-op (still revision 2);
    // the scheduler must keep both paused until explicit unlock recovery.
    let same_rev = h
        .management
        .store
        .put_credential(
            &acct_a,
            rev2,
            serde_json::to_vec(&serde_json::json!({"credentials":{"status":"ready-v2"}})).unwrap(),
            &id(),
        )
        .await
        .unwrap()
        .revision;
    assert_eq!(same_rev, 2);
    h.management.wake_subscription_scheduler();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), h.events.accept())
            .await
            .is_err(),
        "unchanged credential revision must not auto-resume paused subscriptions"
    );

    // Operator unlocks the account without cookie rotation and runs bulk CLI recovery.
    let cli_reply = h
        .cli(
            &[
                "subscription",
                "resume",
                "--workspace",
                SPACE,
                "--account",
                &acct_a,
                "--clear-credential-pause",
            ],
            &[],
        )
        .await;
    assert!(
        cli_reply.status.success(),
        "{}",
        String::from_utf8_lossy(&cli_reply.stderr)
    );
    let resumed_json: serde_json::Value = serde_json::from_slice(&cli_reply.stdout).unwrap();
    assert_eq!(resumed_json["account_id"], acct_a);
    assert_eq!(resumed_json["resumed"].as_array().unwrap().len(), 2);

    // Manually disabled subscription MUST stay disabled.
    let disabled_after = client
        .get_subscription(sub_disabled.clone())
        .await
        .unwrap()
        .into_owned();
    let disabled_draft: SubscriptionDraft =
        serde_json::from_slice(&disabled_after.draft_json).unwrap();
    assert!(!disabled_draft.config.enabled);

    // Recovered subscriptions MUST run strictly 1-by-1 for acct_a, even though both were
    // resumed together while credential revision is still 2!
    let (first_tag, mut first_gate) = accept_tagged_gate(&h).await;
    assert!(first_tag == "u1" || first_tag == "u2");
    h.management.wake_subscription_scheduler();
    assert!(
        tokio::time::timeout(Duration::from_millis(200), h.events.accept())
            .await
            .is_err(),
        "bulk-resumed same-account subscriptions must execute serially (1 at a time)"
    );
    first_gate.write_u8(b'r').await.unwrap();

    let (second_tag, mut second_gate) = accept_tagged_gate(&h).await;
    assert_ne!(second_tag, first_tag);
    assert!(second_tag == "u1" || second_tag == "u2");
    second_gate.write_u8(b'r').await.unwrap();

    for key in [&sub_1, &sub_2] {
        until(async || {
            let entry = client
                .get_subscription(key.clone())
                .await
                .unwrap()
                .into_owned();
            (entry.runtime.paused_reason.is_none()
                && entry.runtime.active_command_id.is_none()
                && entry.runtime.checkpoint == b"gated-head")
                .then_some(())
        })
        .await;
    }

    // Credential revision NEVER had to change for unlock recovery to succeed.
    assert_eq!(
        h.management
            .store
            .credential_state(&acct_a)
            .await
            .unwrap()
            .revision,
        2
    );

    // Summary includes account_ref for operator lookup.
    let summary = h
        .cli(&["subscription", "summary", "--workspace", SPACE], &[])
        .await;
    assert!(summary.status.success());
    let summary_json: serde_json::Value = serde_json::from_slice(&summary.stdout).unwrap();
    assert!(
        summary_json["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["account_ref"] == acct_a)
    );

    // Also verify single-item CLI `--clear-credential-pause` on a freshly paused subscription.
    let sub_single = gated_subscription(&h, &client, "u-single", Some(&acct_a), true).await;
    let (tag, mut gate) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "u-single");
    gate.write_u8(b'u').await.unwrap();
    until(async || {
        let entry = client
            .get_subscription(sub_single.clone())
            .await
            .unwrap()
            .into_owned();
        (entry.runtime.paused_reason.as_deref() == Some("credentials")).then_some(())
    })
    .await;
    let single_reply = h
        .cli(
            &[
                "subscription",
                "resume",
                &sub_single.item_id,
                "--workspace",
                SPACE,
                "--clear-credential-pause",
            ],
            &[],
        )
        .await;
    assert!(
        single_reply.status.success(),
        "{}",
        String::from_utf8_lossy(&single_reply.stderr)
    );
    let single_entry: SubscriptionEntry = serde_json::from_slice(&single_reply.stdout).unwrap();
    assert!(single_entry.runtime.paused_reason.is_none());
    assert!(single_entry.runtime.active_command_id.is_none());
    let (tag, mut gate) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "u-single");
    gate.write_u8(b'r').await.unwrap();
    until(async || {
        let entry = client
            .get_subscription(sub_single.clone())
            .await
            .unwrap()
            .into_owned();
        (entry.runtime.paused_reason.is_none()
            && entry.runtime.active_command_id.is_none()
            && entry.runtime.checkpoint == b"gated-head")
            .then_some(())
    })
    .await;

    drop(client);
    assert!(h.finish().await.is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn scheduler_serializes_remote_pull_admissions_per_account_on_same_node() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (acct_a, _) = fixture_account_named(&h, "pull-a", "ready").await;
    let (acct_b, _) = fixture_account_named(&h, "pull-b", "ready").await;
    let remote_node = "peer-worker-node";

    let make_remote = |tag: &str, acct: &str| {
        let mut d = draft(remote_node);
        d.external_id.namespace = format!("pull-{tag}");
        d.external_id.value = format!("subscription-gated:{tag}");
        d.config.account_ref = Some(acct.into());
        d.config.enabled = true;
        d
    };
    let mut keys = Vec::new();
    for (tag, acct) in [("a1", &acct_a), ("a2", &acct_a), ("b1", &acct_b)] {
        let entry = client
            .ensure_subscription(EnsureSubscriptionRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                draft_json: serde_json::to_vec(&make_remote(tag, acct)).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        keys.push(entry.key.into_option().unwrap());
    }

    h.management.start_scheduler(SPACE);

    // Scheduler MUST admit at most 1 remote pull per (remote_node, acct_a), while admitting
    // acct_b concurrently (2 total assignments, one for acct_a and one for acct_b).
    let assignments = until(async || {
        let list = h
            .management
            .store
            .pull_subscription_assignments(remote_node, "", 16)
            .await
            .unwrap();
        (list.len() == 2).then_some(list)
    })
    .await;
    for _ in 0..3 {
        h.management.wake_subscription_scheduler();
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    let after_wakes = h
        .management
        .store
        .pull_subscription_assignments(remote_node, "", 16)
        .await
        .unwrap();
    assert_eq!(
        after_wakes.len(),
        2,
        "second remote pull on the same account must wait until the first finishes"
    );
    let acct_set: std::collections::BTreeSet<_> = assignments
        .iter()
        .filter_map(|a| a.start.account_id.clone())
        .collect();
    assert_eq!(
        acct_set,
        std::collections::BTreeSet::from([acct_a.clone(), acct_b.clone()])
    );

    use trove_management::subscription_pull::{PullClaim, PullUpdate};
    let finish_pull = async |claim: &weft_ingest::jobs::JobClaim| {
        let proof = claim.lease_proof();
        let root = weft_ingest::jobs::SourceTarget {
            id: claim.snapshot().request.source.clone(),
            name: "root".into(),
            version: "1".into(),
            directory: true,
            size: None,
            public_metadata: Vec::new(),
        };
        let dir_key = root.key();
        h.management
            .record_subscription_pull(&proof, PullUpdate::Root(root))
            .await
            .unwrap();
        let _ = h
            .management
            .next_subscription_pull_work(&proof)
            .await
            .unwrap();
        h.management
            .record_subscription_pull(
                &proof,
                PullUpdate::Page {
                    directory: dir_key,
                    cursor: Vec::new(),
                    next_cursor: Vec::new(),
                    targets: Vec::new(),
                    candidate_checkpoint: b"pull-head".to_vec(),
                    confirmed_skips: 0,
                    skip_counts: Default::default(),
                    checkpoints: Vec::new(),
                },
            )
            .await
            .unwrap();
        h.management
            .complete_subscription_pull(&proof)
            .await
            .unwrap();
    };
    let PullClaim::Assigned((first_sub, first_start, first_claim)) = h
        .management
        .claim_subscription_pull(remote_node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected first pull claim");
    };
    let PullClaim::Assigned((second_sub, second_start, second_claim)) = h
        .management
        .claim_subscription_pull(remote_node, SPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected second pull claim for different account");
    };
    assert_ne!(first_sub, second_sub);
    assert_ne!(first_start.account_id, second_start.account_id);

    // Complete the acct_a remote pull -> scheduler settles it and admits the remaining acct_a sub.
    let acct_a_claim = if first_start.account_id.as_deref() == Some(acct_a.as_str()) {
        &first_claim
    } else {
        &second_claim
    };
    finish_pull(acct_a_claim).await;

    let (third_sub, third_start, third_claim) = until(async || {
        match h
            .management
            .claim_subscription_pull(remote_node, SPACE, "", None)
            .await
            .unwrap()
        {
            PullClaim::Assigned(claimed) => Some(claimed),
            _ => None,
        }
    })
    .await;
    assert_eq!(third_start.account_id.as_deref(), Some(acct_a.as_str()));
    assert_ne!(third_sub, first_sub);
    assert_ne!(third_sub, second_sub);
    finish_pull(&third_claim).await;

    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn active_digest_shows_due_peer_and_the_account_holding_its_slot() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (account, _) = fixture_account_named(&h, "digest-queue", "ready").await;
    let _disabled = gated_subscription(&h, &client, "disabled", Some(&account), false).await;
    let a = gated_subscription(&h, &client, "first", Some(&account), true).await;
    let b = gated_subscription(&h, &client, "second", Some(&account), true).await;
    h.management.start_scheduler(SPACE);
    let (tag, mut gate) = accept_tagged_gate(&h).await;
    let (running, waiting) = if tag == "first" { (&a, &b) } else { (&b, &a) };
    let digest = client
        .get_status_digest(StatusDigestRequest {
            active: true,
            workspace_id: Some(SPACE.into()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(digest.credentials.is_empty());
    assert!(digest.storage.store_sizes_omitted);
    assert!(digest.subscriptions_truncated);
    assert_eq!(digest.subscriptions[0].subscription_id, running.item_id);
    let output = h
        .cli(&["status-digest", "--active", "--workspace", SPACE], &[])
        .await;
    assert!(output.status.success(), "{:?}", output.stderr);
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let subs = json["subscriptions"].as_array().unwrap();
    assert_eq!(subs.len(), 2);
    assert!(subs[0]["active_command_id"].is_string());
    assert_eq!(subs[1]["subscription_id"], waiting.item_id);
    assert_eq!(subs[1]["account_id"], account);
    assert_eq!(subs[1]["due"], true);
    assert_eq!(subs[1]["blocked_reason"], "account_busy");
    assert_eq!(subs[1]["blocked_by_subscription_id"], running.item_id);
    assert!(subs[1]["active_command_id"].is_null());
    gate.write_u8(b'r').await.unwrap();
    let (_, mut second) = accept_tagged_gate(&h).await;
    second.write_u8(b'r').await.unwrap();
    until(async || {
        let entry = client
            .get_subscription(waiting.clone())
            .await
            .unwrap()
            .into_owned();
        (entry.runtime.checkpoint == b"gated-head").then_some(())
    })
    .await;
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn preview_failure_preserves_received_counts_without_committing_a_head() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.value = "subscription-partial-preview".into();
    let key = client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .key
        .into_option()
        .unwrap();
    client
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: id(),
            after: vec![1],
            through: vec![2],
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let run = until(async || {
        client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run.state, "failed");
    assert_eq!((run.discovered, run.skipped, run.published), (3, 2, 0));
    assert_eq!(run.preview_candidates, Some(1));
    assert_eq!(run.skip_counts.len(), 2);
    assert_eq!(
        run.skip_counts[0].reason,
        Some(SkipReason::PermissionDenied.into())
    );
    assert_eq!(
        run.skip_counts[1].reason,
        Some(SkipReason::PreviewOnly.into())
    );
    let state = client.get_subscription(key).await.unwrap().into_owned();
    assert!(state.runtime.checkpoint.is_empty());
    assert!(!state.runtime.backfills[0].previewed);
    assert!(
        h.management
            .jobs(JobPage {
                limit: 2,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    drop(client);
    assert!(h.finish().await.is_none());
}
