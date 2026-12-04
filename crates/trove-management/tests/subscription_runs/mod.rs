//! Actual Control RPCs, provider streams, File publication and local progress.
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
                        remote_id: "account".into(),
                        label: "Account".into(),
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
    let failure = h.management.close().await.unwrap_err();
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::Unauthenticated
    );
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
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
