//! An SDK replacement cannot infer the remaining request budget from the artifact.
use super::*;

const RELEASED: i64 = START + 40_000;
const RESUME: i64 = RELEASED + 300_000;

async fn discover(h: &Harness, target: &str, instance: &str) -> Gate {
    let (tag, socket) = timeout(LIMIT, accept_tagged_gate(h))
        .await
        .unwrap_or_else(|_| panic!("no SDK Discover for {target}"));
    let gate = Gate(Some(socket));
    assert_eq!(tag, format!("{target}/{instance}"));
    gate
}

async fn expect_quiet(h: &Harness, due: &SubscriptionKey, account: &str, provider: &str, at: i64) {
    // The scheduler may finish a pass while the executor still sleeps on an
    // earlier clock value. Wait for this account's actual execution gate.
    let recheck = h
        .management
        .store
        .provider_window_recheck_for_test(SPACE, provider, account, at);
    tokio::select! {
        biased;
        (tag, socket) = accept_tagged_gate(h) => {
            Gate(Some(socket)).release().await;
            panic!("SDK Discover {tag} began {} ms before quota recovery", RESUME - at);
        }
        result = timeout(LIMIT, recheck) => {
            let until = result.expect("executor did not recheck the injected clock").unwrap();
            assert_eq!(until, RESUME);
        }
    }
    let pending = state(h, due).await;
    assert!(pending.active_command_id.is_some());
    assert_eq!(pending.checkpoint, FEED_HEAD);
}

async fn check(h: &Harness, clock: &AtomicI64) {
    let (account, _) = fixture_account(h, "ready").await;
    let (other, _) = fixture_account_named(h, "other", "ready").await;
    let original = h.management.plugins().await.plugins.pop().unwrap();
    assert!(!original.instance_id.is_empty());
    let due = subscribe(h, &account, QUOTA_DUE, 120).await;
    let mut scans = h.management.start_history_scheduler_for_test(SPACE);
    discover(h, QUOTA_DUE, &original.instance_id)
        .await
        .release()
        .await;
    let due_at = settled(h, &due, FEED_HEAD).await.next_check_at_ms.unwrap();
    assert_eq!(due_at, START + 120_000);
    let mut scan = async |at| {
        clock.store(at, Ordering::SeqCst);
        h.management.wake_subscription_scheduler();
        timeout(LIMIT, async {
            while scans.recv().await.unwrap().0 != at {}
        })
        .await
        .unwrap_or_else(|_| panic!("scheduler did not scan at {at}"));
    };

    // The same process still owns its budget. Hold this second call across
    // a clock advance to distinguish its start from its last possible request.
    scan(START + 20_000).await;
    let active = subscribe(h, &account, QUOTA_ACTIVE, 3600).await;
    let held = discover(h, QUOTA_ACTIVE, &original.instance_id).await;
    scan(RELEASED).await;
    held.release().await;
    let finished = settled(h, &active, FEED_HEAD).await;
    assert_eq!(finished.next_check_at_ms, Some(RELEASED + 3_600_000));

    h.management
        .remove_plugin(&original.plugin_id)
        .await
        .unwrap();
    scan(START + 80_000).await;
    let registration = fixture_registration(h.root.path().join("events.sock"));
    let replacement = h.management.register(registration, None).await.unwrap();
    assert_eq!(replacement.plugin_id, original.plugin_id);
    assert_eq!(replacement.artifact, original.artifact);
    assert!(!replacement.instance_id.is_empty());
    assert_ne!(replacement.instance_id, original.instance_id);

    scan(due_at).await;
    expect_quiet(h, &due, &account, &replacement.plugin_id, due_at).await;

    let peer = subscribe(h, &other, QUOTA_OTHER, 3600).await;
    discover(h, QUOTA_OTHER, &replacement.instance_id)
        .await
        .release()
        .await;
    settled(h, &peer, FEED_HEAD).await;
    scan(RESUME - 1).await;
    expect_quiet(h, &due, &account, &replacement.plugin_id, RESUME - 1).await;

    clock.store(RESUME, Ordering::SeqCst);
    h.management.wake_subscription_scheduler();
    let resumed = discover(h, QUOTA_DUE, &replacement.instance_id).await;
    let command = state(h, &due).await.active_command_id.unwrap();
    resumed.release().await;
    settled(h, &due, NEXT_HEAD).await;
    let history = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(due).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.runs.len(), 2);
    let run = history
        .runs
        .iter()
        .find(|r| r.command_id == command)
        .unwrap();
    assert_eq!(run.state, "completed");
    assert_eq!(run.previous_checkpoint, FEED_HEAD);
    assert_eq!(run.committed_checkpoint, NEXT_HEAD);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn same_artifact_replacement_respects_recent_account_usage() {
    replacement(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_respects_recent_usage_after_replacement() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    replacement(Some(url)).await;
}

async fn replacement(database: Option<String>) {
    if let Some(url) = &database {
        weft_core::service::Owner::migrate(url).await.unwrap();
    }
    let clock = Arc::new(AtomicI64::new(START));
    let read = clock.clone();
    let h = Harness::database_with_clock(
        database,
        None,
        JobBudget::new(2).unwrap(),
        None,
        Some(Arc::new(move || read.load(Ordering::SeqCst))),
    )
    .await;
    let result = AssertUnwindSafe(async {
        timeout(Duration::from_secs(40), check(&h, &clock))
            .await
            .expect("generation contract timed out");
    })
    .catch_unwind()
    .await;
    let error = timeout(
        Duration::from_secs(20),
        h.finish_with_gate_drain(result.is_err()),
    )
    .await
    .expect("generation fixture failed to drain");
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(error, None);
}
