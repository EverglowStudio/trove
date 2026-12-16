use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use trove_management::api::{
    RunSubscriptionNowReceipt, RunSubscriptionNowRequest, SetSubscriptionEnabledRequest,
    SubscriptionRun, SubscriptionRuntimeState,
};
use weft_ingest::jobs::IncrementalDiscovery;

const START: i64 = 1_800_000_000_000;
const INTERVAL: i64 = 6 * 3_600_000;
const IMMEDIATE: &[u8] = br#"{"head": [1, "opaque"], "trove_next_check_at_ms": 0}"#;

async fn open(url: Option<String>, now: Arc<AtomicI64>) -> Harness {
    Harness::database_with_clock(
        url,
        None,
        Default::default(),
        None,
        Some(Arc::new(move || now.load(Ordering::SeqCst))),
    )
    .await
}

async fn enable(h: &Harness) -> SubscriptionKey {
    let (key, mut config) = ensure_disabled(h, "hinted").await;
    let entry = h.management.get_subscription(key.clone()).await.unwrap();
    config.enabled = true;
    config.interval_secs = (INTERVAL / 1000) as u32;
    h.management
        .update_subscription(UpdateSubscriptionRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            config_json: serde_json::to_vec(&config).unwrap(),
            expected_revision: entry.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    key
}

async fn state(h: &Harness, key: &SubscriptionKey) -> SubscriptionRuntimeState {
    h.management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap()
}

async fn manual(h: &Harness, key: &SubscriptionKey) -> RunSubscriptionNowReceipt {
    let entry = h.management.get_subscription(key.clone()).await.unwrap();
    h.management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: entry.revision,
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn complete(
    h: &Harness,
    key: &SubscriptionKey,
    previous: &[u8],
    candidate: &[u8],
    metadata: Option<&[u8]>,
) -> SubscriptionRun {
    let (claim, root) = claim_root(h, key).await;
    let proof = claim.lease_proof();
    match &claim.snapshot().request.incremental {
        Some(IncrementalDiscovery::Initial) => assert!(previous.is_empty()),
        Some(IncrementalDiscovery::Checkpoint(bytes)) => assert_eq!(bytes, previous),
        _ => panic!("expected ordinary discovery"),
    }
    let file = metadata.map(|data| SourceTarget {
        id: "hint-file".into(),
        name: "entry.bin".into(),
        directory: false,
        version: "1".into(),
        size: Some(3),
        public_metadata: data.to_vec(),
    });
    let targets = h
        .ingest
        .jobs()
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: candidate,
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: file.as_slice(),
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    for target in targets {
        let receipt = publish_file(h, &claim, &target).await;
        assert!(!receipt.object.item_id.is_empty());
    }
    h.management
        .complete_subscription_pull(&proof)
        .await
        .unwrap();
    let run = finished(h, key, &proof.key.command_id).await;
    assert_eq!(run.state, "completed");
    assert_eq!(run.previous_checkpoint, previous);
    run
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn publication_continues_immediately_and_an_empty_check_survives_restart() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("db").display());
    let now = Arc::new(AtomicI64::new(START));
    let h = open(Some(url.clone()), now.clone()).await;
    let key = enable(&h).await;
    let first = complete(&h, &key, &[], IMMEDIATE, Some(VALID)).await;
    assert_eq!((first.published, first.failed), (1, 0));
    assert_eq!(first.committed_checkpoint, IMMEDIATE);
    assert_eq!(state(&h, &key).await.next_check_at_ms, Some(START));

    // No manual request, scheduler wake or clock advance between these runs.
    let due = START + 12_345;
    let future = format!(r#"{{"trove_next_check_at_ms":{due},"head":[1,"opaque"]}}"#);
    let second = complete(&h, &key, IMMEDIATE, future.as_bytes(), None).await;
    assert_ne!(first.command_id, second.command_id);
    assert_eq!(second.started_at_ms, START);
    assert_eq!((second.published, second.failed), (0, 0));
    let saved = state(&h, &key).await;
    assert_eq!(saved.checkpoint, future.as_bytes());
    assert_eq!(saved.next_check_at_ms, Some(due));
    assert!(saved.active_command_id.is_none());
    assert!(h.finish().await.is_none());

    now.store(due - 1, Ordering::SeqCst);
    let h = open(Some(url), now.clone()).await;
    let witness = subscribe(&h, "scan-witness").await;
    h.management.start_scheduler(SPACE);
    // A different due assignment witnesses a real scan one millisecond early.
    until(async || state(&h, &witness).await.active_command_id).await;
    assert_eq!(state(&h, &key).await, saved);
    now.store(due, Ordering::SeqCst);
    h.management.wake_subscription_scheduler();
    let third = complete(&h, &key, future.as_bytes(), future.as_bytes(), None).await;
    assert_eq!(third.started_at_ms, due);
    let idle = state(&h, &key).await;
    assert_eq!(idle.next_check_at_ms, Some(due + INTERVAL));
    assert!(idle.active_command_id.is_none());

    let request = manual(&h, &key).await;
    assert_eq!(request.status, "accepted");
    let next = format!(
        r#"{{"trove_next_check_at_ms":{},"head":[1,"opaque"]}}"#,
        due + 100
    );
    let run = complete(&h, &key, future.as_bytes(), next.as_bytes(), None).await;
    assert_eq!(run.command_id, request.run_command_id);
    assert_eq!(state(&h, &key).await.next_check_at_ms, Some(due + 100));

    // An explicit unchanged candidate can still request a future check. An
    // omitted candidate retains the same bytes without repeating that request.
    for (candidate, expected) in [(next.as_bytes(), due + 100), (&[][..], due + INTERVAL)] {
        assert_eq!(manual(&h, &key).await.status, "accepted");
        let run = complete(&h, &key, next.as_bytes(), candidate, None).await;
        assert_eq!(run.committed_checkpoint, next.as_bytes());
        assert_eq!(state(&h, &key).await.next_check_at_ms, Some(expected));
    }
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn unchanged_deadline_crossed_during_a_run_triggers_one_immediate_check() {
    let now = Arc::new(AtomicI64::new(START));
    let h = open(None, now.clone()).await;
    let key = enable(&h).await;
    let due = START + 100;
    let head = format!(r#"{{"head":1,"trove_next_check_at_ms":{due}}}"#);
    let checkpoint = head.as_bytes();
    complete(&h, &key, &[], checkpoint, None).await;
    assert_eq!(state(&h, &key).await.next_check_at_ms, Some(due));

    now.store(due - 1, Ordering::SeqCst);
    let early = manual(&h, &key).await;
    assert_eq!(early.status, "accepted");
    now.store(due + 1, Ordering::SeqCst);
    let crossed = complete(&h, &key, checkpoint, checkpoint, None).await;
    assert_eq!(crossed.command_id, early.run_command_id);
    assert_eq!(crossed.started_at_ms, due - 1);
    assert_eq!(crossed.finished_at_ms, Some(due + 1));
    assert_eq!(state(&h, &key).await.next_check_at_ms, Some(due + 1));

    let follow_up = complete(&h, &key, checkpoint, checkpoint, None).await;
    assert_eq!(follow_up.started_at_ms, due + 1);
    let idle = state(&h, &key).await;
    assert_eq!(idle.next_check_at_ms, Some(due + 1 + INTERVAL));
    assert!(idle.active_command_id.is_none());
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn quarantine_and_unchanged_or_late_hints_keep_the_interval() {
    let h = open(None, Arc::new(AtomicI64::new(START))).await;
    let key = enable(&h).await;
    let quarantined = complete(&h, &key, &[], IMMEDIATE, Some(INVALID)).await;
    assert_eq!(quarantined.failed, 1);
    assert_eq!(quarantined.committed_checkpoint, IMMEDIATE);
    assert_eq!(
        state(&h, &key).await.next_check_at_ms,
        Some(START + INTERVAL)
    );

    let mut previous = IMMEDIATE;
    for candidate in [
        IMMEDIATE,
        br#"{"head":2,"trove_next_check_at_ms":9223372036854775807}"#,
        b"ordinary",
    ] {
        assert_eq!(manual(&h, &key).await.status, "accepted");
        let run = complete(&h, &key, previous, candidate, None).await;
        assert_eq!(run.failed, 0);
        assert_eq!(run.committed_checkpoint, candidate);
        let runtime = state(&h, &key).await;
        assert_eq!(runtime.next_check_at_ms, Some(START + INTERVAL));
        assert!(runtime.active_command_id.is_none());
        previous = candidate;
    }
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_outstanding_retry_keeps_the_interval_even_after_clean_discovery() {
    let h = open(None, Arc::new(AtomicI64::new(START))).await;
    let (key, config) = ensure_disabled(&h, "retry-hint").await;
    h.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            retry_keys: vec!["missing".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let run = complete(&h, &key, &[], IMMEDIATE, None).await;
    assert_eq!(run.failed, 0);
    let runtime = state(&h, &key).await;
    assert_eq!(runtime.retry_keys, ["missing"]);
    assert_eq!(runtime.checkpoint, IMMEDIATE);
    assert_eq!(
        runtime.next_check_at_ms,
        Some(START + i64::from(config.interval_secs) * 1000)
    );
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn failed_run_cannot_reuse_a_future_hint_or_skip_network_backoff() {
    let h = open(None, Arc::new(AtomicI64::new(START))).await;
    let key = enable(&h).await;
    let prior = br#"{"head":0,"trove_next_check_at_ms":1800000000100}"#;
    complete(&h, &key, &[], prior, None).await;
    assert_eq!(state(&h, &key).await.next_check_at_ms, Some(START + 100));
    assert_eq!(manual(&h, &key).await.status, "accepted");
    let (claim, root) = claim_root(&h, &key).await;
    let proof = claim.lease_proof();
    h.management
        .record_subscription_pull(
            &proof,
            PullUpdate::Page {
                directory: root.key,
                cursor: vec![],
                next_cursor: vec![],
                candidate_checkpoint: IMMEDIATE.to_vec(),
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: vec![],
                checkpoints: vec![],
            },
        )
        .await
        .unwrap();
    let pending = state(&h, &key).await;
    assert_eq!(pending.checkpoint, prior);
    assert_eq!(
        pending.active_command_id.as_ref(),
        Some(&proof.key.command_id)
    );
    assert_eq!(pending.next_check_at_ms, Some(START + 100));
    h.management
        .record_subscription_pull(
            &proof,
            PullUpdate::Failed {
                kind: FailureKind::Route,
                credential_revision: None,
            },
        )
        .await
        .unwrap();
    let failed = finished(&h, &key, &proof.key.command_id).await;
    assert_eq!(failed.state, "failed");
    assert_eq!(failed.committed_checkpoint, prior);
    let retry = state(&h, &key).await;
    assert!((2000..=3000).contains(&(retry.next_check_at_ms.unwrap() - START)));
    let blocked = manual(&h, &key).await;
    assert_eq!(blocked.reason, "network_backoff");
    assert_eq!(blocked.earliest_at_ms, retry.next_check_at_ms);
    assert!(h.finish().await.is_none());
}
