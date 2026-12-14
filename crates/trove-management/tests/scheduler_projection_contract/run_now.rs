use super::*;
use trove_management::api::{RunSubscriptionNowReceipt, RunSubscriptionNowRequest};

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn run_now_cli_admits_one_ordinary_check_and_replays_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("db").display());
    let h = Harness::database(Some(url.clone())).await;
    let (key, mut config) = ensure_disabled(&h, "manual").await;
    let seeded = h
        .management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: PREVIOUS.into(),
            skip_keys: vec!["skip".into()],
            retry_keys: vec!["first".into(), "second".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let command = id();
    let mut request = RunSubscriptionNowRequest {
        command_id: command.clone(),
        key: Some(key.clone()).into(),
        expected_revision: seeded.revision,
        ..Default::default()
    };
    assert!(matches!(
        h.management.run_subscription_now(request.clone()).await,
        Err(trove_management::Error::Conflict)
    ));
    h.management.start_scheduler(SPACE);
    let disabled = h
        .management
        .run_subscription_now(request.clone())
        .await
        .unwrap();
    assert_eq!(disabled.status, "rejected");
    assert_eq!(disabled.reason, "disabled");
    request.command_id = id();
    config.enabled = true;
    let enabled = h
        .management
        .update_subscription(UpdateSubscriptionRequest {
            key: Some(key.clone()).into(),
            command_id: id(),
            expected_revision: seeded.revision,
            config_json: serde_json::to_vec(&config).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let (claim, root) = claim_root(&h, &key).await;
    h.ingest
        .jobs()
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"current",
                confirmed_skips: 0,
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&claim).await.unwrap();
    h.management.wake_subscription_scheduler();
    until(async || (run_state(&h, &key).await.0 == "completed").then_some(())).await;
    let before = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(before.runtime.checkpoint, b"current");
    let stale = h
        .management
        .run_subscription_now(request.clone())
        .await
        .unwrap();
    assert_eq!(stale.reason, "revision_changed");
    let command = id();
    request.command_id = command.clone();
    request.expected_revision = enabled.revision;
    let rev = enabled.revision.to_string();
    let args = [
        "subscription",
        "run-now",
        &key.item_id,
        "--workspace",
        SPACE,
        "--expected-revision",
        &rev,
        "--command-id",
        &command,
    ];
    let (one, two) = tokio::join!(h.cli(&args, &[]), h.cli(&args, &[]));
    let parse = |out: std::process::Output| -> RunSubscriptionNowReceipt {
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };
    let (one, two) = (parse(one), parse(two));
    assert_ne!(one.duplicate, two.duplicate);
    assert_eq!(one.run_command_id, two.run_command_id);
    assert_eq!(one.command_id, command);
    let mut expected = before;
    expected.runtime.as_option_mut().unwrap().active_command_id = Some(one.run_command_id.clone());
    assert_eq!(
        h.management.get_subscription(key.clone()).await.unwrap(),
        expected
    );
    let mut conflicting = request.clone();
    conflicting.command_id = id();
    let reused = h
        .management
        .run_subscription_now(conflicting.clone())
        .await
        .unwrap();
    assert_eq!(reused.status, "reused");
    assert_eq!(reused.run_command_id, one.run_command_id);
    assert_eq!(one.status, "accepted");
    let (claim, _) = claim_root(&h, &key).await;
    assert_eq!(claim.snapshot().request.key.command_id, one.run_command_id);
    h.management
        .record_subscription_pull(
            &claim.lease_proof(),
            PullUpdate::Failed {
                kind: FailureKind::Route,
                credential_revision: None,
            },
        )
        .await
        .unwrap();
    until(async || (run_state(&h, &key).await.0 == "failed").then_some(())).await;
    let runs = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    assert_eq!(runs.len(), 2);
    let after = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(after.runtime.checkpoint, b"current");
    assert!(
        (2_000..=3_000)
            .contains(&(after.runtime.next_check_at_ms.unwrap() - runs[1].finished_at_ms.unwrap()))
    );
    config.enabled = false;
    let disabled = h
        .management
        .update_subscription(UpdateSubscriptionRequest {
            key: Some(key.clone()).into(),
            command_id: id(),
            expected_revision: enabled.revision,
            config_json: serde_json::to_vec(&config).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(h.finish().await.is_none());
    let reopened = Harness::database(Some(url)).await;
    reopened.management.start_scheduler(SPACE);
    let replay = parse(reopened.cli(&args, &[]).await);
    assert!(replay.duplicate);
    assert_eq!(replay.run_command_id, one.run_command_id);
    conflicting.query = true;
    let queried = reopened
        .management
        .run_subscription_now(conflicting)
        .await
        .unwrap();
    assert_eq!(queried.run_command_id, one.run_command_id);
    assert_eq!(queried.status, "reused");
    request.expected_revision = disabled.revision;
    assert!(matches!(
        reopened.management.run_subscription_now(request).await,
        Err(trove_management::Error::Conflict)
    ));
    assert!(reopened.finish().await.is_none());
}
