use super::*;
use trove_management::api::{
    PutSubscriptionBackfillRequest, RunSubscriptionNowReceipt, RunSubscriptionNowRequest,
};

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
                skip_counts: Default::default(),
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
    expected.active_run_command_id = Some(one.run_command_id.clone());
    expected.active_route_choice = Some(trove_management::api::RouteChoice {
        selection: Some(trove_management::api::route_choice::Selection::Direct(true)),
        ..Default::default()
    })
    .into();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn run_now_does_not_reuse_an_occurrence_frozen_for_another_parent() {
    let h = Harness::open().await;
    let (key, mut config) = ensure_disabled(&h, "manual-parent").await;
    let parents = Library::local(h.route_owner.clone(), SPACE)
        .apply(
            id(),
            None,
            ["first", "second"]
                .into_iter()
                .map(|name| ItemMutation::Create {
                    temp_id: name.into(),
                    kind: weft_core::items::ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: name.into(),
                    properties: Default::default(),
                    file: None,
                })
                .collect(),
        )
        .await
        .unwrap()
        .created_items;
    config.enabled = true;
    let update = async |name: &str| {
        let entry = h.management.get_subscription(key.clone()).await.unwrap();
        h.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                expected_revision: entry.revision,
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&SubscriptionConfig {
                    parent_item_id: Some(parents[name].clone()),
                    ..config.clone()
                })
                .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .revision
    };
    let first = update("first").await;
    h.management.start_scheduler(SPACE);
    let assignment = until(async || {
        h.management
            .store
            .pull_subscription_assignments("fixture-peer", "", 1)
            .await
            .unwrap()
            .into_iter()
            .next()
    })
    .await;
    assert_eq!(
        assignment.request.parent_item_id.as_ref(),
        Some(&parents["first"])
    );
    let command = assignment.request.key.command_id;
    let check = async |revision| {
        h.management
            .run_subscription_now(RunSubscriptionNowRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                expected_revision: revision,
                defer: true,
                ..Default::default()
            })
            .await
            .unwrap()
    };
    let same = check(first).await;
    assert_eq!(same.status, "reused");
    assert_eq!(same.run_command_id, command);
    let second = update("second").await;
    assert_ne!(first, second);
    let blocked = check(second).await;
    assert_eq!(blocked.status, "deferred");
    assert_eq!(blocked.reason, "conflicting_run");
    assert!(blocked.pending && blocked.run_command_id.is_empty());
    assert_eq!(blocked.blocking_run_command_id.as_ref(), Some(&command));
    let state = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(state.runtime.active_command_id.as_ref(), Some(&command));
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn manual_only_subscription_skips_periodic_polling_and_supports_run_now_and_backfill() {
    let h = Harness::database(None).await;
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::Collection,
        title: "Manual Collection".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: "manual:orders".into(),
        },
        source_provider: "management-fixture".into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 60,
            manual_only: true,
            filters: Default::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "fixture-peer".into(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };
    draft.validate().unwrap();
    let created = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = created.key.into_option().unwrap();
    assert!(created.runtime.next_check_at_ms.is_none());

    h.management.start_scheduler(SPACE);
    h.management.wake_subscription_scheduler();
    tokio::task::yield_now().await;

    let observed = h.management.get_subscription(key.clone()).await.unwrap();
    assert!(observed.runtime.next_check_at_ms.is_none());
    assert!(observed.runtime.active_command_id.is_none());
    let initial_runs = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    assert!(initial_runs.is_empty());

    // Explicit Run Now succeeds even while next_run_at_ms == None.
    let receipt = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: created.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(receipt.status, "accepted");
    let (claim, root) = claim_root(&h, &key).await;
    h.ingest
        .jobs()
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"cp-manual-1",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&claim).await.unwrap();
    h.management.wake_subscription_scheduler();
    until(async || (run_state(&h, &key).await.0 == "completed").then_some(())).await;

    let after_manual = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(after_manual.runtime.checkpoint, b"cp-manual-1");
    assert!(after_manual.runtime.next_check_at_ms.is_none());

    // Queuing an explicit backfill window wakes the scheduler for that window only,
    // then returns next_run_at_ms back to None once settled.
    let win_id = id();
    let after_queue = h
        .management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: win_id.clone(),
            after: b"old-start".to_vec(),
            through: b"old-end".to_vec(),
            dry_run: false,
            archive: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(after_queue.runtime.next_check_at_ms.is_some());

    let (bf_claim, bf_root) = claim_root(&h, &key).await;
    h.ingest
        .jobs()
        .record_page(
            &bf_claim,
            &bf_root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"cp-manual-1",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&bf_claim).await.unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        (h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .filter(|r| r.state == "completed")
            .count()
            == 2
            && h.management
                .get_subscription(key.clone())
                .await
                .unwrap()
                .runtime
                .next_check_at_ms
                .is_none())
            .then_some(())
    })
    .await;

    let settled = h.management.get_subscription(key.clone()).await.unwrap();
    assert!(settled.runtime.next_check_at_ms.is_none());
    assert!(settled.runtime.active_command_id.is_none());

    // Cancelling an active Run Now must preserve wakeup for a separately queued backfill
    // window without requiring `get_subscription` to repair runtime scheduling state.
    let cancel_receipt = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: settled.revision,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(cancel_receipt.status, "accepted");
    let (_cancel_claim, _cancel_root) = claim_root(&h, &key).await;
    let queued_during_run = id();
    h.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: queued_during_run.clone(),
            after: b"win-2-start".to_vec(),
            through: b"win-2-end".to_vec(),
            dry_run: false,
            archive: false,
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .cancel(&cancel_receipt.run_command_id)
        .await
        .unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .any(|r| r.command_id == cancel_receipt.run_command_id && r.state == "cancelled")
            .then_some(())
    })
    .await;
    let (bf2_claim, bf2_root) = claim_root(&h, &key).await;
    h.ingest
        .jobs()
        .record_page(
            &bf2_claim,
            &bf2_root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"cp-manual-1",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&bf2_claim).await.unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        (h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .filter(|r| r.state == "completed")
            .count()
            == 3)
            .then_some(())
    })
    .await;
    let final_state = h.management.get_subscription(key.clone()).await.unwrap();
    assert!(final_state.runtime.next_check_at_ms.is_none());
    assert!(final_state.runtime.active_command_id.is_none());
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn run_now_due_schedule_keeps_waiting_for_a_usable_route() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let h = Harness::open().await;
    let draft = SubscriptionDraft {
        title: "Route check".into(),
        kind: SubscriptionKind::PublicIdentity,
        source_provider: "management-fixture".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: "subscription-gated:route".into(),
        },
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: h.platform.identity().await.unwrap(),
            parent_item_id: None,
            account_ref: None,
            route_policy: SubscriptionRoute::Inherit,
            filters: Default::default(),
            initial_window: None,
        },
    };
    let entry = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: SPACE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let command = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        expected_revision: entry.revision,
        defer: true,
        ..Default::default()
    };
    h.management.start_scheduler(SPACE);
    let initial = h
        .management
        .run_subscription_now(command.clone())
        .await
        .unwrap();
    assert!(initial.pending);
    assert_eq!(initial.reason, "route_unavailable");
    assert!(
        initial
            .original_next_check_at_ms
            .is_some_and(|due| due <= initial.requested_at_ms)
    );

    let policy = id();
    let select = async |revision: u64, route: Value| {
        let input = serde_json::to_vec(&serde_json::json!({
            "commandId": id(), "expectedRevision": revision.to_string(),
            "record": {"subscriptionProviderRoute": {
                "id": policy, "workspaceId": SPACE, "provider": draft.source_provider, "route": route
            }}
        })).unwrap();
        assert!(h.cli(&["mutate"], &input).await.status.success());
    };
    select(0, serde_json::json!({"node": "unavailable-node"})).await;
    // A later due assignment witnesses the scheduler scanning past the local
    // subscription with a valid selector but no corresponding enabled node.
    let peer = subscribe(&h, "route-scan-witness").await;
    until(async || {
        h.management
            .get_subscription(peer.clone())
            .await
            .unwrap()
            .runtime
            .active_command_id
            .clone()
    })
    .await;
    let query = RunSubscriptionNowRequest {
        query: true,
        defer: false,
        ..command.clone()
    };
    let waiting = h
        .management
        .run_subscription_now(query.clone())
        .await
        .unwrap();
    assert!(waiting.pending && waiting.run_command_id.is_empty());
    assert_eq!(waiting.reason, "route_unavailable");
    let state = h.management.get_subscription(key.clone()).await.unwrap();
    assert!(state.runtime.active_command_id.is_none());
    assert_eq!(
        state.runtime.next_check_at_ms,
        initial.original_next_check_at_ms
    );

    select(1, serde_json::json!({"direct": true})).await;
    let (mut gate, _) = tokio::time::timeout(Duration::from_secs(15), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    let mut tag = [0; 7];
    gate.read_exact(&mut tag).await.unwrap();
    assert_eq!(&tag, b"g\x05route");
    let admitted = h.management.run_subscription_now(query).await.unwrap();
    assert!(!admitted.pending && !admitted.run_command_id.is_empty());
    assert_eq!(
        admitted.deferred_reason.as_deref(),
        Some("route_unavailable")
    );
    gate.write_u8(b'r').await.unwrap();
    until(async || (run_state(&h, &key).await.0 == "completed").then_some(())).await;
    let runs = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].command_id, admitted.run_command_id);
    let replay = h.management.run_subscription_now(command).await.unwrap();
    assert!(replay.duplicate);
    assert_eq!(replay.run_command_id, admitted.run_command_id);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn run_now_deferred_when_busy_wakes_on_completion_and_withdraw_preserves_active_run() {
    let h = Harness::open().await;
    let (key, mut config) = ensure_disabled(&h, "manual-defer-wakeup").await;
    let parents = Library::local(h.route_owner.clone(), SPACE)
        .apply(
            id(),
            None,
            ["dir-a", "dir-b", "dir-c"]
                .into_iter()
                .map(|name| ItemMutation::Create {
                    temp_id: name.into(),
                    kind: weft_core::items::ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: name.into(),
                    properties: Default::default(),
                    file: None,
                })
                .collect(),
        )
        .await
        .unwrap()
        .created_items;
    config.enabled = true;
    let set_parent = async |name: &str| {
        let entry = h.management.get_subscription(key.clone()).await.unwrap();
        h.management
            .update_subscription(UpdateSubscriptionRequest {
                command_id: id(),
                expected_revision: entry.revision,
                key: Some(key.clone()).into(),
                config_json: serde_json::to_vec(&SubscriptionConfig {
                    parent_item_id: Some(parents[name].clone()),
                    ..config.clone()
                })
                .unwrap(),
                ..Default::default()
            })
            .await
            .unwrap()
            .revision
    };

    // Part A: Start active run #1 (`dir-a`), change config to `dir-b`, submit deferred manual check
    // (`defer: true`) -> queued pending (`conflicting_run`), then complete run #1 and verify
    // scheduler automatically wakes up and admits run #2 for the deferred manual check.
    let _rev_a = set_parent("dir-a").await;
    h.management.start_scheduler(SPACE);
    let (claim1, root1) = claim_root(&h, &key).await;
    let blocking_cmd_1 = claim1.snapshot().request.key.command_id.clone();

    let rev_b = set_parent("dir-b").await;
    let deferred_cmd_id = id();
    let deferred = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: deferred_cmd_id.clone(),
            key: Some(key.clone()).into(),
            expected_revision: rev_b,
            defer: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(deferred.status, "deferred");
    assert_eq!(deferred.reason, "conflicting_run");
    assert!(deferred.pending);
    assert!(deferred.run_command_id.is_empty());
    assert_eq!(
        deferred.blocking_run_command_id.as_deref(),
        Some(blocking_cmd_1.as_str())
    );

    // Complete blocking run #1 -> scheduler wakes automatically and admits the pending manual check.
    h.ingest
        .jobs()
        .record_page(
            &claim1,
            &root1.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"cp-after-1",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&claim1).await.unwrap();
    h.management.wake_subscription_scheduler();

    let woken = until(async || {
        let receipt = h
            .management
            .run_subscription_now(RunSubscriptionNowRequest {
                command_id: deferred_cmd_id.clone(),
                key: Some(key.clone()).into(),
                expected_revision: rev_b,
                query: true,
                ..Default::default()
            })
            .await
            .unwrap();
        (!receipt.pending && !receipt.run_command_id.is_empty()).then_some(receipt)
    })
    .await;
    assert_ne!(woken.run_command_id, blocking_cmd_1);
    assert!(
        matches!(woken.status.as_str(), "accepted" | "reused"),
        "expected woken receipt accepted/reused, got {}",
        woken.status
    );
    assert_eq!(woken.deferred_reason.as_deref(), Some("conflicting_run"));

    // Part B: While run #2 is actively running, change config to `dir-c`, enqueue a new deferred
    // manual check (`defer: true`), then withdraw it (`cancel: true`) and prove run #2 stays
    // active and completes without being cancelled!
    let (claim2, root2) = claim_root(&h, &key).await;
    assert_eq!(
        claim2.snapshot().request.key.command_id,
        woken.run_command_id
    );

    let rev_c = set_parent("dir-c").await;
    let withdraw_cmd_id = id();
    let queued_pending = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: withdraw_cmd_id.clone(),
            key: Some(key.clone()).into(),
            expected_revision: rev_c,
            defer: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(queued_pending.status, "deferred");
    assert!(queued_pending.pending);
    assert_eq!(
        queued_pending.blocking_run_command_id.as_deref(),
        Some(woken.run_command_id.as_str())
    );

    let withdrawn = h
        .management
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: withdraw_cmd_id,
            key: Some(key.clone()).into(),
            expected_revision: rev_c,
            cancel: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(withdrawn.status, "cancelled");
    assert_eq!(withdrawn.reason, "operator_cancelled");
    assert!(!withdrawn.pending);

    // Active run #2 MUST still be active (NOT cancelled by withdrawing the pending manual check).
    let sub_state = h.management.get_subscription(key.clone()).await.unwrap();
    assert_eq!(
        sub_state.runtime.active_command_id.as_deref(),
        Some(woken.run_command_id.as_str())
    );
    h.ingest
        .jobs()
        .record_page(
            &claim2,
            &root2.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                candidate_checkpoint: b"cp-after-2",
                confirmed_skips: 0,
                skip_counts: Default::default(),
                targets: &[],
                checkpoints: &[],
            },
        )
        .await
        .unwrap();
    h.ingest.jobs().complete(&claim2).await.unwrap();
    h.management.wake_subscription_scheduler();
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .any(|r| r.command_id == woken.run_command_id && r.state == "completed")
            .then_some(())
    })
    .await;

    // Confirm no 3rd run was admitted after withdrawing the pending manual check.
    let final_runs = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .runs;
    assert_eq!(final_runs.len(), 2);
    assert!(final_runs.iter().all(|r| r.state == "completed"));

    assert!(h.finish().await.is_none());
}
