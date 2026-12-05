use super::*;
use crate::native::{
    BridgeAction, BridgeErrorCode, BridgeJobAction, BridgeJobState, BridgeJobStatus, BridgeNode,
    BridgeNodeKind, BridgePluginCapability, BridgeReadyAccount, BridgeRequestFrame,
    BridgeRequestKind, BridgeResponseFrame, BridgeResponseKind, BridgeResult, BridgeStateFrame,
    BridgeStateSnapshot, BridgeSubscriptionEntry, BridgeTargetPreferences, CatalogDedupResult,
    InitialWindow, SubscriptionBlockReason, SubscriptionState, TagMatchMode,
    evaluate_subscription_eligibility, validate_local_date_type_path,
};
use tokio::sync::watch;

fn local_node() -> BridgeNode {
    BridgeNode {
        node_id: "mac-local".into(),
        label: "This Mac".into(),
        kind: BridgeNodeKind::Local,
        online: true,
        has_scheduler: false,
        scheduled_workspace_id: None,
        route_modes: vec!["direct".into()],
        default_route_mode: Some("direct".into()),
        plugins: vec![BridgePluginCapability {
            plugin_id: "trove.browser".into(),
            supports_capture: true,
            supports_subscription: false,
            supports_initial_window: false,
            supports_tags: false,
            supports_partial_selection: true,
            route_ready: Some(true),
            route_unavailable_reason: None,
            can_schedule: Some(false),
        }],
        ready_accounts: Vec::new(),
    }
}

fn remote_node(online: bool, has_scheduler: bool, accounts: usize) -> BridgeNode {
    BridgeNode {
        node_id: "nas-remote-1".into(),
        label: "Paired NAS".into(),
        kind: BridgeNodeKind::Remote,
        online,
        has_scheduler,
        scheduled_workspace_id: has_scheduler.then(|| "ws-main".into()),
        route_modes: vec!["pool:default".into(), "direct".into()],
        default_route_mode: Some("pool:default".into()),
        plugins: vec![
            BridgePluginCapability {
                plugin_id: "trove.browser".into(),
                supports_capture: true,
                supports_subscription: false,
                supports_initial_window: false,
                supports_tags: false,
                supports_partial_selection: true,
                route_ready: Some(true),
                route_unavailable_reason: None,
                can_schedule: Some(false),
            },
            BridgePluginCapability {
                plugin_id: "trove.site-alpha".into(),
                supports_capture: true,
                supports_subscription: true,
                supports_initial_window: true,
                supports_tags: true,
                supports_partial_selection: true,
                route_ready: Some(true),
                route_unavailable_reason: None,
                can_schedule: Some(has_scheduler && accounts > 0),
            },
        ],
        ready_accounts: (0..accounts)
            .map(|idx| BridgeReadyAccount {
                account_id: format!("acc-{idx}"),
                provider: "trove.site-alpha".into(),
                label: format!("Alpha Account {idx}"),
                remote_id: format!("uid-{idx}"),
                ready: true,
                enabled: true,
                credential_phase: Some("ready".into()),
            })
            .collect(),
    }
}

#[test]
fn subscription_eligibility_reports_exact_blocking_reasons_and_isolates_local_nodes() {
    // Local-only environment blocks subscriptions clearly while capture remains allowed.
    let local_only = vec![local_node()];
    let res = evaluate_subscription_eligibility(&local_only, None, "trove.site-alpha", None);
    assert!(!res.eligible);
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::NoRemoteNode)
    );

    // Explicitly pointing subscription at local node reports LocalOnly.
    let res =
        evaluate_subscription_eligibility(&local_only, Some("mac-local"), "trove.site-alpha", None);
    assert!(!res.eligible);
    assert_eq!(res.block_reason, Some(SubscriptionBlockReason::LocalOnly));

    // Offline remote reports Offline.
    let offline = vec![local_node(), remote_node(false, true, 1)];
    let res =
        evaluate_subscription_eligibility(&offline, Some("nas-remote-1"), "trove.site-alpha", None);
    assert_eq!(res.block_reason, Some(SubscriptionBlockReason::Offline));

    // Missing scheduler reports MissingScheduler.
    let no_sched = vec![local_node(), remote_node(true, false, 1)];
    let res = evaluate_subscription_eligibility(
        &no_sched,
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::MissingScheduler)
    );

    // Missing plugin reports MissingPlugin.
    let ok_nodes = vec![local_node(), remote_node(true, true, 1)];
    let res = evaluate_subscription_eligibility(
        &ok_nodes,
        Some("nas-remote-1"),
        "trove.unknown-provider",
        None,
    );
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::MissingPlugin)
    );

    // Missing route (either empty node routes or provider route_ready = Some(false)) reports MissingRoute.
    let mut no_route = remote_node(true, true, 1);
    no_route.route_modes.clear();
    let res = evaluate_subscription_eligibility(
        &[local_node(), no_route],
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::MissingRoute)
    );

    let mut provider_route_down = remote_node(true, true, 1);
    provider_route_down.plugins[1].route_ready = Some(false);
    provider_route_down.plugins[1].route_unavailable_reason = Some("proxy_unreachable".into());
    let res = evaluate_subscription_eligibility(
        &[local_node(), provider_route_down],
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::MissingRoute)
    );

    // Disabled ready account does not count as eligible.
    let mut disabled_acc = remote_node(true, true, 1);
    disabled_acc.ready_accounts[0].enabled = false;
    let res = evaluate_subscription_eligibility(
        &[local_node(), disabled_acc],
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::NoReadyAccount)
    );

    // Explicit provider `can_schedule == Some(false)` authoritatively denies subscription.
    let mut cannot_sched = remote_node(true, true, 1);
    cannot_sched.plugins[1].can_schedule = Some(false);
    let res = evaluate_subscription_eligibility(
        &[local_node(), cannot_sched],
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert!(!res.eligible);
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::ProviderCannotSchedule)
    );

    // Explicit unknown node_id never silently falls back to another remote.
    let res = evaluate_subscription_eligibility(
        &ok_nodes,
        Some("missing-remote-node"),
        "trove.site-alpha",
        None,
    );
    assert!(!res.eligible);
    assert_eq!(res.block_reason, Some(SubscriptionBlockReason::UnknownNode));

    // Zero ready accounts reports NoReadyAccount.
    let no_acc = vec![local_node(), remote_node(true, true, 0)];
    let res =
        evaluate_subscription_eligibility(&no_acc, Some("nas-remote-1"), "trove.site-alpha", None);
    assert_eq!(
        res.block_reason,
        Some(SubscriptionBlockReason::NoReadyAccount)
    );

    // Multiple ready accounts reports AmbiguousAccount with candidates unless chosen.
    let multi_acc = vec![local_node(), remote_node(true, true, 2)];
    let ambiguous = evaluate_subscription_eligibility(
        &multi_acc,
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert!(!ambiguous.eligible);
    assert_eq!(
        ambiguous.block_reason,
        Some(SubscriptionBlockReason::AmbiguousAccount)
    );
    assert_eq!(ambiguous.candidate_accounts.len(), 2);

    let explicit = evaluate_subscription_eligibility(
        &multi_acc,
        Some("nas-remote-1"),
        "trove.site-alpha",
        Some("acc-1"),
    );
    assert!(explicit.eligible);
    assert_eq!(explicit.resolved_account_id.as_deref(), Some("acc-1"));

    // Unique ready account auto-resolves.
    let unique = evaluate_subscription_eligibility(
        &ok_nodes,
        Some("nas-remote-1"),
        "trove.site-alpha",
        None,
    );
    assert!(unique.eligible);
    assert_eq!(unique.resolved_account_id.as_deref(), Some("acc-0"));
}

#[test]
fn local_date_type_path_rejects_relative_and_parent_traversal() {
    assert!(validate_local_date_type_path("/Users/demo/Trove/date-type/2026-12-05/a.jpg").is_ok());
    assert!(validate_local_date_type_path("relative/path.jpg").is_err());
    assert!(validate_local_date_type_path("/Users/demo/../etc/passwd").is_err());
    assert!(validate_local_date_type_path("/Users/demo/bad\npath").is_err());
}

#[test]
fn initial_window_and_video_quality_match_management_config_json() {
    let now = wire::now().unwrap();
    let since_json = serde_json::json!({
        "version": 1,
        "type": "bridge_request",
        "request_id": Uuid::now_v7().to_string(),
        "action": {
            "kind": "create_subscription",
            "target_node_id": "nas-remote-1",
            "provider": "trove.site-alpha",
            "canonical_creator_id": "site-alpha:creator:42",
            "initial_window": { "since": "2026-01-01T00:00:00Z" },
            "video_quality": "best"
        }
    });
    let frame: BridgeRequestFrame = serde_json::from_value(since_json).unwrap();
    assert!(frame.validate(now).is_ok());
    assert_eq!(
        serde_json::to_value(InitialWindow::CurrentMonth).unwrap(),
        serde_json::json!("current_month")
    );
    assert_eq!(
        serde_json::to_value(InitialWindow::Since("2026-01-01T00:00:00Z".into())).unwrap(),
        serde_json::json!({ "since": "2026-01-01T00:00:00Z" })
    );

    let bad_quality = serde_json::json!({
        "version": 1,
        "type": "bridge_request",
        "request_id": Uuid::now_v7().to_string(),
        "action": {
            "kind": "create_subscription",
            "target_node_id": "nas-remote-1",
            "provider": "trove.site-alpha",
            "canonical_creator_id": "site-alpha:creator:42",
            "video_quality": "4k_only"
        }
    });
    let bad_frame: BridgeRequestFrame = serde_json::from_value(bad_quality).unwrap();
    assert!(bad_frame.validate(now).is_err());
}

#[tokio::test]
async fn native_bridge_publishes_multi_node_state_persists_separate_targets_and_routes_rpcs() {
    let dir = Directory::new();
    let config = dir.config();
    let browser_id = Uuid::now_v7().to_string();
    let (mut browser_read, host_write) = tokio::io::duplex(64 * 1024);
    let (host_read, mut browser_write) = tokio::io::duplex(64 * 1024);
    let host_config = config.clone();
    let host = tokio::spawn(async move { run_host(host_config, host_read, host_write).await });

    framing::write(
        &mut browser_write,
        &Hello {
            version: 1,
            kind: HelloKind::Hello,
            browser_id: browser_id.clone(),
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    // Consume initial unavailable credential_status frame.
    let _initial_status: Value = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    let socket = dir.0.join(format!("{browser_id}.sock"));
    tokio::time::timeout(WAIT, async {
        while !socket.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Publish live multi-node state over UDS.
    let initial_snapshot = BridgeStateSnapshot {
        host_connected: true,
        nodes: vec![local_node(), remote_node(true, true, 1)],
        preferences: BridgeTargetPreferences::default(),
        jobs: vec![BridgeJobStatus {
            command_id: "job-1".into(),
            node_id: "nas-remote-1".into(),
            provider: "trove.browser".into(),
            title: "Sample capture".into(),
            state: BridgeJobState::Running,
            phase: "downloading".into(),
            percent: Some(45),
            bytes_done: 450_000,
            bytes_total: Some(1_000_000),
            speed_bps: Some(120_000),
            items_done: 1,
            items_total: 2,
            error_code: None,
            can_retry: false,
            can_cancel: true,
            local_date_type_path: None,
            updated_at_ms: wire::now().unwrap(),
        }],
    };
    let (state_tx, mut state_rx) = watch::channel(initial_snapshot);
    let state_stop = CancellationToken::new();
    let state_client = Client::new(config.clone()).unwrap();
    let state_browser_id = browser_id.clone();
    let state_stop_task = state_stop.clone();
    let publisher = tokio::spawn(async move {
        state_client
            .publish_bridge_state(&state_browser_id, &mut state_rx, &state_stop_task)
            .await
    });

    let pushed: BridgeStateFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pushed.state.nodes.len(), 2);
    assert_eq!(pushed.state.jobs.len(), 1);
    assert_eq!(pushed.state.jobs[0].percent, Some(45));

    // Persist capture target = local, subscription target = remote independently.
    let pref_req_1 = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: pref_req_1.clone(),
            action: BridgeAction::SetTargetPreferences {
                capture_target_node_id: Some("mac-local".into()),
                subscription_target_node_id: Some("nas-remote-1".into()),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let pref_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pref_resp.request_id, pref_req_1);
    assert_eq!(
        pref_resp.result,
        BridgeResult::Preferences {
            preferences: BridgeTargetPreferences {
                capture_target_node_id: Some("mac-local".into()),
                subscription_target_node_id: Some("nas-remote-1".into()),
            }
        }
    );

    // Attempting to set subscription target to local node is rejected with LocalOnly.
    let bad_sub_pref = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: bad_sub_pref.clone(),
            action: BridgeAction::SetTargetPreferences {
                capture_target_node_id: None,
                subscription_target_node_id: Some("mac-local".into()),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let bad_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bad_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::LocalOnly,
            block_reason: Some(SubscriptionBlockReason::LocalOnly),
        }
    );

    // Attach UDS BridgeController to verify CatalogDedup + CreateSubscription + UpdateSubscription + JobAction routing.
    let ctrl_stop = CancellationToken::new();
    let ctrl_client = Client::new(config.clone()).unwrap();
    let ctrl_browser_id = browser_id.clone();
    let ctrl_stop_task = ctrl_stop.clone();
    let controller = tokio::spawn(async move {
        ctrl_client
            .serve_bridge_requests(
                &ctrl_browser_id,
                |req| async move {
                    let result = match req.action {
                        BridgeAction::CheckCatalogDedup {
                            target_node_id,
                            provider,
                            work_external_ids,
                            ..
                        } => BridgeResult::CatalogDedup {
                            dedup: CatalogDedupResult {
                                target_node_id,
                                provider,
                                existing_work_ids: work_external_ids.into_iter().take(1).collect(),
                                existing_media_ids: Vec::new(),
                            },
                        },
                        BridgeAction::CreateSubscription {
                            target_node_id,
                            include_tags,
                            include_tag_mode,
                            initial_window,
                            video_quality,
                            ..
                        } => BridgeResult::SubscriptionUpdated {
                            subscription: BridgeSubscriptionEntry {
                                status: SubscriptionState::Active,
                                node_id: target_node_id,
                                subscription_id: Some("sub-1".into()),
                                revision: Some("1".into()),
                                account_id: Some("acc-0".into()),
                                include_tags,
                                include_tag_mode,
                                initial_window: Some(initial_window),
                                video_quality,
                                last_run_state: None,
                                last_run_at_ms: None,
                            },
                        },
                        BridgeAction::UpdateSubscription {
                            target_node_id,
                            subscription_id,
                            expected_revision,
                            include_tags,
                            include_tag_mode,
                            video_quality,
                            ..
                        } => {
                            let next_rev = expected_revision.parse::<u64>().unwrap() + 1;
                            BridgeResult::SubscriptionUpdated {
                                subscription: BridgeSubscriptionEntry {
                                    status: SubscriptionState::Active,
                                    node_id: target_node_id,
                                    subscription_id: Some(subscription_id),
                                    revision: Some(next_rev.to_string()),
                                    account_id: Some("acc-0".into()),
                                    include_tags,
                                    include_tag_mode,
                                    initial_window: Some(InitialWindow::CurrentMonth),
                                    video_quality,
                                    last_run_state: None,
                                    last_run_at_ms: None,
                                },
                            }
                        }
                        BridgeAction::JobAction {
                            node_id,
                            command_id,
                            job_action: BridgeJobAction::Cancel,
                        } => BridgeResult::JobUpdated {
                            job: BridgeJobStatus {
                                command_id,
                                node_id,
                                provider: "trove.browser".into(),
                                title: "Sample capture".into(),
                                state: BridgeJobState::Cancelled,
                                phase: "cancelled".into(),
                                percent: None,
                                bytes_done: 0,
                                bytes_total: None,
                                speed_bps: None,
                                items_done: 0,
                                items_total: 2,
                                error_code: None,
                                can_retry: true,
                                can_cancel: false,
                                local_date_type_path: None,
                                updated_at_ms: wire::now().unwrap(),
                            },
                        },
                        _ => BridgeResult::Error {
                            code: BridgeErrorCode::Failed,
                            block_reason: None,
                        },
                    };
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: req.request_id,
                        result,
                    }
                },
                &ctrl_stop_task,
            )
            .await
    });
    // Wait briefly for controller UDS attach to register.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 1) Catalog dedup query
    let dedup_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: dedup_id.clone(),
            action: BridgeAction::CheckCatalogDedup {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.site-alpha".into(),
                work_external_ids: vec!["work:1".into(), "work:2".into()],
                media_external_ids: Vec::new(),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let dedup_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dedup_resp.request_id, dedup_id);
    assert!(matches!(
        dedup_resp.result,
        BridgeResult::CatalogDedup { ref dedup } if dedup.existing_work_ids == vec!["work:1"]
    ));

    // 2) Create subscription on remote node (with initial_window default current_month + tags + video_quality)
    let create_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: create_id.clone(),
            action: BridgeAction::CreateSubscription {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.site-alpha".into(),
                canonical_creator_id: "site-alpha:creator:42".into(),
                display_name: Some("Creator 42".into()),
                account_id: None,
                initial_window: InitialWindow::CurrentMonth,
                include_tags: vec!["tag_a".into(), "tag_b".into()],
                include_tag_mode: TagMatchMode::All,
                video_quality: Some("best".into()),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let create_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        create_resp.result,
        BridgeResult::SubscriptionUpdated { ref subscription }
            if subscription.status == SubscriptionState::Active
                && subscription.revision.as_deref() == Some("1")
                && subscription.include_tags == vec!["tag_a", "tag_b"]
                && subscription.video_quality.as_deref() == Some("best")
    ));

    // 3) Update subscription carrying expected_revision
    let update_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: update_id.clone(),
            action: BridgeAction::UpdateSubscription {
                target_node_id: "nas-remote-1".into(),
                provider: Some("trove.site-alpha".into()),
                subscription_id: "sub-1".into(),
                expected_revision: "1".into(),
                include_tags: vec!["tag_a".into(), "tag_c".into()],
                include_tag_mode: TagMatchMode::Any,
                enabled: Some(true),
                video_quality: Some("all".into()),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let update_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        update_resp.result,
        BridgeResult::SubscriptionUpdated { ref subscription }
            if subscription.revision.as_deref() == Some("2")
                && subscription.include_tag_mode == TagMatchMode::Any
    ));

    // 4) Job cancel action
    let cancel_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: cancel_id.clone(),
            action: BridgeAction::JobAction {
                node_id: "nas-remote-1".into(),
                command_id: "job-1".into(),
                job_action: BridgeJobAction::Cancel,
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let cancel_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        cancel_resp.result,
        BridgeResult::JobUpdated { ref job } if job.state == BridgeJobState::Cancelled && job.can_retry
    ));

    // Clean shutdown of publisher, controller, and native host.
    state_stop.cancel();
    ctrl_stop.cancel();
    drop(state_tx);
    publisher.await.unwrap().unwrap();
    controller.await.unwrap().unwrap();
    drop(browser_write);
    drop(browser_read);
    host.await.unwrap().unwrap();
}

#[tokio::test]
async fn bridge_rejects_competing_controller_unknown_nodes_unverified_locate_and_local_subscription_updates()
 {
    let dir = Directory::new();
    let config = dir.config();
    let browser_id = Uuid::now_v7().to_string();
    let (mut browser_read, host_write) = tokio::io::duplex(64 * 1024);
    let (host_read, mut browser_write) = tokio::io::duplex(64 * 1024);
    let host_config = config.clone();
    let host = tokio::spawn(async move { run_host(host_config, host_read, host_write).await });

    framing::write(
        &mut browser_write,
        &Hello {
            version: 1,
            kind: HelloKind::Hello,
            browser_id: browser_id.clone(),
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let _initial_status: Value = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    let socket = dir.0.join(format!("{browser_id}.sock"));
    tokio::time::timeout(WAIT, async {
        while !socket.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Create a verified local completed file and an unverified sibling file.
    let verified_file = dir.0.join("verified-item.jpg");
    let unverified_file = dir.0.join("secret-unlisted.jpg");
    std::fs::write(&verified_file, b"ok").unwrap();
    std::fs::write(&unverified_file, b"secret").unwrap();

    let snapshot = BridgeStateSnapshot {
        host_connected: true,
        nodes: vec![local_node(), remote_node(true, true, 1)],
        preferences: BridgeTargetPreferences::default(),
        jobs: vec![
            BridgeJobStatus {
                command_id: "job-local-done".into(),
                node_id: "mac-local".into(),
                provider: "trove.browser".into(),
                title: "Verified local".into(),
                state: BridgeJobState::Completed,
                phase: "ready".into(),
                percent: Some(100),
                bytes_done: 2,
                bytes_total: Some(2),
                speed_bps: None,
                items_done: 1,
                items_total: 1,
                error_code: None,
                can_retry: false,
                can_cancel: false,
                local_date_type_path: Some(verified_file.to_string_lossy().into_owned()),
                updated_at_ms: wire::now().unwrap(),
            },
            BridgeJobStatus {
                command_id: "job-remote-done".into(),
                node_id: "nas-remote-1".into(),
                provider: "trove.browser".into(),
                title: "Remote job cannot reveal locally".into(),
                state: BridgeJobState::Completed,
                phase: "ready".into(),
                percent: Some(100),
                bytes_done: 2,
                bytes_total: Some(2),
                speed_bps: None,
                items_done: 1,
                items_total: 1,
                error_code: None,
                can_retry: false,
                can_cancel: false,
                local_date_type_path: Some(unverified_file.to_string_lossy().into_owned()),
                updated_at_ms: wire::now().unwrap(),
            },
        ],
    };

    // Start unified session #1 (binds state + controller to one host_instance_id).
    let (state_tx, mut state_rx) = watch::channel(snapshot);
    let session_stop = CancellationToken::new();
    let session_client = Client::new(config.clone()).unwrap();
    let session_bid = browser_id.clone();
    let session_stop_task = session_stop.clone();
    let session = tokio::spawn(async move {
        session_client
            .run_bridge_session(
                &session_bid,
                &mut state_rx,
                |req| async move {
                    BridgeResponseFrame::error(&req.request_id, BridgeErrorCode::Failed, None)
                },
                &session_stop_task,
            )
            .await
    });
    let _pushed: BridgeStateFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 1) Competing second controller is rejected with Error::Busy without hijacking session #1.
    let rival = Client::new(config.clone()).unwrap();
    let rival_stop = CancellationToken::new();
    let rival_res = rival
        .serve_bridge_requests(
            &browser_id,
            |req| async move {
                BridgeResponseFrame::error(&req.request_id, BridgeErrorCode::Failed, None)
            },
            &rival_stop,
        )
        .await;
    assert_eq!(rival_res, Err(Error::Busy));

    // 2) Unknown explicit node_id is rejected on SetTargetPreferences & UpdateSubscription.
    let unknown_pref_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: unknown_pref_id,
            action: BridgeAction::SetTargetPreferences {
                capture_target_node_id: Some("ghost-node".into()),
                subscription_target_node_id: None,
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::NotFound,
            block_reason: Some(SubscriptionBlockReason::UnknownNode),
        }
    );

    // 3) UpdateSubscription targeting local node is blocked with LocalOnly before controller.
    let bad_upd_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: bad_upd_id,
            action: BridgeAction::UpdateSubscription {
                target_node_id: "mac-local".into(),
                provider: Some("trove.site-alpha".into()),
                subscription_id: "sub-1".into(),
                expected_revision: "1".into(),
                include_tags: Vec::new(),
                include_tag_mode: TagMatchMode::All,
                enabled: Some(false),
                video_quality: None,
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::LocalOnly,
            block_reason: Some(SubscriptionBlockReason::LocalOnly),
        }
    );

    // 4) LocateLocalItem rejects arbitrary or remote-node paths with NotFound!
    for forbidden_path in [
        "/etc/hosts".to_owned(),
        unverified_file.to_string_lossy().into_owned(),
    ] {
        let loc_id = Uuid::now_v7().to_string();
        framing::write(
            &mut browser_write,
            &BridgeRequestFrame {
                version: 1,
                kind: BridgeRequestKind::BridgeRequest,
                request_id: loc_id,
                action: BridgeAction::LocateLocalItem {
                    path: forbidden_path,
                },
            },
            MAX_CONTROL_BYTES,
        )
        .await
        .unwrap();
        let resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            resp.result,
            BridgeResult::Error {
                code: BridgeErrorCode::NotFound,
                block_reason: None,
            }
        );
    }

    session_stop.cancel();
    drop(state_tx);
    session.await.unwrap().unwrap();
    drop(browser_write);
    drop(browser_read);
    host.await.unwrap().unwrap();
}
