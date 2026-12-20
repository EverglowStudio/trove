use super::*;
use crate::native::{
    BridgeAction, BridgeErrorCode, BridgeEtaKind, BridgeJobAction, BridgeJobState, BridgeJobStatus,
    BridgeJobTarget, BridgeNode, BridgeNodeKind, BridgeObservationWatermark,
    BridgePluginCapability, BridgeProgress, BridgeReadyAccount, BridgeRequestFrame,
    BridgeRequestKind, BridgeResponseFrame, BridgeResponseKind, BridgeResult, BridgeStageMeter,
    BridgeStateFrame, BridgeStateSnapshot, BridgeSubscriptionEntry, BridgeTargetPreferences,
    BridgeTotalKind, CatalogDedupResult, DEFAULT_BRIDGE_JOB_TARGETS_LIMIT, ExternalOperationAction,
    ExternalOperationResult, ExternalOperationState, ExternalQuoteField, ExternalQuoteSummary,
    InitialWindow, MAX_BRIDGE_JOB_TARGETS, MAX_JOB_TARGETS_PAGE_BYTES, SubscriptionBlockReason,
    SubscriptionState, TagMatchMode, evaluate_subscription_eligibility,
    fit_job_targets_page_to_budget, validate_local_date_type_path,
};
use tokio::sync::watch;

async fn capture_rpc(browser: &mut Browser, action: Value) -> Value {
    let request_id = Uuid::now_v7().to_string();
    let request = json!({
        "version": 1, "type": "bridge_request", "request_id": request_id, "action": action
    });
    framing::write(&mut browser.input, &request, MAX_FRAME_BYTES)
        .await
        .unwrap();
    let reply: Value =
        tokio::time::timeout(WAIT, framing::read(&mut browser.output, MAX_FRAME_BYTES))
            .await
            .unwrap()
            .unwrap()
            .expect("native bridge must answer the local request");
    assert_eq!(reply["type"], "bridge_response");
    assert_eq!(reply["request_id"], request_id);
    reply["result"].clone()
}

#[tokio::test]
async fn capture_metrics_require_local_consent_and_drain_once_per_native_session() {
    let directory = Directory::new();
    let mut browser = Browser::start(directory.config(), PROFILE1).await;
    assert!(matches!(
        browser.message().await,
        wire::NativeMessage::Status(_)
    ));
    let prepare = || {
        json!({"kind": "capture_step", "input": {"event": {
            "op": "prepare", "index": 0, "target_node_id": "private-node",
            "capture_id": "private-capture", "draft": {
                "id": Uuid::now_v7().to_string(),
                "entries": [{"capture_id": "private-capture", "groups": [[1, 2]]}]
            }
        }}})
    };
    let consent = |enabled| json!({"kind": "set_capture_metrics", "enabled": enabled});
    let drain = || json!({"kind": "drain_capture_metrics"});
    let empty = json!({"type": "capture_metrics", "events": [], "dropped": 0});
    let opened = json!({"type": "capture_metrics_consent", "enabled": true});
    let closed = json!({"type": "capture_metrics_consent", "enabled": false});

    assert_eq!(
        capture_rpc(&mut browser, prepare()).await["decision"]["outcome"],
        "dispatch"
    );
    assert_eq!(capture_rpc(&mut browser, drain()).await, empty);
    assert_eq!(capture_rpc(&mut browser, consent(true)).await, opened);
    let mut invalid = prepare();
    invalid["input"]["event"]["draft"]["entries"][0]["groups"] = json!([]);
    assert_eq!(
        capture_rpc(&mut browser, invalid).await["code"],
        "invalid_request"
    );
    for _ in 0..67 {
        let mut request = prepare();
        let reply = capture_rpc(&mut browser, request.clone()).await;
        assert_eq!(reply["decision"]["outcome"], "dispatch");
        request["input"]["checkpoint"] = reply["decision"]["checkpoint"].clone();
        let duplicate = capture_rpc(&mut browser, request).await;
        assert_eq!(duplicate["decision"]["outcome"], "unconfirmed");
        assert_eq!(
            duplicate["decision"]["checkpoint"],
            reply["decision"]["checkpoint"]
        );
    }
    assert_eq!(
        capture_rpc(&mut browser, drain()).await,
        json!({"type": "capture_metrics", "events": vec!["prepared"; 64], "dropped": 3})
    );
    assert_eq!(capture_rpc(&mut browser, drain()).await, empty);

    // Revoke with both queued events and a nonzero loss counter.
    for _ in 0..65 {
        assert_eq!(
            capture_rpc(&mut browser, prepare()).await["decision"]["outcome"],
            "dispatch"
        );
    }
    assert_eq!(capture_rpc(&mut browser, consent(false)).await, closed);
    assert_eq!(
        capture_rpc(&mut browser, prepare()).await["decision"]["outcome"],
        "dispatch"
    );
    assert_eq!(capture_rpc(&mut browser, consent(true)).await, opened);
    assert_eq!(capture_rpc(&mut browser, drain()).await, empty);
    assert_eq!(
        capture_rpc(&mut browser, prepare()).await["decision"]["outcome"],
        "dispatch"
    );
    browser.close(Ok(())).await;

    // Neither consent nor an unread batch survives a new port for the same profile.
    let mut browser = Browser::start(directory.config(), PROFILE1).await;
    assert!(matches!(
        browser.message().await,
        wire::NativeMessage::Status(_)
    ));
    assert_eq!(
        capture_rpc(&mut browser, prepare()).await["decision"]["outcome"],
        "dispatch"
    );
    assert_eq!(capture_rpc(&mut browser, drain()).await, empty);
    browser.close(Ok(())).await;
}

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
            progress: Default::default(),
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
            eta_seconds: Some(5),
            eta_kind: Some(BridgeEtaKind::Exact),
            items_done: 1,
            items_total: 2,
            error_code: None,
            can_retry: false,
            can_cancel: true,
            can_pause: true,
            can_resume: false,
            replaced_by_command_id: None,
            replaces_command_id: None,
            local_date_type_path: None,
            updated_at_ms: wire::now().unwrap(),
            ..Default::default()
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
                                registered_work_ids: Vec::new(),
                                registered_media_ids: Vec::new(),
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
                                progress: Default::default(),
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
                                replaced_by_command_id: None,
                                replaces_command_id: None,
                                local_date_type_path: None,
                                updated_at_ms: wire::now().unwrap(),
                                ..Default::default()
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
                progress: Default::default(),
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
                replaced_by_command_id: None,
                replaces_command_id: None,
                local_date_type_path: Some(verified_file.to_string_lossy().into_owned()),
                updated_at_ms: wire::now().unwrap(),
                ..Default::default()
            },
            BridgeJobStatus {
                progress: Default::default(),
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
                replaced_by_command_id: None,
                replaces_command_id: None,
                local_date_type_path: Some(unverified_file.to_string_lossy().into_owned()),
                updated_at_ms: wire::now().unwrap(),
                ..Default::default()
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

#[test]
fn external_operation_validation_enforces_uuids_revisions_explicit_consent_and_json_bounds() {
    let now = wire::now().unwrap();
    let op_id = Uuid::now_v7().to_string();
    let cmd_id = Uuid::now_v7().to_string();
    let conf_id = Uuid::now_v7().to_string();

    let mk = |target_node_id: &str, provider: &str, operation: ExternalOperationAction| {
        BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::ExternalOperation {
                target_node_id: target_node_id.into(),
                provider: provider.into(),
                operation,
            },
        }
    };

    // Valid Select (with cross-provider origin fields) / Quote / Confirm / Dispatch / Get / List / Inspect / Cancel / Publish
    let valid_select = ExternalOperationAction::Select {
        command_id: Some(cmd_id.clone()),
        operation_id: Some(op_id.clone()),
        account_id: Some("acc-1".into()),
        route_mode: Some("direct".into()),
        target: "relay:item:42".into(),
        action_kind: "relay_download".into(),
        selection_json: Some(r#"{"quality":"original"}"#.into()),
        input_json: None,
        origin_provider: Some("trove.site-a".into()),
        origin_account_id: Some("acc-origin-1".into()),
        origin_source_target: Some("work:42".into()),
        source_label: Some("Archive package".into()),
        work_external_id: Some("work:42".into()),
        source_format_name: "relay.state.v1".into(),
        source_format_version: 1,
        selection_format_name: "site-a.selection.v1".into(),
        selection_format_version: 1,
        selected_ref_format_name: "relay.identity.v1".into(),
        selected_ref_format_version: 1,
        selected_key: Some("relay:key:42".into()),
    };
    let encoded = serde_json::to_value(&valid_select).unwrap();
    for prefix in ["source", "selection", "selected_ref"] {
        for suffix in ["name", "version"] {
            let mut missing = encoded.clone();
            missing
                .as_object_mut()
                .unwrap()
                .remove(&format!("{prefix}_format_{suffix}"));
            let action = serde_json::from_value(missing).unwrap();
            assert!(
                mk("nas-remote-1", "trove.relay-provider", action)
                    .validate(now)
                    .is_err()
            );
        }
        for (suffix, value) in [
            ("name", serde_json::json!("")),
            ("version", serde_json::json!(0)),
            ("version", serde_json::json!(2)),
        ] {
            let mut invalid = encoded.clone();
            invalid[format!("{prefix}_format_{suffix}")] = value;
            let action = serde_json::from_value(invalid).unwrap();
            assert!(
                mk("nas-remote-1", "trove.relay-provider", action)
                    .validate(now)
                    .is_err()
            );
        }
    }
    let mut legacy = encoded;
    legacy["format_name"] = serde_json::json!("site-a.selection.v1");
    assert!(serde_json::from_value::<ExternalOperationAction>(legacy).is_err());
    assert!(!valid_select.is_mutating());
    assert!(
        mk("nas-remote-1", "trove.relay-provider", valid_select.clone())
            .validate(now)
            .is_ok()
    );

    let valid_list = ExternalOperationAction::List {
        origin_provider: Some("trove.publisher".into()),
        origin_source_target: Some("work:1".into()),
        target: Some("relay:item:42".into()),
        limit: Some(16),
    };
    assert!(!valid_list.is_mutating());
    assert!(
        mk("nas-remote-1", "trove.relay-provider", valid_list)
            .validate(now)
            .is_ok()
    );

    let valid_confirm = ExternalOperationAction::Confirm {
        command_id: Some(conf_id.clone()),
        operation_id: op_id.clone(),
        expected_revision: 2,
        accept_exact_request: true,
    };
    assert!(valid_confirm.is_mutating());
    assert!(
        mk("nas-remote-1", "trove.relay-provider", valid_confirm)
            .validate(now)
            .is_ok()
    );

    let valid_dispatch = ExternalOperationAction::Dispatch {
        command_id: Some(cmd_id.clone()),
        operation_id: op_id.clone(),
        expected_revision: 3,
        confirmation_id: conf_id.clone(),
        route_mode: Some("direct".into()),
    };
    assert!(valid_dispatch.is_mutating());
    assert!(
        mk("nas-remote-1", "trove.relay-provider", valid_dispatch)
            .validate(now)
            .is_ok()
    );

    let valid_publish = ExternalOperationAction::Publish {
        command_id: Some(cmd_id.clone()),
        operation_id: op_id.clone(),
        expected_revision: 4,
        ready_digest: Some("a".repeat(64)),
        name: Some("archive.zip".into()),
        route_mode: Some("pool:default".into()),
    };
    assert!(valid_publish.is_mutating());
    assert!(
        mk("nas-remote-1", "trove.relay-provider", valid_publish)
            .validate(now)
            .is_ok()
    );

    // Reject confirm without explicit accept_exact_request: true
    assert!(
        mk(
            "nas-remote-1",
            "trove.relay-provider",
            ExternalOperationAction::Confirm {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 2,
                accept_exact_request: false,
            }
        )
        .validate(now)
        .is_err()
    );

    // Reject invalid List limits (0 or > 128)
    for bad_limit in [0_u32, 129_u32] {
        assert!(
            mk(
                "nas-remote-1",
                "trove.relay-provider",
                ExternalOperationAction::List {
                    origin_provider: None,
                    origin_source_target: None,
                    target: None,
                    limit: Some(bad_limit),
                }
            )
            .validate(now)
            .is_err()
        );
    }

    // Reject zero revision, non-UUID operation_id, invalid JSON, oversized selection_json, bad format version, bad origin_provider, bad hex digest, invalid provider
    assert!(
        mk(
            "nas-remote-1",
            "trove.relay-provider",
            ExternalOperationAction::Quote {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 0,
                route_mode: None,
            }
        )
        .validate(now)
        .is_err()
    );
    assert!(
        mk(
            "nas-remote-1",
            "trove.relay-provider",
            ExternalOperationAction::Get {
                operation_id: "not-a-uuid".into(),
            }
        )
        .validate(now)
        .is_err()
    );
    let mut bad_json_select = valid_select.clone();
    if let ExternalOperationAction::Select { input_json, .. } = &mut bad_json_select {
        *input_json = Some("{invalid json".into());
    }
    assert!(
        mk("nas-remote-1", "trove.relay-provider", bad_json_select)
            .validate(now)
            .is_err()
    );
    let mut huge_select = valid_select.clone();
    if let ExternalOperationAction::Select { selection_json, .. } = &mut huge_select {
        *selection_json = Some(format!("\"{}\"", "x".repeat(17 * 1024)));
    }
    assert!(
        mk("nas-remote-1", "trove.relay-provider", huge_select)
            .validate(now)
            .is_err()
    );
    let mut bad_origin_select = valid_select;
    if let ExternalOperationAction::Select {
        origin_provider, ..
    } = &mut bad_origin_select
    {
        *origin_provider = Some("bad/provider".into());
    }
    assert!(
        mk("nas-remote-1", "trove.relay-provider", bad_origin_select)
            .validate(now)
            .is_err()
    );
    assert!(
        mk(
            "nas-remote-1",
            "trove.relay-provider",
            ExternalOperationAction::Publish {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 4,
                ready_digest: Some("not-hex".into()),
                name: None,
                route_mode: None,
            }
        )
        .validate(now)
        .is_err()
    );
    assert!(
        mk(
            "bad node/id",
            "trove.relay-provider",
            ExternalOperationAction::Get {
                operation_id: op_id.clone(),
            }
        )
        .validate(now)
        .is_err()
    );
    assert!(
        mk(
            "nas-remote-1",
            "bad/provider",
            ExternalOperationAction::Get {
                operation_id: op_id,
            }
        )
        .validate(now)
        .is_err()
    );
}

#[tokio::test]
async fn native_bridge_routes_external_operation_lifecycle_and_rejects_unknown_or_offline_nodes() {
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
    let _initial: Value = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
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

    let mut offline_remote = remote_node(false, true, 1);
    offline_remote.node_id = "nas-offline".into();
    let snapshot = BridgeStateSnapshot {
        host_connected: true,
        nodes: vec![local_node(), remote_node(true, true, 1), offline_remote],
        preferences: BridgeTargetPreferences::default(),
        jobs: Vec::new(),
    };
    let (state_tx, mut state_rx) = watch::channel(snapshot);
    let stop = CancellationToken::new();
    let client = Client::new(config.clone()).unwrap();
    let bid = browser_id.clone();
    let stop_task = stop.clone();
    let session = tokio::spawn(async move {
        client
            .run_bridge_session(
                &bid,
                &mut state_rx,
                |req| async move {
                    let result = match req.action {
                        BridgeAction::ExternalOperation {
                            target_node_id,
                            provider,
                            operation,
                        } => match operation {
                            ExternalOperationAction::List { target, .. } => {
                                BridgeResult::ExternalOperations {
                                    operations: vec![ExternalOperationResult {
                                        target_node_id,
                                        provider,
                                        operation_id: Uuid::now_v7().to_string(),
                                        command_id: Uuid::now_v7().to_string(),
                                        revision: 3,
                                        state: ExternalOperationState::Quoted,
                                        target,
                                        confirmation_id: Some(Uuid::now_v7().to_string()),
                                        quote: None,
                                        ready_digest: None,
                                        published_file_id: None,
                                        job_command_id: None,
                                        error_message: None,
                                        cancel_requested: false,
                                        locally_drained: true,
                                    }],
                                }
                            }
                            ExternalOperationAction::Dispatch {
                                operation_id,
                                command_id,
                                route_mode: Some(ref mode),
                                ..
                            } if mode == "simulate-uncertain" => {
                                BridgeResult::ExternalOperationUncertain {
                                    target_node_id,
                                    provider,
                                    operation_id,
                                    command_id: command_id
                                        .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                    external_op: "dispatch".into(),
                                    code: BridgeErrorCode::Unconfirmed,
                                }
                            }
                            other => {
                                let (op_id, cmd_id, rev, state, conf_id, quote, published) =
                                    match other {
                                        ExternalOperationAction::Select {
                                            operation_id,
                                            command_id,
                                            ..
                                        } => (
                                            operation_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            1,
                                            ExternalOperationState::Selected,
                                            None,
                                            None,
                                            None,
                                        ),
                                        ExternalOperationAction::Quote {
                                            operation_id,
                                            command_id,
                                            expected_revision,
                                            ..
                                        } => (
                                            operation_id,
                                            command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            expected_revision + 1,
                                            ExternalOperationState::Quoted,
                                            None,
                                            Some(ExternalQuoteSummary {
                                                quote_id: Some(Uuid::now_v7().to_string()),
                                                quote_digest: Some("c".repeat(64)),
                                                confirmation_digest: Some("d".repeat(64)),
                                                display_name: Some("bundle.zip".into()),
                                                size_bytes: Some(25_000_000),
                                                size_label: Some("23.8 MB".into()),
                                                cost: Some("25".into()),
                                                rate: Some("1.0x".into()),
                                                unit: Some("MB".into()),
                                                expires_at_ms: Some(1_900_000_000_000),
                                                fields: vec![ExternalQuoteField {
                                                    label: "Tier".into(),
                                                    value: "Standard".into(),
                                                }],
                                                preview_complete: true,
                                            }),
                                            None,
                                        ),
                                        ExternalOperationAction::Confirm {
                                            operation_id,
                                            command_id,
                                            expected_revision,
                                            ..
                                        } => {
                                            let cid = command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string());
                                            (
                                                operation_id,
                                                cid.clone(),
                                                expected_revision + 1,
                                                ExternalOperationState::Quoted,
                                                Some(cid),
                                                None,
                                                None,
                                            )
                                        }
                                        ExternalOperationAction::Dispatch {
                                            operation_id,
                                            command_id,
                                            expected_revision,
                                            confirmation_id,
                                            ..
                                        } => (
                                            operation_id,
                                            command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            expected_revision + 1,
                                            ExternalOperationState::Accepted,
                                            Some(confirmation_id),
                                            None,
                                            None,
                                        ),
                                        ExternalOperationAction::Publish {
                                            operation_id,
                                            command_id,
                                            expected_revision,
                                            ..
                                        } => (
                                            operation_id,
                                            command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            expected_revision + 1,
                                            ExternalOperationState::Accepted,
                                            None,
                                            None,
                                            Some("work-item-99".into()),
                                        ),
                                        ExternalOperationAction::Cancel {
                                            operation_id,
                                            command_id,
                                            expected_revision,
                                        } => (
                                            operation_id,
                                            command_id
                                                .unwrap_or_else(|| Uuid::now_v7().to_string()),
                                            expected_revision + 1,
                                            ExternalOperationState::Withdrawn,
                                            None,
                                            None,
                                            None,
                                        ),
                                        ExternalOperationAction::Get { operation_id }
                                        | ExternalOperationAction::Inspect {
                                            operation_id, ..
                                        } => (
                                            operation_id,
                                            Uuid::now_v7().to_string(),
                                            4,
                                            ExternalOperationState::Accepted,
                                            None,
                                            None,
                                            None,
                                        ),
                                        ExternalOperationAction::List { .. } => unreachable!(),
                                    };
                                BridgeResult::ExternalOperation {
                                    result: ExternalOperationResult {
                                        target_node_id,
                                        provider,
                                        operation_id: op_id,
                                        command_id: cmd_id,
                                        revision: rev,
                                        state,
                                        target: Some("relay:file:99".into()),
                                        confirmation_id: conf_id,
                                        quote,
                                        ready_digest: Some("b".repeat(64)),
                                        published_file_id: published,
                                        job_command_id: None,
                                        error_message: None,
                                        cancel_requested: state
                                            == ExternalOperationState::Withdrawn,
                                        locally_drained: true,
                                    },
                                }
                            }
                        },
                        _ => BridgeResult::Error {
                            code: BridgeErrorCode::InvalidRequest,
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
                &stop_task,
            )
            .await
    });
    let _pushed: BridgeStateFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let op_id = Uuid::now_v7().to_string();
    let conf_id = Uuid::now_v7().to_string();

    // Unknown node fails closed before reaching controller.
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::ExternalOperation {
                target_node_id: "ghost-node".into(),
                provider: "trove.relay-provider".into(),
                operation: ExternalOperationAction::Get {
                    operation_id: op_id.clone(),
                },
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let unknown_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        unknown_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::NotFound,
            block_reason: Some(SubscriptionBlockReason::UnknownNode),
        }
    );

    // Offline node fails closed with NodeOffline.
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::ExternalOperation {
                target_node_id: "nas-offline".into(),
                provider: "trove.relay-provider".into(),
                operation: ExternalOperationAction::Get {
                    operation_id: op_id.clone(),
                },
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let offline_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        offline_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::NodeOffline,
            block_reason: Some(SubscriptionBlockReason::Offline),
        }
    );

    // Full Select -> Quote -> Confirm -> Dispatch -> Publish roundtrip over UDS.
    for (step, expected_state, expected_rev) in [
        (
            ExternalOperationAction::Select {
                command_id: None,
                operation_id: Some(op_id.clone()),
                account_id: Some("acc-0".into()),
                route_mode: Some("direct".into()),
                target: "relay:file:99".into(),
                action_kind: "relay_download".into(),
                selection_json: Some(r#"{"mode":"direct"}"#.into()),
                input_json: None,
                origin_provider: Some("trove.site-a".into()),
                origin_account_id: Some("acc-origin".into()),
                origin_source_target: Some("work:99".into()),
                source_label: Some("bundle.zip".into()),
                work_external_id: Some("work:99".into()),
                source_format_name: "relay.state.v1".into(),
                source_format_version: 1,
                selection_format_name: "site-a.selection.v1".into(),
                selection_format_version: 1,
                selected_ref_format_name: "relay.identity.v1".into(),
                selected_ref_format_version: 1,
                selected_key: None,
            },
            ExternalOperationState::Selected,
            1_u64,
        ),
        (
            ExternalOperationAction::Quote {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 1,
                route_mode: Some("pool:default".into()),
            },
            ExternalOperationState::Quoted,
            2,
        ),
        (
            ExternalOperationAction::Confirm {
                command_id: Some(conf_id.clone()),
                operation_id: op_id.clone(),
                expected_revision: 2,
                accept_exact_request: true,
            },
            ExternalOperationState::Quoted,
            3,
        ),
        (
            ExternalOperationAction::Dispatch {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 3,
                confirmation_id: conf_id.clone(),
                route_mode: Some("pool:default".into()),
            },
            ExternalOperationState::Accepted,
            4,
        ),
        (
            ExternalOperationAction::Publish {
                command_id: None,
                operation_id: op_id.clone(),
                expected_revision: 4,
                ready_digest: Some("b".repeat(64)),
                name: Some("bundle.zip".into()),
                route_mode: Some("pool:default".into()),
            },
            ExternalOperationState::Accepted,
            5,
        ),
    ] {
        framing::write(
            &mut browser_write,
            &BridgeRequestFrame {
                version: 1,
                kind: BridgeRequestKind::BridgeRequest,
                request_id: Uuid::now_v7().to_string(),
                action: BridgeAction::ExternalOperation {
                    target_node_id: "nas-remote-1".into(),
                    provider: "trove.relay-provider".into(),
                    operation: step,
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
        match resp.result {
            BridgeResult::ExternalOperation { result } => {
                assert_eq!(result.operation_id, op_id);
                assert_eq!(result.state, expected_state);
                assert_eq!(result.revision, expected_rev);
                if expected_rev == 2 {
                    let quote = result.quote.expect("quote summary");
                    assert!(quote.preview_complete);
                    assert_eq!(quote.display_name.as_deref(), Some("bundle.zip"));
                    assert_eq!(quote.size_bytes, Some(25_000_000));
                    assert_eq!(quote.size_label.as_deref(), Some("23.8 MB"));
                    assert_eq!(quote.cost.as_deref(), Some("25"));
                    assert_eq!(quote.unit.as_deref(), Some("MB"));
                    assert_eq!(quote.fields.len(), 1);
                }
                if expected_rev == 5 {
                    assert_eq!(result.published_file_id.as_deref(), Some("work-item-99"));
                }
            }
            other => panic!("unexpected external operation result: {other:?}"),
        }
    }

    // List roundtrip over UDS.
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::ExternalOperation {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.relay-provider".into(),
                operation: ExternalOperationAction::List {
                    target: Some("relay:file:99".into()),
                    origin_provider: None,
                    origin_source_target: None,
                    limit: Some(16),
                },
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let list_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    match list_resp.result {
        BridgeResult::ExternalOperations { operations } => {
            assert_eq!(operations.len(), 1);
            assert_eq!(operations[0].target.as_deref(), Some("relay:file:99"));
        }
        other => panic!("expected ExternalOperations, got {other:?}"),
    }

    // Uncertain mutating result framing over UDS.
    let uncertain_cmd = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::ExternalOperation {
                target_node_id: "nas-remote-1".into(),
                provider: "trove.relay-provider".into(),
                operation: ExternalOperationAction::Dispatch {
                    command_id: Some(uncertain_cmd.clone()),
                    operation_id: op_id.clone(),
                    expected_revision: 3,
                    confirmation_id: conf_id,
                    route_mode: Some("simulate-uncertain".into()),
                },
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let uncertain_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        uncertain_resp.result,
        BridgeResult::ExternalOperationUncertain {
            target_node_id: "nas-remote-1".into(),
            provider: "trove.relay-provider".into(),
            operation_id: op_id,
            command_id: uncertain_cmd,
            external_op: "dispatch".into(),
            code: BridgeErrorCode::Unconfirmed,
        }
    );

    stop.cancel();
    drop(state_tx);
    session.await.unwrap().unwrap();
    drop(browser_write);
    drop(browser_read);
    host.await.unwrap().unwrap();
}

#[test]
fn capture_commands_require_distinct_v7_ids_and_allow_exact_readback() {
    let id = Uuid::now_v7().to_string();
    let request = |command_ids| BridgeRequestFrame {
        version: 1,
        kind: BridgeRequestKind::BridgeRequest,
        request_id: Uuid::now_v7().to_string(),
        action: BridgeAction::SubmitCapture {
            target_node_id: "node".into(),
            route_mode: None,
            capture: Box::new(capture(&capture_request())),
            command_ids,
        },
    };
    let now = wire::now().unwrap();
    request(vec![id.clone()]).validate(now).unwrap();
    for ids in [
        vec![],
        vec![id.clone(), id.clone()],
        vec![Uuid::nil().to_string()],
        vec!["not-an-id".to_owned()],
    ] {
        assert_eq!(request(ids).validate(now), Err(Error::InvalidRequest));
    }
    let readback = BridgeRequestFrame {
        version: 1,
        kind: BridgeRequestKind::BridgeRequest,
        request_id: Uuid::now_v7().to_string(),
        action: BridgeAction::GetJob {
            node_id: "node".into(),
            command_id: id.clone(),
        },
    };
    let bytes = serde_json::to_vec(&readback).unwrap();
    let decoded: BridgeRequestFrame = serde_json::from_slice(&bytes).unwrap();
    decoded.validate(now).unwrap();
    assert!(matches!(decoded.action, BridgeAction::GetJob { command_id, .. } if command_id == id));
}

#[test]
fn import_queries_are_bounded_and_cannot_supply_addresses_or_request_metadata() {
    let probe = json!({"work_id":"fixture:work:42","media_ids":[]});
    let frame = |probes: Vec<Value>| -> BridgeRequestFrame {
        serde_json::from_value(json!({
            "version": 1, "type": "bridge_request", "request_id":Uuid::now_v7().to_string(),
            "action":{"kind":"check_imports","target_node_id":"nas-remote-1",
                "provider":"trove.fixture","probes":probes}
        }))
        .unwrap()
    };
    frame(vec![probe.clone(); 32]).validate(0).unwrap();
    assert!(frame(vec![probe; 33]).validate(0).is_err());
    assert!(
        frame(vec![
            json!({"work_id":"work","media_ids":vec!["asset";129]})
        ])
        .validate(0)
        .is_err()
    );
    let page = |source: &str| frame(vec![json!({"source_url":source,"media_ids":[]})]).validate(0);
    page("https://works.example/42/").unwrap();
    for source in [
        "http://works.example/42/",
        "https://works.example/42/?access=x",
        "https://user@localhost/42/",
        "https://works.example/42/#secret",
        "file:///tmp/test",
        "https://works.example:444/a",
    ] {
        assert!(page(source).is_err(), "{source}");
    }
    assert!(
        serde_json::from_value::<BridgeAction>(json!({
            "kind":"check_imports","provider":"trove.fixture","target_node_id":"mac-local",
            "probes":[{"work_id":"42","media_ids":[]}],"socket":"/tmp/forbidden"
        }))
        .is_err()
    );
}

#[tokio::test]
async fn import_query_cannot_fall_through_to_an_unbound_controller() {
    let dir = Directory::new();
    let mut browser = Browser::start(dir.config(), PROFILE1).await;
    assert!(matches!(
        browser.message().await,
        wire::NativeMessage::Status(_)
    ));
    let result = capture_rpc(
        &mut browser,
        json!({
            "kind":"check_imports","provider":"trove.fixture","target_node_id":"mac-local",
            "probes":[{"work_id":"fixture:work:7","media_ids":[]}]
        }),
    )
    .await;
    assert_eq!(result["type"], "error");
    assert_eq!(result["code"], "host_unavailable");
    browser.close(Ok(())).await;
}

/// P5 / D01 two-level native bridge wire contract:
/// A 3-target running job (total 400 MiB, completed 100 MiB => 25%, 12 MiB/s combined rate,
/// ~25s ETA with `eta_kind = exact`, plus 3 child target rows covering two parallel active
/// targets with distinct `stage_instance` values and one queued target) serializes cleanly
/// with all wire fields intact and crosses the native bridge UDS stream untouched.
#[tokio::test]
async fn d01_three_target_job_progress_eta_and_targets_serialize_through_native_bridge() {
    const MIB: u64 = 1024 * 1024;
    let now = wire::now().unwrap();
    let command_id = Uuid::now_v7().to_string();

    let job = BridgeJobStatus {
        command_id: command_id.clone(),
        node_id: "nas-remote-1".into(),
        provider: "trove.site-alpha".into(),
        title: "Creator D01 Batch".into(),
        origin: Some("subscription".into()),
        state: BridgeJobState::Running,
        phase: "source_download".into(),
        percent: Some(25),
        bytes_done: 100 * MIB,
        bytes_total: Some(400 * MIB),
        speed_bps: Some(12 * MIB),
        eta_seconds: Some(25),
        eta_kind: Some(BridgeEtaKind::Exact),
        items_done: 0,
        items_total: 3,
        error_code: None,
        can_retry: false,
        can_cancel: true,
        can_pause: true,
        can_resume: false,
        replaced_by_command_id: None,
        replaces_command_id: None,
        local_date_type_path: None,
        updated_at_ms: now,
        progress: BridgeProgress {
            attempt: Some(1),
            sequence: Some(14),
            targets_final: true,
            estimated: false,
            source_bytes: Some(100 * MIB),
            source_total: Some(400 * MIB),
            source_estimated: false,
            error_id: None,
            generation: Some(1),
            stage_instance: Some(20),
            observation_id: Some("obs-d01-1".into()),
            watermark: Some(BridgeObservationWatermark {
                attempt: 1,
                generation: 1,
                sequence: 14,
                stage_instance: 20,
                observation_id: "obs-d01-1".into(),
            }),
            total_kind: Some(BridgeTotalKind::Exact),
            exact_percent: Some(25.0),
            display_percent: Some(25),
            rate_per_sec: Some(12.0 * MIB as f64),
            eta_seconds: Some(25),
            eta_kind: Some(BridgeEtaKind::Exact),
            eta_basis: Some("source_download:bytes".into()),
            waiting_reason: Some("none".into()),
            bytes_retried: 4 * MIB,
            observation_stale: false,
            targets_known: Some(3),
            targets_done: Some(0),
            last_sample_at_ms: Some(now),
            stage_meters: vec![BridgeStageMeter {
                phase: "source_download".into(),
                unit: "bytes".into(),
                stage_instance: 20,
                completed: 100 * MIB,
                total: Some(400 * MIB),
                total_kind: BridgeTotalKind::Exact,
                percent: Some(25.0),
                rate_per_sec: Some(12.0 * MIB as f64),
                eta_seconds: Some(25),
                eta_kind: Some(BridgeEtaKind::Exact),
                eta_basis: "source_download:bytes".into(),
                waiting_reason: Some("none".into()),
                bytes_retried: 4 * MIB,
            }],
        },
        targets: vec![
            BridgeJobTarget {
                target_key: "target-1".into(),
                name: "episode-01.mp4".into(),
                media_kind: "video".into(),
                directory: false,
                phase: "source_download".into(),
                stage_instance: 10,
                unit: "bytes".into(),
                completed: 60 * MIB,
                total: Some(150 * MIB),
                total_kind: BridgeTotalKind::Exact,
                percent: Some(40.0),
                rate_per_sec: Some(8.0 * MIB as f64),
                eta_seconds: Some(12),
                eta_kind: Some(BridgeEtaKind::Exact),
                eta_basis: Some("source_download:bytes".into()),
                status: BridgeJobState::Running,
                waiting_reason: Some("none".into()),
                bytes_retried: 0,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: false,
                failure_label: None,
                watermark: Some(BridgeObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 14,
                    stage_instance: 10,
                    observation_id: "obs-d01-1".into(),
                }),
                stage_meters: vec![BridgeStageMeter {
                    phase: "source_download".into(),
                    unit: "bytes".into(),
                    stage_instance: 10,
                    completed: 60 * MIB,
                    total: Some(150 * MIB),
                    total_kind: BridgeTotalKind::Exact,
                    percent: Some(40.0),
                    rate_per_sec: Some(8.0 * MIB as f64),
                    eta_seconds: Some(12),
                    eta_kind: Some(BridgeEtaKind::Exact),
                    eta_basis: "source_download:bytes".into(),
                    waiting_reason: Some("none".into()),
                    bytes_retried: 0,
                }],
            },
            BridgeJobTarget {
                target_key: "target-2".into(),
                name: "episode-02.mp4".into(),
                media_kind: "video".into(),
                directory: false,
                phase: "source_download".into(),
                stage_instance: 20,
                unit: "bytes".into(),
                completed: 40 * MIB,
                total: Some(150 * MIB),
                total_kind: BridgeTotalKind::Exact,
                percent: Some(26.67),
                rate_per_sec: Some(4.0 * MIB as f64),
                eta_seconds: Some(28),
                eta_kind: Some(BridgeEtaKind::Exact),
                eta_basis: Some("source_download:bytes".into()),
                status: BridgeJobState::Running,
                waiting_reason: Some("none".into()),
                bytes_retried: 4 * MIB,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: false,
                failure_label: None,
                watermark: Some(BridgeObservationWatermark {
                    attempt: 1,
                    generation: 1,
                    sequence: 14,
                    stage_instance: 20,
                    observation_id: "obs-d01-1".into(),
                }),
                stage_meters: Vec::new(),
            },
            BridgeJobTarget {
                target_key: "target-3".into(),
                name: "episode-03.mp4".into(),
                media_kind: "video".into(),
                directory: false,
                phase: "queued".into(),
                stage_instance: 0,
                unit: "bytes".into(),
                completed: 0,
                total: Some(100 * MIB),
                total_kind: BridgeTotalKind::Exact,
                percent: Some(0.0),
                rate_per_sec: None,
                eta_seconds: None,
                eta_kind: Some(BridgeEtaKind::Queued),
                eta_basis: Some("queued".into()),
                status: BridgeJobState::Pending,
                waiting_reason: Some("queued".into()),
                bytes_retried: 0,
                sealed: false,
                projected: false,
                excluded: false,
                observation_stale: false,
                failure_label: None,
                watermark: None,
                stage_meters: Vec::new(),
            },
        ],
        has_more_targets: false,
        next_target_cursor: None,
    };

    let snapshot = BridgeStateSnapshot {
        host_connected: true,
        nodes: vec![local_node(), remote_node(true, true, 1)],
        preferences: BridgeTargetPreferences::default(),
        jobs: vec![job.clone()],
    };
    snapshot.validate().expect("valid 3-target D01 snapshot");

    // Verify exact JSON wire shape matches Chrome extension `panel-bridge.js` expectations.
    let wire_json = serde_json::to_value(&job).unwrap();
    assert_eq!(wire_json["percent"], 25);
    assert_eq!(wire_json["speed_bps"], 12 * MIB);
    assert_eq!(wire_json["eta_seconds"], 25);
    assert_eq!(wire_json["eta_kind"], "exact");
    assert_eq!(wire_json["can_pause"], true);
    assert_eq!(wire_json["can_resume"], false);
    assert_eq!(wire_json["origin"], "subscription");
    let mut bad_origin = snapshot.clone();
    bad_origin.jobs[0].origin = Some("arbitrary".into());
    assert!(bad_origin.validate().is_err());
    assert_eq!(wire_json["progress"]["exact_percent"], 25.0);
    assert_eq!(wire_json["progress"]["eta_seconds"], 25);
    assert_eq!(wire_json["progress"]["eta_kind"], "exact");
    assert_eq!(wire_json["progress"]["bytes_retried"], 4 * MIB);
    let targets = wire_json["targets"].as_array().expect("targets array");
    assert_eq!(targets.len(), 3);
    assert_eq!(targets[0]["target_key"], "target-1");
    assert_eq!(targets[0]["name"], "episode-01.mp4");
    assert_eq!(targets[0]["phase"], "source_download");
    assert_eq!(targets[0]["stage_instance"], 10);
    assert_eq!(targets[0]["unit"], "bytes");
    assert_eq!(targets[0]["completed"], 60 * MIB);
    assert_eq!(targets[0]["total"], 150 * MIB);
    assert_eq!(targets[0]["rate_per_sec"], 8.0 * MIB as f64);
    assert_eq!(targets[0]["eta_seconds"], 12);
    assert_eq!(targets[0]["eta_kind"], "exact");
    assert_eq!(targets[0]["status"], "running");
    assert_eq!(targets[0]["bytes_retried"], 0);
    assert_eq!(targets[1]["stage_instance"], 20);
    assert_eq!(targets[1]["bytes_retried"], 4 * MIB);
    assert_eq!(targets[2]["status"], "pending");
    assert_eq!(targets[2]["eta_kind"], "queued");
    assert!(targets[2].get("eta_seconds").is_none());

    // Reject duplicate target keys, non-finite rates, and out-of-range percentages.
    let mut dup_targets = snapshot.clone();
    dup_targets.jobs[0].targets[1].target_key = "target-1".into();
    assert!(dup_targets.validate().is_err());
    let mut bad_rate = snapshot.clone();
    bad_rate.jobs[0].targets[0].rate_per_sec = Some(-1.0);
    assert!(bad_rate.validate().is_err());
    let mut bad_pct = snapshot.clone();
    bad_pct.jobs[0].progress.exact_percent = Some(101.0);
    assert!(bad_pct.validate().is_err());

    // Verify Pause & Resume job actions validate cleanly on the wire.
    for action in [BridgeJobAction::Pause, BridgeJobAction::Resume] {
        let req = BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::JobAction {
                node_id: "nas-remote-1".into(),
                command_id: command_id.clone(),
                job_action: action,
            },
        };
        let encoded = serde_json::to_vec(&req).unwrap();
        let decoded: BridgeRequestFrame = serde_json::from_slice(&encoded).unwrap();
        decoded.validate(now).unwrap();
    }

    // End-to-end live native bridge UDS push: host publishes 3-target snapshot, browser receives
    // complete BridgeStateFrame with all 3 targets + ETA + eta_kind preserved byte-for-byte.
    let dir = Directory::new();
    let config = dir.config();
    let browser_id = Uuid::now_v7().to_string();
    let (mut browser_read, host_write) = tokio::io::duplex(64 * 1024);
    let (host_read, mut browser_write) = tokio::io::duplex(64 * 1024);
    let host_config = config.clone();
    let host_task = tokio::spawn(async move { run_host(host_config, host_read, host_write).await });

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

    let (state_tx, mut state_rx) = watch::channel(snapshot.clone());
    let state_stop = CancellationToken::new();
    let state_client = Client::new(config).unwrap();
    let state_bid = browser_id.clone();
    let state_stop_task = state_stop.clone();
    let publisher = tokio::spawn(async move {
        state_client
            .publish_bridge_state(&state_bid, &mut state_rx, &state_stop_task)
            .await
    });

    let pushed: BridgeStateFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .expect("bridge_state frame pushed to browser");
    assert_eq!(pushed.state.jobs.len(), 1);
    let pushed_job = &pushed.state.jobs[0];
    assert_eq!(pushed_job.command_id, command_id);
    assert_eq!(pushed_job.percent, Some(25));
    assert_eq!(pushed_job.speed_bps, Some(12 * MIB));
    assert_eq!(pushed_job.eta_seconds, Some(25));
    assert_eq!(pushed_job.eta_kind, Some(BridgeEtaKind::Exact));
    assert!(pushed_job.can_pause);
    assert!(!pushed_job.can_resume);
    assert_eq!(pushed_job.targets.len(), 3);
    assert_eq!(pushed_job.targets[0].target_key, "target-1");
    assert_eq!(pushed_job.targets[0].stage_instance, 10);
    assert_eq!(pushed_job.targets[1].target_key, "target-2");
    assert_eq!(pushed_job.targets[1].stage_instance, 20);
    assert_eq!(pushed_job.targets[1].bytes_retried, 4 * MIB);
    assert_eq!(pushed_job.targets[2].target_key, "target-3");
    assert_eq!(pushed_job.targets[2].eta_kind, Some(BridgeEtaKind::Queued));

    drop(state_tx);
    state_stop.cancel();
    let _ = tokio::time::timeout(WAIT, publisher).await;
    drop(browser_write);
    drop(browser_read);
    let _ = tokio::time::timeout(WAIT, host_task).await;
}

fn sample_target_key(index: usize) -> String {
    format!("{index:064x}")
}

fn sample_bridge_target(index: usize, name_padding: usize) -> BridgeJobTarget {
    let suffix = "x".repeat(name_padding);
    BridgeJobTarget {
        target_key: sample_target_key(index),
        name: format!("episode-{index:03}{suffix}.mp4"),
        media_kind: "video".into(),
        directory: false,
        phase: "source_download".into(),
        stage_instance: (index as u64) + 1,
        unit: "bytes".into(),
        completed: 1_048_576,
        total: Some(10_485_760),
        total_kind: BridgeTotalKind::Exact,
        percent: Some(10.0),
        rate_per_sec: Some(2_097_152.0),
        eta_seconds: Some(4),
        eta_kind: Some(BridgeEtaKind::Exact),
        eta_basis: Some("source_download:bytes".into()),
        status: BridgeJobState::Running,
        waiting_reason: None,
        bytes_retried: 0,
        sealed: false,
        projected: false,
        excluded: false,
        observation_stale: false,
        failure_label: None,
        watermark: Some(BridgeObservationWatermark {
            attempt: 1,
            generation: 1,
            sequence: (index as u64) + 1,
            stage_instance: (index as u64) + 1,
            observation_id: format!("obs-{index:03}"),
        }),
        stage_meters: Vec::new(),
    }
}

#[test]
fn load_job_targets_wire_serialization_validation_and_budget_fitting() {
    let now = wire::now().unwrap();
    let req_id = Uuid::now_v7().to_string();

    // Minimal request omits optional cursor and limit on the wire.
    let minimal_req = BridgeRequestFrame {
        version: 1,
        kind: BridgeRequestKind::BridgeRequest,
        request_id: req_id.clone(),
        action: BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: None,
            limit: None,
        },
    };
    let minimal_val = serde_json::to_value(&minimal_req).unwrap();
    assert_eq!(minimal_val["action"]["kind"], "load_job_targets");
    assert_eq!(minimal_val["action"]["node_id"], "nas-remote-1");
    assert_eq!(minimal_val["action"]["command_id"], "job-1");
    assert!(minimal_val["action"].get("cursor").is_none());
    assert!(minimal_val["action"].get("limit").is_none());
    let decoded_minimal: BridgeRequestFrame = serde_json::from_value(minimal_val).unwrap();
    decoded_minimal.validate(now).unwrap();

    // Full request round-trips cursor and limit.
    let valid_cursor = sample_target_key(31);
    let full_json = json!({
        "version": 1,
        "type": "bridge_request",
        "request_id": req_id,
        "action": {
            "kind": "load_job_targets",
            "node_id": "nas-remote-1",
            "command_id": Uuid::now_v7().to_string(),
            "cursor": valid_cursor,
            "limit": DEFAULT_BRIDGE_JOB_TARGETS_LIMIT
        }
    });
    let full_frame: BridgeRequestFrame = serde_json::from_value(full_json).unwrap();
    full_frame.validate(now).unwrap();

    // Unknown fields are rejected by deny_unknown_fields.
    let unknown_field = json!({
        "version": 1,
        "type": "bridge_request",
        "request_id": Uuid::now_v7().to_string(),
        "action": {
            "kind": "load_job_targets",
            "node_id": "nas-remote-1",
            "command_id": "job-1",
            "unexpected": true
        }
    });
    assert!(serde_json::from_value::<BridgeRequestFrame>(unknown_field).is_err());

    // Invalid cursor / limit / ID combinations fail validation.
    let bad_actions = vec![
        BridgeAction::LoadJobTargets {
            node_id: String::new(),
            command_id: "job-1".into(),
            cursor: None,
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "bad/command".into(),
            cursor: None,
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some(String::new()),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("target-031".into()),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("A".repeat(64)),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("g".repeat(64)),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("a".repeat(63)),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("a".repeat(65)),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: Some("bad\ncursor".into()),
            limit: None,
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: None,
            limit: Some(0),
        },
        BridgeAction::LoadJobTargets {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            cursor: None,
            limit: Some(MAX_BRIDGE_JOB_TARGETS as u32 + 1),
        },
    ];
    for action in bad_actions {
        let req = BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action,
        };
        assert!(req.validate(now).is_err());
    }

    // Response wire serialization & validation.
    let key0 = sample_target_key(0);
    let key1 = sample_target_key(1);
    let key2 = sample_target_key(2);
    let page_resp = BridgeResponseFrame {
        version: 1,
        kind: BridgeResponseKind::BridgeResponse,
        request_id: req_id.clone(),
        result: BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(0, 0), sample_bridge_target(1, 0)],
            has_more_targets: true,
            next_target_cursor: Some(key1.clone()),
        },
    };
    page_resp.validate().unwrap();
    let page_val = serde_json::to_value(&page_resp).unwrap();
    assert_eq!(page_val["result"]["type"], "job_targets_page");
    assert_eq!(page_val["result"]["node_id"], "nas-remote-1");
    assert_eq!(page_val["result"]["command_id"], "job-1");
    assert_eq!(page_val["result"]["has_more_targets"], true);
    assert_eq!(page_val["result"]["next_target_cursor"], key1);
    assert_eq!(page_val["result"]["targets"].as_array().unwrap().len(), 2);
    let roundtrip: BridgeResponseFrame = serde_json::from_value(page_val).unwrap();
    assert_eq!(roundtrip, page_resp);

    // Reject invalid JobTargetsPage combinations:
    // - stray next_target_cursor when has_more_targets is false
    // - empty page with has_more_targets = true (with or without cursor)
    // - has_more_targets = true missing cursor or cursor != last target's key
    // - duplicate target keys
    // - non-monotonic (descending) target keys
    // - non-hex target key
    let mut dup_target = sample_bridge_target(0, 0);
    dup_target.name = "duplicate.mp4".into();
    let mut non_hex_target = sample_bridge_target(0, 0);
    non_hex_target.target_key = "not-a-64-hex-key".into();
    let invalid_pages = vec![
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(0, 0)],
            has_more_targets: false,
            next_target_cursor: Some(key0.clone()),
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: Vec::new(),
            has_more_targets: true,
            next_target_cursor: None,
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: Vec::new(),
            has_more_targets: true,
            next_target_cursor: Some(key0.clone()),
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(0, 0)],
            has_more_targets: true,
            next_target_cursor: None,
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(0, 0), sample_bridge_target(1, 0)],
            has_more_targets: true,
            next_target_cursor: Some(key2.clone()),
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(0, 0), dup_target],
            has_more_targets: false,
            next_target_cursor: None,
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![sample_bridge_target(2, 0), sample_bridge_target(1, 0)],
            has_more_targets: false,
            next_target_cursor: None,
        },
        BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: vec![non_hex_target],
            has_more_targets: false,
            next_target_cursor: None,
        },
    ];
    for result in invalid_pages {
        let frame = BridgeResponseFrame {
            version: 1,
            kind: BridgeResponseKind::BridgeResponse,
            request_id: req_id.clone(),
            result,
        };
        assert!(frame.validate().is_err());
    }

    // Reject oversized > 32 KiB page response frame, and verify fit_job_targets_page_to_budget trims cleanly.
    let heavy_targets: Vec<BridgeJobTarget> = (0..MAX_BRIDGE_JOB_TARGETS)
        .map(|idx| sample_bridge_target(idx, 360))
        .collect();
    let oversized = BridgeResponseFrame {
        version: 1,
        kind: BridgeResponseKind::BridgeResponse,
        request_id: req_id.clone(),
        result: BridgeResult::JobTargetsPage {
            node_id: "nas-remote-1".into(),
            command_id: "job-1".into(),
            targets: heavy_targets.clone(),
            has_more_targets: false,
            next_target_cursor: None,
        },
    };
    assert!(serde_json::to_vec(&oversized).unwrap().len() > MAX_JOB_TARGETS_PAGE_BYTES);
    assert!(oversized.validate().is_err());

    let fitted = fit_job_targets_page_to_budget(
        &req_id,
        "nas-remote-1".into(),
        "job-1".into(),
        None,
        heavy_targets,
        false,
        None,
        MAX_JOB_TARGETS_PAGE_BYTES,
    )
    .unwrap();
    fitted.validate().unwrap();
    assert!(serde_json::to_vec(&fitted).unwrap().len() <= MAX_JOB_TARGETS_PAGE_BYTES);
    match fitted.result {
        BridgeResult::JobTargetsPage {
            targets,
            has_more_targets,
            next_target_cursor,
            ..
        } => {
            assert!(!targets.is_empty());
            assert!(targets.len() < MAX_BRIDGE_JOB_TARGETS);
            assert!(has_more_targets);
            assert_eq!(
                next_target_cursor.as_deref(),
                Some(targets.last().unwrap().target_key.as_str())
            );
        }
        other => panic!("expected JobTargetsPage, got {other:?}"),
    }

    // Oversized first target that cannot fit within budget returns ResourceExhausted (never an invalid empty page).
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            None,
            vec![sample_bridge_target(0, 360)],
            false,
            None,
            256,
        ),
        Err(Error::ResourceExhausted)
    );

    // fit_job_targets_page_to_budget rejects invalid pagination invariants upfront.
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            None,
            vec![sample_bridge_target(0, 0), sample_bridge_target(1, 0)],
            true,
            Some(key2.clone()),
            MAX_JOB_TARGETS_PAGE_BYTES,
        ),
        Err(Error::InvalidRequest)
    );
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            None,
            Vec::new(),
            true,
            None,
            MAX_JOB_TARGETS_PAGE_BYTES,
        ),
        Err(Error::InvalidRequest)
    );
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            None,
            vec![sample_bridge_target(2, 0), sample_bridge_target(1, 0)],
            false,
            None,
            MAX_JOB_TARGETS_PAGE_BYTES,
        ),
        Err(Error::InvalidRequest)
    );
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            Some("not-hex"),
            vec![sample_bridge_target(1, 0)],
            false,
            None,
            MAX_JOB_TARGETS_PAGE_BYTES,
        ),
        Err(Error::InvalidRequest)
    );
    assert_eq!(
        fit_job_targets_page_to_budget(
            &req_id,
            "nas-remote-1".into(),
            "job-1".into(),
            Some(&key1),
            vec![sample_bridge_target(1, 0), sample_bridge_target(2, 0)],
            false,
            None,
            MAX_JOB_TARGETS_PAGE_BYTES,
        ),
        Err(Error::InvalidRequest)
    );

    // Small target list that fits preserves original_has_more and valid matching original_next_cursor.
    let fits_all = fit_job_targets_page_to_budget(
        &req_id,
        "nas-remote-1".into(),
        "job-1".into(),
        Some(&key0),
        vec![sample_bridge_target(1, 0), sample_bridge_target(2, 0)],
        true,
        Some(key2.clone()),
        MAX_JOB_TARGETS_PAGE_BYTES,
    )
    .unwrap();
    fits_all.validate().unwrap();
    assert!(matches!(
        fits_all.result,
        BridgeResult::JobTargetsPage {
            ref targets,
            has_more_targets: true,
            ref next_target_cursor,
            ..
        } if targets.len() == 2 && next_target_cursor.as_deref() == Some(key2.as_str())
    ));

    // Empty final page is valid when original_has_more is false.
    let empty_ok = fit_job_targets_page_to_budget(
        &req_id,
        "nas-remote-1".into(),
        "job-1".into(),
        Some(&key2),
        Vec::new(),
        false,
        None,
        MAX_JOB_TARGETS_PAGE_BYTES,
    )
    .unwrap();
    empty_ok.validate().unwrap();
    assert!(matches!(
        empty_ok.result,
        BridgeResult::JobTargetsPage {
            ref targets,
            has_more_targets: false,
            next_target_cursor: None,
            ..
        } if targets.is_empty()
    ));
}

#[tokio::test]
async fn load_job_targets_forwards_over_native_bridge_and_enforces_gates_and_budget() {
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

    let mut offline_remote = remote_node(false, true, 1);
    offline_remote.node_id = "nas-offline".into();
    let snapshot = BridgeStateSnapshot {
        host_connected: true,
        nodes: vec![local_node(), remote_node(true, true, 1), offline_remote],
        preferences: BridgeTargetPreferences::default(),
        jobs: Vec::new(),
    };
    let (state_tx, mut state_rx) = watch::channel(snapshot);
    let state_stop = CancellationToken::new();
    let state_client = Client::new(config.clone()).unwrap();
    let state_bid = browser_id.clone();
    let state_stop_task = state_stop.clone();
    let publisher = tokio::spawn(async move {
        state_client
            .publish_bridge_state(&state_bid, &mut state_rx, &state_stop_task)
            .await
    });
    let _pushed: BridgeStateFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();

    let ctrl_stop = CancellationToken::new();
    let ctrl_client = Client::new(config.clone()).unwrap();
    let ctrl_bid = browser_id.clone();
    let ctrl_stop_task = ctrl_stop.clone();
    let controller = tokio::spawn(async move {
        ctrl_client
            .serve_bridge_requests(
                &ctrl_bid,
                |req| async move {
                    match req.action {
                        BridgeAction::LoadJobTargets {
                            node_id,
                            command_id,
                            cursor,
                            limit,
                        } if command_id == "job-oversized" => {
                            // Intentionally return an oversized page (> 32 KiB) so the receiver
                            // proves fail-closed budget enforcement.
                            let _ = (cursor, limit);
                            let targets: Vec<BridgeJobTarget> = (0..MAX_BRIDGE_JOB_TARGETS)
                                .map(|idx| sample_bridge_target(idx, 360))
                                .collect();
                            BridgeResponseFrame {
                                version: 1,
                                kind: BridgeResponseKind::BridgeResponse,
                                request_id: req.request_id,
                                result: BridgeResult::JobTargetsPage {
                                    node_id,
                                    command_id,
                                    targets,
                                    has_more_targets: false,
                                    next_target_cursor: None,
                                },
                            }
                        }
                        BridgeAction::LoadJobTargets {
                            node_id,
                            command_id,
                            cursor,
                            limit,
                        } if command_id == "job-non-advancing" => {
                            let _ = (cursor, limit);
                            BridgeResponseFrame {
                                version: 1,
                                kind: BridgeResponseKind::BridgeResponse,
                                request_id: req.request_id,
                                result: BridgeResult::JobTargetsPage {
                                    node_id,
                                    command_id,
                                    targets: vec![sample_bridge_target(1, 0)],
                                    has_more_targets: false,
                                    next_target_cursor: None,
                                },
                            }
                        }
                        BridgeAction::LoadJobTargets {
                            node_id,
                            command_id,
                            cursor,
                            limit,
                        } => {
                            let all = [
                                sample_bridge_target(0, 0),
                                sample_bridge_target(1, 0),
                                sample_bridge_target(2, 0),
                            ];
                            let start = cursor
                                .as_deref()
                                .and_then(|c| {
                                    all.iter()
                                        .position(|t| t.target_key == c)
                                        .map(|idx| idx + 1)
                                })
                                .unwrap_or(0);
                            let page_size =
                                limit.unwrap_or(DEFAULT_BRIDGE_JOB_TARGETS_LIMIT) as usize;
                            let slice: Vec<BridgeJobTarget> =
                                all.iter().skip(start).take(page_size).cloned().collect();
                            let has_more = start + slice.len() < all.len();
                            let next_cursor = has_more
                                .then(|| slice.last().map(|t| t.target_key.clone()))
                                .flatten();
                            fit_job_targets_page_to_budget(
                                &req.request_id,
                                node_id,
                                command_id,
                                cursor.as_deref(),
                                slice,
                                has_more,
                                next_cursor,
                                MAX_JOB_TARGETS_PAGE_BYTES,
                            )
                            .unwrap()
                        }
                        _ => BridgeResponseFrame::error(
                            &req.request_id,
                            BridgeErrorCode::Failed,
                            None,
                        ),
                    }
                },
                &ctrl_stop_task,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 1) Page 1 (limit = 2, cursor = None).
    let req1_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: req1_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-1".into(),
                cursor: None,
                limit: Some(2),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let resp1: BridgeResponseFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resp1.request_id, req1_id);
    resp1.validate().unwrap();
    let cursor1 = match resp1.result {
        BridgeResult::JobTargetsPage {
            node_id,
            command_id,
            targets,
            has_more_targets,
            next_target_cursor,
        } => {
            assert_eq!(node_id, "nas-remote-1");
            assert_eq!(command_id, "job-1");
            assert_eq!(targets.len(), 2);
            assert_eq!(targets[0].target_key, sample_target_key(0));
            assert_eq!(targets[1].target_key, sample_target_key(1));
            assert!(has_more_targets);
            next_target_cursor.expect("page 1 must provide next_target_cursor")
        }
        other => panic!("expected page 1 JobTargetsPage, got {other:?}"),
    };
    assert_eq!(cursor1, sample_target_key(1));

    // 2) Page 2 using cursor from page 1.
    let req2_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: req2_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-1".into(),
                cursor: Some(cursor1.clone()),
                limit: Some(2),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let resp2: BridgeResponseFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resp2.request_id, req2_id);
    resp2.validate().unwrap();
    assert!(matches!(
        resp2.result,
        BridgeResult::JobTargetsPage {
            ref targets,
            has_more_targets: false,
            next_target_cursor: None,
            ..
        } if targets.len() == 1 && targets[0].target_key == sample_target_key(2)
    ));

    // 2b) Controller returning a page that does not advance past request cursor fails closed.
    let non_adv_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: non_adv_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-non-advancing".into(),
                cursor: Some(cursor1),
                limit: Some(2),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let non_adv_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(non_adv_resp.request_id, non_adv_id);
    assert_eq!(
        non_adv_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::Failed,
            block_reason: None,
        }
    );

    // 3) Invalid limit is rejected before forwarding.
    let bad_req_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: bad_req_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-1".into(),
                cursor: None,
                limit: Some(0),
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
    assert_eq!(bad_resp.request_id, bad_req_id);
    assert_eq!(
        bad_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::InvalidRequest,
            block_reason: None,
        }
    );

    // 4) Unknown node and offline node fail closed before forwarding.
    let unknown_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: unknown_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "missing-node".into(),
                command_id: "job-1".into(),
                cursor: None,
                limit: Some(10),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let unknown_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        unknown_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::NotFound,
            block_reason: Some(SubscriptionBlockReason::UnknownNode),
        }
    );

    let offline_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: offline_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-offline".into(),
                command_id: "job-1".into(),
                cursor: None,
                limit: Some(10),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let offline_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        offline_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::NodeOffline,
            block_reason: Some(SubscriptionBlockReason::Offline),
        }
    );

    // 5) Oversized controller JobTargetsPage (> 32 KiB) fails closed as Failed without breaking the pipe.
    let oversized_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: oversized_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-oversized".into(),
                cursor: None,
                limit: Some(64),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let oversized_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(oversized_resp.request_id, oversized_id);
    assert_eq!(
        oversized_resp.result,
        BridgeResult::Error {
            code: BridgeErrorCode::Failed,
            block_reason: None,
        }
    );

    // Pipe remains healthy for subsequent valid requests.
    let after_id = Uuid::now_v7().to_string();
    framing::write(
        &mut browser_write,
        &BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: after_id.clone(),
            action: BridgeAction::LoadJobTargets {
                node_id: "nas-remote-1".into(),
                command_id: "job-1".into(),
                cursor: None,
                limit: Some(1),
            },
        },
        MAX_CONTROL_BYTES,
    )
    .await
    .unwrap();
    let after_resp: BridgeResponseFrame = framing::read(&mut browser_read, MAX_CONTROL_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_resp.request_id, after_id);
    assert!(matches!(
        after_resp.result,
        BridgeResult::JobTargetsPage {
            ref targets,
            has_more_targets: true,
            ..
        } if targets.len() == 1
    ));

    drop(state_tx);
    state_stop.cancel();
    ctrl_stop.cancel();
    let _ = tokio::time::timeout(WAIT, publisher).await;
    let _ = tokio::time::timeout(WAIT, controller).await;
    drop(browser_write);
    drop(browser_read);
    let _ = tokio::time::timeout(WAIT, host).await;
}
