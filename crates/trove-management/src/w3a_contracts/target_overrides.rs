use super::*;

const REMOTE: &str = "remote-overrides";
const KEEP: &str = "creator/keep";
const OTHER: &str = "creator/keep-also";

fn policy(enabled: bool, overrides: &[(&str, bool)]) -> AutoCancelPolicy {
    AutoCancelPolicy {
        enabled,
        target_overrides: overrides
            .iter()
            .map(|&(key, value)| (key.to_owned(), value))
            .collect(),
        route: direct_route(),
        reason_id: None,
        anti_renewal_priority: false,
    }
}

async fn setup() -> (VirtualHost, Arc<Mutex<MockState>>, Uuid) {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    host.attach_provider(state.clone(), None).await;
    let account = host.create_account(PROVIDER, REMOTE, "Overrides").await;
    host.save_credential(account, 0, "sid=fixture").await;
    (host, state, account)
}

async fn set_rule(host: &VirtualHost, account: Uuid, revision: u64, policy: AutoCancelPolicy) {
    host.set_rule(
        account,
        COLLECTION_MEMBERSHIPS,
        revision,
        ReconciliationMode::Conservative,
        Some(policy),
        None,
    )
    .await;
}

async fn page(state: &Mutex<MockState>, cycle: i64, targets: &[(&str, &str)]) {
    let mut state = state.lock().await;
    let mut rows = Vec::new();
    for &(target, plan) in targets {
        let membership = active_membership(target, plan, "Monthly", Some(cycle), None, false);
        state.set_review(
            REMOTE,
            target,
            plan,
            Some(make_terms(
                membership.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            )),
        );
        rows.push(p::InventoryObservation::Membership { membership });
    }
    state.set_page(REMOTE, COLLECTION_MEMBERSHIPS, rows, true);
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_target_overrides_keep_imports_and_follow_billing_cycles() {
    let (host, state, account) = setup().await;
    let default: AutoCancelPolicy = serde_json::from_value(json!({
        "enabled": true, "route": direct_route()
    }))
    .unwrap();
    assert_eq!(default, policy(true, &[]));
    let rule = policy(true, &[(KEEP, false)]);
    set_rule(&host, account, 0, rule.clone()).await;
    let Reply::Rule(read) = host
        .inventory(Action::GetRule {
            account_id: account,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!("expected rule")
    };
    assert_eq!(read.rule.auto_cancel.as_ref(), Some(&rule));

    let first = base_time_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    for cycle in [first, first + 86_400_000] {
        page(&state, cycle, &[(KEEP, "a"), (KEEP, "b"), (OTHER, "a")]).await;
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await;
        let reservations = host.list_auto_cancels(account).await;
        assert!(reservations.iter().all(|r| r.target_key == OTHER));
        assert!(
            reservations
                .iter()
                .any(|r| r.billing_cycle_at_ms == cycle && r.state == AutoCancelState::Scheduled)
        );
        let Reply::Associations(associations) = host
            .inventory(Action::ListAssociations {
                account_id: account,
                collection: COLLECTION_MEMBERSHIPS.into(),
            })
            .await
            .unwrap()
        else {
            panic!("expected associations")
        };
        let kept = associations.iter().find(|a| a.target_key == KEEP).unwrap();
        let item = host
            .library()
            .catalog()
            .subscription(kept.item_id.clone())
            .await
            .unwrap();
        assert!(item.subscription.config.enabled);
        assert_eq!(item.subscription.external_id.value, KEEP);
    }
    set_rule(
        &host,
        account,
        read.revision,
        policy(false, &[(KEEP, true)]),
    )
    .await;
    let next = first + 2 * 86_400_000;
    page(&state, next, &[(KEEP, "a"), (OTHER, "a")]).await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let reservations = host.list_auto_cancels(account).await;
    let scheduled: Vec<_> = reservations
        .iter()
        .filter(|r| r.state == AutoCancelState::Scheduled)
        .map(|r| (r.target_key.as_str(), r.billing_cycle_at_ms))
        .collect();
    assert_eq!(scheduled, [(KEEP, next)]);
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_target_overrides_stop_inflight_and_manual_reservations_only() {
    let (host, state, account) = setup().await;
    let store = &host.management.store;
    let cycle = base_time_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    page(&state, cycle, &[(KEEP, "manual")]).await;
    set_rule(&host, account, 0, policy(false, &[])).await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let reserve = Command {
        command_id: Uuid::now_v7(),
        action: Action::ReserveAutoCancel {
            account_id: account,
            workspace_id: SPACE.into(),
            collection: None,
            key: membership_key(KEEP, "manual"),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: true,
        },
    };
    let Reply::AutoCancel(original) = host
        .management
        .account_inventory(reserve.clone())
        .await
        .unwrap()
    else {
        panic!("expected reservation")
    };
    assert_eq!(original.state, AutoCancelState::Scheduled);

    // Hold an applied candidate across the rule edit, as if its provider review were in flight.
    set_rule(&host, account, 1, policy(true, &[])).await;
    page(
        &state,
        cycle,
        &[(KEEP, "manual"), (KEEP, "pending"), (OTHER, "other")],
    )
    .await;
    let Reply::Batch(batch) = host
        .inventory(Action::Refresh {
            account_id: account,
            collection: COLLECTION_MEMBERSHIPS.into(),
            page_size: 50,
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected batch")
    };
    store
        .apply_inventory_with_metadata(batch.batch_id, batch.base_revision, None)
        .await
        .unwrap();
    store
        .publish_inventory(batch.batch_id, &CancellationToken::new())
        .await
        .unwrap();
    let stale_key = crate::store::records::pending_auto_cancel_candidate_key(
        &account.to_string(),
        KEEP,
        "pending",
        cycle,
    );
    let pending = store
        .list_pending_inventory_effects(Some(account))
        .await
        .unwrap();
    assert!(pending.iter().any(|e| e.effect_key == stale_key));
    set_rule(&host, account, 2, policy(true, &[(KEEP, false)])).await;
    let pending = store
        .list_pending_inventory_effects(Some(account))
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_ne!(pending[0].effect_key, stale_key);

    // Explicit billing review and confirmation remain available independently of scheduling.
    let Reply::Cancellation(preview) = host
        .inventory(Action::ReviewCancellation {
            account_id: account,
            key: membership_key(KEEP, "pending"),
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected review")
    };
    let review = store.billing_review(preview.preview_id).await.unwrap();
    let stale = store
        .save_auto_cancel_reservation(
            None,
            Some(&stale_key),
            &review.access,
            SPACE,
            Some(COLLECTION_MEMBERSHIPS),
            &preview.terms,
            direct_route(),
            None,
            false,
        )
        .await;
    assert!(matches!(
        stale,
        Err(crate::Error::Invalid("auto_cancel_target_disabled"))
    ));
    let Reply::AutoCancel(replay) = host
        .management
        .account_inventory(reserve.clone())
        .await
        .unwrap()
    else {
        panic!("expected replay")
    };
    assert_eq!(replay, original);
    assert!(host.inventory(reserve.action).await.is_err());
    host.management
        .drain_pending_inventory_effects(Some(account))
        .await
        .unwrap();
    let reservations = host.list_auto_cancels(account).await;
    assert_eq!(reservations.len(), 2);
    let kept = reservations.iter().find(|r| r.target_key == KEEP).unwrap();
    assert_eq!(kept.state, AutoCancelState::Revoked);
    assert_eq!(
        kept.revoked_reason.as_deref(),
        Some("auto_cancel_target_disabled")
    );
    assert!(
        reservations
            .iter()
            .any(|r| r.target_key == OTHER && r.state == AutoCancelState::Scheduled)
    );
    // Restore a stale schedule directly to exercise the send fence independently of SetRule.
    // At the timeout margin, even an explicit anti-renewal priority cannot bypass the opt-out.
    store
        .upsert_inventory_auto_cancel(SPACE, &original)
        .await
        .unwrap();
    host._clock
        .advance_to(cycle - AUTO_CANCEL_TIMEOUT_MARGIN_MS)
        .await;
    let tick = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(tick.cancels_sent, 0);
    let after = host.list_auto_cancels(account).await;
    let stopped = after.iter().find(|r| r.target_key == KEEP).unwrap();
    assert_eq!(stopped.state, AutoCancelState::Revoked);
    assert_eq!(
        stopped.revoked_reason.as_deref(),
        Some("auto_cancel_target_disabled")
    );
    assert!(stopped.confirm_command_id.is_none());
    assert!(state.lock().await.cancelled_effects.is_empty());
    let Reply::Cancellation(sent) = host
        .inventory(Action::ConfirmCancellation {
            preview_id: preview.preview_id,
            digest: preview.digest.clone(),
            reason: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected manual confirmation")
    };
    assert_eq!(
        sent.state,
        inventory::CancellationState::PendingVerification
    );
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_preserves_same_cycle_after_incomplete_inventory() {
    let (host, state, account) = setup().await;
    let cycle = base_time_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    set_rule(&host, account, 0, policy(true, &[])).await;
    let targets = [(KEEP, "a"), (OTHER, "b")];
    page(&state, cycle, &targets).await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let original = host.list_auto_cancels(account).await;
    assert_eq!(original.len(), 2);

    let no_date = active_membership(KEEP, "a", "Monthly", None, None, false);
    let mut unknown = active_membership(OTHER, "b", "Monthly", Some(cycle), None, false);
    unknown.renews = None;
    state.lock().await.set_page(
        REMOTE,
        COLLECTION_MEMBERSHIPS,
        vec![
            p::InventoryObservation::Membership {
                membership: no_date,
            },
            p::InventoryObservation::Membership {
                membership: unknown,
            },
        ],
        true,
    );
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    page(&state, cycle, &targets).await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let restored = host.list_auto_cancels(account).await;
    assert_eq!(restored.len(), 2);
    for reservation in restored {
        assert_eq!(
            reservation.state,
            AutoCancelState::Scheduled,
            "{reservation:?}"
        );
        assert_eq!(reservation.billing_cycle_at_ms, cycle);
    }
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_counts_only_confirmed_dispatches() {
    let (host, state, account) = due_manual_reservations(&[(KEEP, "a"), (OTHER, "b")]).await;
    {
        let mut state = state.lock().await;
        state
            .cancel_mode_by_target
            .insert(KEEP.into(), CancelMode::TermsChangedBeforeSend);
        state
            .cancel_mode_by_target
            .insert(OTHER.into(), CancelMode::LostResponseAfterEffect);
    }
    let tick = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    let reservations = host.list_auto_cancels(account).await;
    assert!(
        reservations.iter().any(
            |r| r.target_key == KEEP && r.alert.as_deref() == Some("terms_changed_before_send")
        )
    );
    assert!(
        reservations
            .iter()
            .any(|r| r.target_key == OTHER && r.state == AutoCancelState::PendingVerification)
    );
    assert_eq!(tick.cancels_sent, 0);
    let retry = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(retry.cancels_sent, 0);
    assert_eq!(retry.verified, 1);
    assert_eq!(state.lock().await.cancel_calls.len(), 1);
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}

async fn due_manual_reservations(
    targets: &[(&str, &str)],
) -> (VirtualHost, Arc<Mutex<MockState>>, Uuid) {
    let (host, state, account) = setup().await;
    let cycle = base_time_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    set_rule(&host, account, 0, policy(false, &[])).await;
    page(&state, cycle, targets).await;
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    for &(target, plan) in targets {
        host.inventory(Action::ReserveAutoCancel {
            account_id: account,
            workspace_id: SPACE.into(),
            collection: None,
            key: membership_key(target, plan),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: true,
        })
        .await
        .unwrap();
    }
    host._clock
        .advance_to(cycle - AUTO_CANCEL_TIMEOUT_MARGIN_MS)
        .await;
    (host, state, account)
}

#[tokio::test(start_paused = true)]
async fn w3a_auto_cancel_waits_for_fresh_billing_date_before_sending() {
    let (host, state, account) = due_manual_reservations(&[(KEEP, "a")]).await;
    let cycle = host.list_auto_cancels(account).await[0].billing_cycle_at_ms;
    let no_date = active_membership(KEEP, "a", "Monthly", None, None, false);
    {
        let mut state = state.lock().await;
        state.set_page(
            REMOTE,
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership {
                membership: no_date.clone(),
            }],
            true,
        );
        state.set_review(
            REMOTE,
            KEEP,
            "a",
            Some(make_terms(
                no_date,
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            )),
        );
    }
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let tick = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(tick.cancels_sent, 0);
    assert!(state.lock().await.cancel_calls.is_empty());
    assert_eq!(
        host.list_auto_cancels(account).await[0].state,
        AutoCancelState::Scheduled
    );

    // A provider unable to quote a date can also withhold the review entirely.
    state.lock().await.set_review(REMOTE, KEEP, "a", None);
    let unavailable = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!((unavailable.cancels_sent, unavailable.revoked), (0, 0));
    assert_eq!(
        host.list_auto_cancels(account).await[0].state,
        AutoCancelState::Scheduled
    );
    assert!(state.lock().await.cancel_calls.is_empty());

    // Only the provider has recovered. The cached inventory still has no date.
    page(&state, cycle, &[(KEEP, "a")]).await;
    let retry = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(retry.cancels_sent, 1);
    assert_eq!(state.lock().await.cancel_calls.len(), 1);
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}
