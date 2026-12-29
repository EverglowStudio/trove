use super::*;

async fn set_paid_rule(host: &VirtualHost, account: Uuid, revision: u64, rule: PublicationRule) {
    host.inventory(Action::SetRule {
        account_id: account,
        collection: COLLECTION_MEMBERSHIPS.into(),
        expected_revision: revision,
        rule: Box::new(rule),
    })
    .await
    .unwrap();
}

fn plan(
    target: &str,
    label: &str,
    paid: Option<bool>,
    expiry: Option<i64>,
) -> p::InventoryObservation {
    let mut membership = active_membership(target, label, label, None, expiry, false);
    membership.paid = paid;
    membership.renews = Some(false);
    membership.target_handle = Some("old-handle".into());
    p::InventoryObservation::Membership { membership }
}

#[tokio::test(start_paused = true)]
async fn blocks_unlinked_targets_until_a_complete_paid_snapshot() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=one").await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    let mut items = BTreeMap::new();
    let store = &host.management.store;
    for name in [
        "free",
        "expired",
        "missing",
        "old-handle",
        "unknown",
        "disabled",
        "live",
        "excluded",
        "exception",
    ] {
        let item = host
            .library()
            .catalog()
            .ensure_subscription(
                id(),
                SubscriptionDraft {
                    source_provider: PROVIDER.into(),
                    kind: rule.kind,
                    title: name.into(),
                    external_id: ExternalId {
                        namespace: rule.identity_namespace.clone(),
                        value: format!("creator/{name}"),
                    },
                    config: SubscriptionConfig {
                        enabled: name != "disabled",
                        ..rule.subscription.clone()
                    },
                },
            )
            .await
            .unwrap();
        store.observe_subscription(SPACE, &item, now).await.unwrap();
        items.insert(name, item);
    }
    let check = |name: &'static str| {
        host.management
            .check_subscription_for_test(SPACE, &items[name].item_id)
    };
    check("exception").await.unwrap();
    rule.exclude_targets.insert("creator/excluded".into());
    set_paid_rule(&host, account, 0, rule.clone()).await;
    state.lock().await.set_page(
        "subscriber",
        COLLECTION_MEMBERSHIPS,
        vec![
            plan("creator/free", "free", Some(false), None),
            plan("creator/expired", "expired", Some(true), Some(now)),
            plan("creator/unknown", "unknown", None, None),
            plan("creator/live", "basic", Some(false), None),
            plan("creator/live", "active", Some(true), Some(now + 1000)),
            plan("creator/disabled", "disabled", Some(true), None),
            plan("creator/excluded", "excluded", Some(true), None),
        ],
        true,
    );
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    for name in [
        "free",
        "expired",
        "missing",
        "old-handle",
        "unknown",
        "excluded",
        "disabled",
    ] {
        check(name).await.unwrap();
        let item = &items[name];
        let key = SubscriptionKey {
            workspace_id: SPACE.into(),
            item_id: item.item_id.clone(),
            ..Default::default()
        };
        let runtime = host
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime;
        assert!(runtime.active_command_id.is_none() && runtime.checkpoint.is_empty());
        assert_eq!(
            runtime.next_check_at_ms,
            (name != "disabled").then_some(now + 86_400_000)
        );
        let manual = RunSubscriptionNowRequest {
            command_id: id(),
            expected_revision: item.revision,
            key: Some(key).into(),
            ..Default::default()
        };
        assert_eq!(
            store
                .manual_attempt(&manual, item, ARTIFACT, false)
                .await
                .unwrap()
                .status,
            "rejected"
        );
        assert!(
            !store
                .existing_manual(&manual)
                .await
                .unwrap()
                .unwrap()
                .pending
        );
    }
    assert!(
        store
            .active_subscriptions(Some(SPACE), 64)
            .await
            .unwrap()
            .0
            .iter()
            .all(|row| row.subscription_id == items["live"].item_id)
    );
    let mut limited = rule.clone();
    limited.include_targets.insert("creator/free".into());
    set_paid_rule(&host, account, 1, limited).await;
    let live = &items["live"];
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(SubscriptionKey {
            workspace_id: SPACE.into(),
            item_id: live.item_id.clone(),
            ..Default::default()
        })
        .into(),
        expected_revision: live.revision,
        ..Default::default()
    };
    assert_eq!(
        store
            .manual_attempt(&manual, live, ARTIFACT, false)
            .await
            .unwrap()
            .status,
        "rejected"
    );
    set_paid_rule(&host, account, 2, rule).await;
    check("live").await.unwrap();
    clock.advance_ms(1000).await;
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        ..manual
    };
    assert_eq!(
        store
            .manual_attempt(&manual, live, ARTIFACT, false)
            .await
            .unwrap()
            .status,
        "rejected"
    );
    let restored = plan("creator/free", "paid", Some(true), None);
    for complete in [false, true] {
        state.lock().await.set_page(
            "subscriber",
            COLLECTION_MEMBERSHIPS,
            vec![restored.clone()],
            complete,
        );
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await;
        clock.advance_ms(86_400_000).await;
        check("free").await.unwrap();
        check("live").await.unwrap();
        let calls = &state.lock().await.discover_calls;
        assert_eq!(calls.len(), if complete { 3 } else { 2 });
        assert_eq!(
            calls.last().unwrap().target,
            if complete {
                "creator/free"
            } else {
                "creator/live"
            }
        );
    }
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn credential_resume_keeps_the_same_paused_command_until_paid() {
    let mut host = VirtualHost::open(VirtualClock::new(base_time_ms())).await;
    let (account, key, state) =
        pause_after_credential_retry(&mut host, connectrpc::ErrorCode::Unauthenticated).await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    set_paid_rule(&host, account, 0, rule).await;
    host.save_credential(account, 2, "sid=three").await;
    let before = host
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    let check = || {
        host.management
            .check_subscription_for_test(SPACE, &key.item_id)
    };
    check().await.unwrap();
    assert_eq!(
        host.management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime,
        before
    );
    state.lock().await.set_page(
        "subscriber",
        COLLECTION_MEMBERSHIPS,
        vec![plan("creator/denied", "paid", Some(true), None)],
        true,
    );
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    check().await.unwrap();
    assert_eq!(
        host.management
            .get_subscription(key)
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"cp-default"
    );
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn interrupted_retry_checks_the_frozen_account_after_rebinding() {
    use crate::store::entities::subscription_run;
    use sea_orm::EntityTrait;

    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let (account, key, state) =
        pause_after_credential_retry(&mut host, connectrpc::ErrorCode::Unauthenticated).await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    set_paid_rule(&host, account, 0, rule).await;
    host.save_credential(account, 2, "sid=three").await;
    state.lock().await.set_page(
        "subscriber",
        COLLECTION_MEMBERSHIPS,
        vec![plan(
            "creator/denied",
            "paid",
            Some(true),
            Some(clock.now_ms() + 1000),
        )],
        true,
    );
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    let management = &host.management;
    let store = &management.store;
    let library = host.library();
    let catalog = library.catalog();
    let item = catalog.subscription(key.item_id.clone()).await.unwrap();
    let paused = management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    let cmd = paused.active_command_id.as_ref().unwrap();
    let revision = store
        .observe_subscription(SPACE, &item, clock.now_ms())
        .await
        .unwrap()
        .paused_credential_revision
        .unwrap();
    let run = subscription_run::Entity::find_by_id(cmd)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    // Simulate a restart after the retry was reserved but before claim.
    assert!(
        store
            .resume_credential_run(&item, &run, revision, clock.now_ms())
            .await
            .unwrap()
    );
    let other = host.create_account(PROVIDER, "other", "Other").await;
    host.save_credential(other, 0, "sid=other").await;
    let mut config = item.subscription.config;
    config.account_ref = Some(other.to_string());
    catalog
        .update_subscription(id(), key.item_id.clone(), item.revision, config, false)
        .await
        .unwrap();
    clock.advance_ms(1000).await;
    management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(management.job(cmd).await.unwrap().attempt, Some(2));
    assert_eq!(
        management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime,
        paused
    );
    management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(
        state.lock().await.discover_calls.last().unwrap().cookie,
        "sid=other"
    );
    assert_eq!(
        management
            .get_subscription(key)
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"cp-default"
    );
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn unclaimed_manual_run_is_settled_when_paid_access_lapses() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=one").await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    set_paid_rule(&host, account, 0, rule).await;
    let target = "creator/queued";
    let apply = async |paid| {
        state.lock().await.set_page(
            "subscriber",
            COLLECTION_MEMBERSHIPS,
            vec![plan(target, "monthly", Some(paid), None)],
            true,
        );
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await;
    };
    apply(true).await;
    let Reply::Associations(rows) = host
        .inventory(Action::ListAssociations {
            account_id: account,
            collection: COLLECTION_MEMBERSHIPS.into(),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    let item = host
        .library()
        .catalog()
        .subscription(rows[0].item_id.clone())
        .await
        .unwrap();
    let key = SubscriptionKey {
        workspace_id: SPACE.into(),
        item_id: item.item_id.clone(),
        ..Default::default()
    };
    let management = &host.management;
    let store = &management.store;
    store
        .observe_subscription(SPACE, &item, clock.now_ms())
        .await
        .unwrap();
    store
        .seed_subscription(
            &key,
            &item.subscription.config.filters,
            SeedSubscriptionRuntimeRequest {
                key: Some(key.clone()).into(),
                checkpoint: b"head".to_vec(),
                retry_keys: vec!["hole".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let request = RunSubscriptionNowRequest {
        command_id: id(),
        key: Some(key.clone()).into(),
        expected_revision: item.revision,
        ..Default::default()
    };
    let command = store
        .manual_attempt(&request, &item, ARTIFACT, false)
        .await
        .unwrap()
        .run_command_id;
    assert_eq!(management.job(&command).await.unwrap().state, "pending");
    apply(false).await;
    management
        .check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    let job = management.job(&command).await.unwrap();
    assert_eq!(job.state, "cancelled");
    assert!(job.attempt.is_none_or(|attempt| attempt == 0));
    let after = management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime;
    assert_eq!(after.checkpoint, b"head");
    assert_eq!(after.retry_keys, ["hole"]);
    assert!(after.active_command_id.is_none() && after.paused_reason.is_none());
    assert_eq!(after.next_check_at_ms, Some(clock.now_ms() + 86_400_000));
    assert_eq!(
        store
            .existing_manual(&request)
            .await
            .unwrap()
            .unwrap()
            .run_command_id,
        command
    );
    assert!(
        store
            .active_subscriptions(Some(SPACE), 64)
            .await
            .unwrap()
            .0
            .is_empty()
    );
    assert!(state.lock().await.discover_calls.is_empty());
    apply(true).await;
    clock.advance_to(after.next_check_at_ms.unwrap()).await;
    management
        .check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    assert_eq!(
        management
            .get_subscription(key)
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"cp-default"
    );
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn partial_inventory_keeps_the_separately_authorized_settlement_pull() {
    let clock = VirtualClock::new(base_time_ms());
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=one").await;
    let mut rule = host.build_rule(
        account,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    );
    rule.paid_only = true;
    set_paid_rule(&host, account, 0, rule).await;
    let cycle = clock.now_ms() + 4 * 60 * 60 * 1000;
    let target = "creator/reserved";
    let membership = active_membership(target, "monthly", "Monthly", Some(cycle), None, false);
    {
        let mut s = state.lock().await;
        s.set_review(
            "subscriber",
            target,
            "monthly",
            Some(make_terms(
                membership.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "fixture",
            )),
        );
        s.set_page(
            "subscriber",
            COLLECTION_MEMBERSHIPS,
            vec![p::InventoryObservation::Membership { membership }],
            true,
        );
    }
    host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    assert_eq!(
        host.list_auto_cancels(account).await[0].state,
        AutoCancelState::Scheduled
    );
    state
        .lock()
        .await
        .set_page("subscriber", COLLECTION_MEMBERSHIPS, vec![], false);
    assert!(
        !host
            .refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await
            .complete
    );
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    let management = &host.management;
    let report = management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(report.pulls_triggered, 1);
    let reservation = &host.list_auto_cancels(account).await[0];
    let item_id = reservation.subscription_item_id.as_ref().unwrap();
    let command = reservation.pull_command_ids.last().unwrap();
    // Editing ONLY `interval_secs` while the settlement pull is active MUST NOT reject
    // `inventory_allows_local_command_in` admission during partial inventory!
    {
        let sub = host
            .library()
            .catalog()
            .subscription(item_id.clone())
            .await
            .unwrap();
        let mut cfg = sub.subscription.config.clone();
        cfg.interval_secs = 7200;
        host.library()
            .catalog()
            .update_subscription(id(), item_id.clone(), sub.revision, cfg, false)
            .await
            .unwrap();
    }
    management
        .check_subscription_for_test(SPACE, item_id)
        .await
        .unwrap();
    assert_eq!(management.job(command).await.unwrap().state, "completed");
    assert_eq!(
        host.wait_for_run_finished(item_id, command).await.state,
        "completed"
    );
    let item = host
        .library()
        .catalog()
        .subscription(item_id.clone())
        .await
        .unwrap();
    assert!(
        management
            .store
            .admit_subscription_with_options(
                SPACE,
                &item,
                ARTIFACT,
                None,
                None,
                clock.now_ms(),
                true,
            )
            .await
            .unwrap()
            .is_none()
    );
    let manual = RunSubscriptionNowRequest {
        command_id: id(),
        expected_revision: item.revision,
        key: Some(SubscriptionKey {
            workspace_id: SPACE.into(),
            item_id: item_id.clone(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert_eq!(
        management
            .store
            .manual_attempt(&manual, &item, ARTIFACT, false)
            .await
            .unwrap()
            .status,
        "rejected"
    );
    let report = management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(report.cancels_sent, 1);
    assert_eq!(
        host.list_auto_cancels(account).await[0].state,
        AutoCancelState::Completed
    );
    host.close().await;
}

#[tokio::test(start_paused = true)]
async fn missing_paid_memberships_require_fresh_bounded_access_proof() {
    let now = base_time_ms();
    let clock = VirtualClock::new(now);
    let mut host = VirtualHost::open(clock.clone()).await;
    let state = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, false)));
    host.attach_provider(state.clone(), None).await;
    let account = host
        .create_account(PROVIDER, "subscriber", "Subscriber")
        .await;
    host.save_credential(account, 0, "sid=one").await;
    let mut rule = host.build_rule(account, ReconciliationMode::Conservative, None, None);
    rule.paid_only = true;
    set_paid_rule(&host, account, 0, rule).await;
    let mut rows = vec![];
    for (name, expiry) in [
        ("remaining", Some(now + 60_000)),
        ("expired", Some(now)),
        ("unbounded", None),
        ("pending", None),
    ] {
        let target = format!("creator/{name}");
        let mut membership =
            active_membership(&target, name, name, Some(now + 60_000), None, false);
        rows.push(p::InventoryObservation::Membership {
            membership: membership.clone(),
        });
        if name != "pending" {
            membership.renews = Some(false);
            membership.renews_at_ms = None;
            membership.expires_at_ms = expiry;
            state.lock().await.verify_queue.insert(
                ("subscriber".into(), target, name.into()),
                VecDeque::from([Ok(p::CancellationVerification::RenewalOff { membership })]),
            );
        }
    }
    state
        .lock()
        .await
        .set_page("subscriber", COLLECTION_MEMBERSHIPS, rows, true);
    assert_eq!(
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await
            .observed,
        4
    );
    state
        .lock()
        .await
        .set_page("subscriber", COLLECTION_MEMBERSHIPS, vec![], true);
    let next = host
        .refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
        .await;
    assert!(next.complete);
    assert_eq!(next.observed, 1);
    let rows = host
        .management
        .store
        .list_inventory(account, COLLECTION_MEMBERSHIPS, None, 32)
        .await
        .unwrap();
    assert_eq!(rows.rows.iter().filter(|r| r.present).count(), 1);
    assert!(rows.rows.iter().any(|row| row.present && matches!(&row.value, p::InventoryObservation::Membership {membership}
        if membership.key.target.key=="creator/remaining" && membership.renews==Some(false) && membership.expires_at_ms==Some(now+60_000))));
    assert_eq!(state.lock().await.verify_calls.len(), 4);
    clock.advance_ms(60_000).await;
    assert_eq!(
        host.refresh_and_apply(account, COLLECTION_MEMBERSHIPS)
            .await
            .observed,
        0
    );
    assert!(state.lock().await.cancel_calls.is_empty());
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}
