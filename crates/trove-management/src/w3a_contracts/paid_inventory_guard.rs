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
        assert!(matches!(
            store
                .admit_manual_run(&manual, item, ARTIFACT, None, None, None)
                .await,
            Err(crate::Error::Conflict | crate::Error::Disabled)
        ));
        assert!(store.manual_run_receipt(&manual).await.unwrap().is_none());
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
    assert!(matches!(
        store
            .admit_manual_run(&manual, live, ARTIFACT, None, None, None)
            .await,
        Err(crate::Error::Conflict)
    ));
    set_paid_rule(&host, account, 2, rule).await;
    check("live").await.unwrap();
    clock.advance_ms(1000).await;
    assert!(matches!(
        store
            .admit_manual_run(&manual, live, ARTIFACT, None, None, None)
            .await,
        Err(crate::Error::Conflict)
    ));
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
