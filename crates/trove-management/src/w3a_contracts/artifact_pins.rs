use super::*;

const NEXT: &str = "fixture-w3a-v2";
const REMOTE: &str = "subscriber";
const AUTO: &str = "creator/auto";
const MANUAL: &str = "creator/manual";
const PLAN: &str = "monthly";

async fn restore(
    host: &mut VirtualHost,
    first: Arc<Mutex<MockState>>,
    next: Option<Arc<Mutex<MockState>>>,
) {
    let base = host.start_provider(first).await;
    let release = match next {
        Some(state) => Some((host.start_provider(state).await, None)),
        None => None,
    };
    let release = std::sync::Mutex::new(release);
    host.management
        .restore_plugin_versions(
            host.root.path().join("plugins.json"),
            vec![(base, None)],
            move |name| {
                assert_eq!(name, NEXT);
                release.lock().unwrap().take().ok_or(crate::Error::NotFound)
            },
        )
        .await
        .unwrap();
}

async fn assert_pins(host: &VirtualHost, old: u64, new: u64) {
    let versions = host.management.plugin_versions().await.unwrap().versions;
    for (artifact, expected) in [(ARTIFACT, old), (NEXT, new)] {
        let version = versions.iter().find(|v| v.artifact == artifact).unwrap();
        assert_eq!(version.pending, expected, "artifact={artifact}");
    }
}

async fn select(host: &VirtualHost, artifact: &str) {
    host.management
        .select_plugin_version(PROVIDER.into(), artifact.into())
        .await
        .unwrap();
}

async fn interrupted_refresh(host: &VirtualHost, account_id: Uuid) -> Command {
    let command = Command {
        command_id: Uuid::now_v7(),
        action: Action::Refresh {
            account_id,
            collection: COLLECTION_MEMBERSHIPS.into(),
            page_size: 50,
            route: direct_route(),
        },
    };
    let store = &host.management.store;
    let (_, credentials) = store.inventory_account(account_id).await.unwrap();
    let access = p::AccountAccess {
        provider: p::ProviderIdentity {
            provider_id: PROVIDER.into(),
            artifact: ARTIFACT.into(),
        },
        account: p::RecordRef {
            id: account_id,
            revision: credentials.account_revision,
        },
        credential_revision: credentials.credential_revision,
        remote_account: typed_ref("account", REMOTE),
    };
    store
        .begin_inventory(
            command.command_id,
            p::digest(&command).unwrap(),
            &access,
            COLLECTION_MEMBERSHIPS,
        )
        .await
        .unwrap();
    store
        .stage_inventory_page(command.command_id, &access, Vec::new())
        .await
        .unwrap();
    command
}

async fn settle_pulls(host: &VirtualHost, account: Uuid) {
    let report = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(report.pulls_triggered, 2);
    for reservation in host.list_auto_cancels(account).await {
        assert_eq!(reservation.artifact, ARTIFACT);
        let command = reservation.pull_command_ids.last().unwrap();
        let binding = host.management.store.binding(command).await.unwrap();
        assert_eq!(binding.request.artifact, ARTIFACT);
        let item = reservation.subscription_item_id.as_deref().unwrap();
        let run = tokio::time::timeout(
            Duration::from_secs(30),
            host.wait_for_run_finished(item, command),
        )
        .await
        .expect("targeted inventory pull did not settle");
        assert_eq!(run.state, "completed");
    }
}

#[tokio::test(start_paused = true)]
async fn inventory_and_billing_follow_dispatch_owners_across_rollout_rollback_and_restart() {
    let clock = VirtualClock::new(base_time_ms());
    let cycle = clock.now_ms() + 2 * AUTO_CANCEL_LEAD_MS;
    let mut host = VirtualHost::open(clock.clone()).await;
    let first = Arc::new(Mutex::new(MockState::new(PROVIDER, ARTIFACT, true)));
    let next = Arc::new(Mutex::new(MockState::new(PROVIDER, NEXT, true)));
    restore(&mut host, first.clone(), None).await;
    let account = host.create_account(PROVIDER, REMOTE, "Subscriber").await;
    host.save_credential(account, 0, "sid=fixture").await;
    host.set_rule(
        account,
        COLLECTION_MEMBERSHIPS,
        0,
        ReconciliationMode::Conservative,
        Some(AutoCancelPolicy {
            enabled: true,
            target_overrides: BTreeMap::new(),
            route: direct_route(),
            reason_id: None,
            anti_renewal_priority: false,
        }),
        None,
    )
    .await;
    {
        let mut old = first.lock().await;
        let mut new = next.lock().await;
        let mut rows = Vec::new();
        for target in [AUTO, MANUAL] {
            let m = active_membership(target, PLAN, "Monthly", Some(cycle), None, false);
            let terms = make_terms(
                m.clone(),
                p::CancellationEffect::KeepAccessUntilExpiry,
                vec![],
                "$10",
            );
            old.set_review(REMOTE, target, PLAN, Some(terms.clone()));
            if target == MANUAL {
                new.set_review(REMOTE, target, PLAN, Some(terms));
            }
            old.default_discover.insert(
                target.into(),
                DiscoverStep::Publish {
                    items: vec![MockMedia::new(target, &target.replace('/', "_"))],
                    checkpoint: target.as_bytes().to_vec(),
                },
            );
            rows.push(p::InventoryObservation::Membership { membership: m });
        }
        old.set_page(REMOTE, COLLECTION_MEMBERSHIPS, rows, true);
        old.cancel_mode = CancelMode::LostResponseAfterEffect;
        new.cancel_mode = CancelMode::LostResponseAfterEffect;
        new.verify_queue.insert(
            (REMOTE.into(), MANUAL.into(), PLAN.into()),
            VecDeque::from([Ok(p::CancellationVerification::Pending)]),
        );
    }

    // The first page was staged on v1. A new pull uses v2, while retrying
    // the interrupted command must still read the two v1 memberships.
    let refresh = interrupted_refresh(&host, account).await;
    let v2 = host.start_provider(next.clone()).await;
    host.management
        .activate_plugin_version(NEXT.into(), (v2, None))
        .await
        .unwrap();
    assert_pins(&host, 1, 0).await;
    assert!(matches!(
        host.management
            .retire_plugin_version(PROVIDER.into(), ARTIFACT.into())
            .await,
        Err(crate::Error::Conflict)
    ));
    assert_eq!(
        host.refresh_and_apply(account, COLLECTION_FOLLOWING)
            .await
            .artifact,
        NEXT
    );
    let Reply::Batch(batch) = host
        .management
        .account_inventory(refresh.clone())
        .await
        .unwrap()
    else {
        panic!("expected the original batch");
    };
    assert_eq!(batch.artifact, ARTIFACT);
    assert_eq!((batch.pages, batch.observed), (1, 2));
    let apply = Action::Apply {
        batch_id: batch.batch_id,
        base_revision: batch.base_revision,
    };
    host.inventory(apply.clone()).await.unwrap();
    assert_pins(&host, 2, 0).await;
    host.defer_periodic_checks(account, COLLECTION_MEMBERSHIPS, cycle + 86_400_000)
        .await;
    host.management.start_scheduler(SPACE);
    clock.advance_to(cycle - AUTO_CANCEL_LEAD_MS).await;
    settle_pulls(&host, account).await;
    assert!(next.lock().await.discover_calls.is_empty());

    // A manual v2 preview wins one v1 reservation's fence after rollback.
    // Both providers apply their effect but lose the response.
    let Reply::Cancellation(review) = host
        .inventory(Action::ReviewCancellation {
            account_id: account,
            key: membership_key(MANUAL, PLAN),
            route: direct_route(),
        })
        .await
        .unwrap()
    else {
        panic!("expected a manual review");
    };
    select(&host, ARTIFACT).await;
    assert_pins(&host, 2, 1).await;
    assert!(matches!(
        host.management
            .retire_plugin_version(PROVIDER.into(), NEXT.into())
            .await,
        Err(crate::Error::Conflict)
    ));
    let confirm = Command {
        command_id: Uuid::now_v7(),
        action: Action::ConfirmCancellation {
            preview_id: review.preview_id,
            digest: review.digest.clone(),
            reason: None,
        },
    };
    let Reply::Cancellation(sent) = host
        .management
        .account_inventory(confirm.clone())
        .await
        .unwrap()
    else {
        panic!("expected a fenced confirmation");
    };
    assert_eq!(
        sent.state,
        inventory::CancellationState::PendingVerification
    );
    let report = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(report.cancels_sent, 1);
    let pending = host.list_auto_cancels(account).await;
    assert_eq!(pending.len(), 2);
    assert!(
        pending
            .iter()
            .all(|r| r.state == AutoCancelState::PendingVerification)
    );
    let adopted = pending.iter().find(|r| r.target_key == MANUAL).unwrap();
    assert_eq!(
        adopted.review_preview_id,
        Some(review.preview_id.to_string())
    );
    assert_pins(&host, 1, 1).await;
    assert_eq!(
        next.lock().await.verify_calls,
        vec![(REMOTE.to_owned(), MANUAL.to_owned(), PLAN.to_owned())]
    );
    select(&host, NEXT).await;
    let old_reviews = first.lock().await.review_calls;
    let new_reviews = next.lock().await.review_calls;
    let (root, url) = host.close().await;
    check_offline_url(&url).await;

    // Restart with v2 current. Race automatic recovery against the original
    // manual command replay. Only Verify can cross either plugin socket.
    let mut host = VirtualHost::open_in(root, clock).await;
    let waiting = host
        .management
        .run_auto_cancel_tick(Some(account))
        .await
        .unwrap();
    assert_eq!(
        (waiting.checked, waiting.cancels_sent, waiting.alerted),
        (2, 0, 0)
    );
    restore(&mut host, first.clone(), Some(next.clone())).await;
    let (tick, retry) = tokio::join!(
        host.management.run_auto_cancel_tick(Some(account)),
        host.management.account_inventory(confirm),
    );
    let tick = tick.unwrap();
    assert_eq!((tick.verified, tick.cancels_sent), (2, 0));
    let Reply::Cancellation(receipt) = retry.unwrap() else {
        panic!("expected verification")
    };
    assert_eq!(receipt.state, inventory::CancellationState::RenewalOff);
    for reservation in host.list_auto_cancels(account).await {
        assert_eq!(reservation.state, AutoCancelState::Completed);
        assert_eq!(reservation.verified_outcome.as_deref(), Some("renewal_off"));
    }
    for (provider, target, reviews) in [(&first, AUTO, old_reviews), (&next, MANUAL, new_reviews)] {
        let state = provider.lock().await;
        assert_eq!(state.review_calls, reviews);
        assert_eq!(
            state.cancel_calls,
            vec![(REMOTE.to_owned(), target.to_owned(), PLAN.to_owned(), None)]
        );
        assert!(
            state
                .cancelled_effects
                .contains_key(&(REMOTE.into(), target.into(), PLAN.into()))
        );
        assert!(!state.verify_calls.is_empty());
        assert!(state.verify_calls.iter().all(|(_, key, _)| key == target));
    }
    assert_pins(&host, 0, 0).await;
    host.management
        .retire_plugin_version(PROVIDER.into(), ARTIFACT.into())
        .await
        .unwrap();
    let Reply::Batch(replayed) = host.management.account_inventory(refresh).await.unwrap() else {
        panic!("expected a sealed receipt after retirement");
    };
    assert_eq!(replayed.applied_revision, Some(1));
    host.inventory(apply).await.unwrap();
    let (_root, url) = host.close().await;
    check_offline_url(&url).await;
}
